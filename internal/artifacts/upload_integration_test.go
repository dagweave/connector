//go:build s3_integration

/*
Copyright 2026 dagweave.

This program is free software: you can redistribute it and/or modify it
under the terms of the GNU Affero General Public License, version 3, as
published by the Free Software Foundation.

This program is distributed in the hope that it will be useful, but
WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero
General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

// The write path against a real S3-compatible server, which is the only place
// the claims worth making can be checked: that the bytes come back identical,
// that a refused upload leaves the bucket exactly as it was, and that a
// credential without PutObject fails loudly instead of silently doing nothing.
//
//	go test -tags s3_integration ./internal/artifacts/ -run IntegrationUpload -v
package artifacts

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/minio/minio-go/v7"
)

// minioImage is the server these tests write to. Pinned, like the source suite's.
const minioImage = "pgsty/silo:RELEASE.2026-09-16T00-00-00Z@sha256:635197cb9f36d01bee221d34d1c7d7960f6a95c48b0b6c01d99cd13bdae51a46"

const (
	minioUser = "dagweave"
	// MinIO refuses a root password under 8 characters.
	minioPassword = "dagweave-secret"
)

// envS3 holds a URL for an S3-compatible endpoint this suite may create buckets
// on, credential included: http://user:secret@host:port. Given one, nothing here
// looks for a daemon. Unset, every caller starts a MinIO of its own.
const envS3 = "CONNECTOR_TEST_S3"

// bucketSeq separates two buckets made by one process, since a server given to
// this run is shared with every other test in it.
var bucketSeq atomic.Uint64

// integrationUpload makes an artifact bucket of its own and hands back the
// Config the operator's Secret would have produced, plus a client for reading
// the result back.
func integrationUpload(t *testing.T) (Config, *minio.Client) {
	t.Helper()
	cfg := Config{Bucket: fmt.Sprintf("dw-upload-it-%d-%d", os.Getpid(), bucketSeq.Add(1))}

	if raw := os.Getenv(envS3); raw != "" {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			t.Fatalf("%s is not a URL naming a host: %v", envS3, err)
		}
		cfg.Endpoint = u.Host
		cfg.AccessKeyID = u.User.Username()
		cfg.SecretAccessKey, _ = u.User.Password()
		cfg.Insecure = u.Scheme != "https"
	} else {
		cfg.Endpoint = runContainer(t, minioImage, "9000",
			[]string{"MINIO_ROOT_USER=" + minioUser, "MINIO_ROOT_PASSWORD=" + minioPassword},
			"server", "/data")
		cfg.AccessKeyID = minioUser
		cfg.SecretAccessKey = minioPassword
		// The container serves plain HTTP.
		cfg.Insecure = true
	}
	// A sidecar starts beside the step rather than before it, so a first no is not an answer.
	waitReady(t, "the object store at "+cfg.Endpoint, func() error { return minioLive(cfg) })

	cl, err := newMinioClient(cfg)
	if err != nil {
		t.Fatalf("build s3 client: %v", err)
	}
	if err := cl.MakeBucket(context.Background(), cfg.Bucket, minio.MakeBucketOptions{}); err != nil {
		t.Fatalf("create bucket %q: %v", cfg.Bucket, err)
	}
	t.Cleanup(func() { removeBucket(t, cl, cfg) })
	return cfg, cl
}

// removeBucket is best effort: a bucket left behind is a leak on somebody's
// long-lived store, not a reason to redden a test that passed.
func removeBucket(t *testing.T, cl *minio.Client, cfg Config) {
	ctx := context.Background()
	for _, key := range objectKeys(t, cl, cfg.Bucket) {
		_ = cl.RemoveObject(ctx, cfg.Bucket, key, minio.RemoveObjectOptions{})
	}
	if err := cl.RemoveBucket(ctx, cfg.Bucket); err != nil {
		t.Logf("%s was left behind on %s: %v", cfg.Bucket, cfg.Endpoint, err)
	}
}

// minioLive is the readiness probe, whichever of the two servers this is.
func minioLive(cfg Config) error {
	scheme := "https://"
	if cfg.Insecure {
		scheme = "http://"
	}
	resp, err := http.Get(scheme + cfg.Endpoint + "/minio/health/live")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check returned %s", resp.Status)
	}
	return nil
}

// objectKeys lists everything in the bucket, which is how the refusal tests assert
// that nothing was written.
func objectKeys(t *testing.T, cl *minio.Client, bucket string) []string {
	t.Helper()
	var keys []string
	for obj := range cl.ListObjects(context.Background(), bucket, minio.ListObjectsOptions{Recursive: true}) {
		if obj.Err != nil {
			t.Fatalf("list %s: %v", bucket, obj.Err)
		}
		keys = append(keys, obj.Key)
	}
	return keys
}

// TestIntegrationUploadRoundTrips is the feature itself: binary in, the same
// binary out of the user's own store, under a key the connector chose.
func TestIntegrationUploadRoundTrips(t *testing.T) {
	cfg, cl := integrationUpload(t)
	ctx := context.Background()

	// Bytes no raw manifest artifact could carry: a PNG header, a NUL, a lone 0xff.
	content := append([]byte("\x89PNG\r\n\x1a\n\x00\xff"), bytes.Repeat([]byte{0x00, 0x7f, 0xfe}, 4096)...)

	obj, err := (&Uploader{}).Upload(ctx, "argo/repo", cfg, Request{
		Namespace: "argo", CommandID: "cmd-round-trip", Filename: "fixture.png", Content: content,
	})
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if !strings.HasPrefix(obj.Key, "uploads/argo/") || !strings.HasSuffix(obj.Key, "/fixture.png") {
		t.Errorf("key = %q, want uploads/{namespace}/{uuid}/fixture.png", obj.Key)
	}

	r, err := cl.GetObject(ctx, obj.Bucket, obj.Key, minio.GetObjectOptions{})
	if err != nil {
		t.Fatalf("read back %s/%s: %v", obj.Bucket, obj.Key, err)
	}
	defer func() { _ = r.Close() }()
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("read back body: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("read back %d bytes, wrote %d, and they differ", len(got), len(content))
	}
}

// TestIntegrationUploadRedeliveryDoesNotDuplicate proves the derived uuid against
// a real store. dagweave redelivers after a reconnect; a fresh uuid would leave
// the first copy in the bucket forever, referenced by nothing.
func TestIntegrationUploadRedeliveryDoesNotDuplicate(t *testing.T) {
	cfg, cl := integrationUpload(t)
	ctx := context.Background()
	req := Request{Namespace: "argo", CommandID: "cmd-redelivered", Filename: "seed.csv", Content: []byte("id\n1\n")}

	first, err := (&Uploader{}).Upload(ctx, "argo/repo", cfg, req)
	if err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	again, err := (&Uploader{}).Upload(ctx, "argo/repo", cfg, req)
	if err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	if first.Key != again.Key {
		t.Errorf("redelivery wrote %q, first delivery wrote %q", again.Key, first.Key)
	}
	if keys := objectKeys(t, cl, cfg.Bucket); len(keys) != 1 {
		t.Errorf("the bucket holds %v after one command delivered twice, want one object", keys)
	}
}

// TestIntegrationUploadRefusalLeavesTheBucketAlone is the partial-upload promise
// stated as a property of the bucket: a refused upload is not a cleaned-up
// upload, it is one that never happened.
func TestIntegrationUploadRefusalLeavesTheBucketAlone(t *testing.T) {
	for name, req := range map[string]Request{
		"traversal": {Namespace: "argo", CommandID: "c", Filename: "../../escape.txt", Content: []byte("x")},
		"nested":    {Namespace: "argo", CommandID: "c", Filename: "sub/dir.txt", Content: []byte("x")},
		"namespace": {Namespace: "../elsewhere", CommandID: "c", Filename: "seed.csv", Content: []byte("x")},
		"oversized": {Namespace: "argo", CommandID: "c", Filename: "big.bin", Content: make([]byte, MaxUploadBytes+1)},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, cl := integrationUpload(t)
			if _, err := (&Uploader{}).Upload(context.Background(), "argo/repo", cfg, req); err == nil {
				t.Fatal("the upload was accepted")
			}
			if keys := objectKeys(t, cl, cfg.Bucket); len(keys) != 0 {
				t.Errorf("the refused upload left %v in the customer's bucket", keys)
			}
		})
	}
}

// TestIntegrationUploadReportsACredentialTheStoreRefuses is the operator's own
// veto, and the reason leaving a read-only key in the Secret is a supported way
// to say no. The store's refusal has to arrive as an error, never as a key
// pointing at an object that is not there.
func TestIntegrationUploadReportsACredentialTheStoreRefuses(t *testing.T) {
	cfg, cl := integrationUpload(t)
	refused := cfg
	refused.AccessKeyID = "nobody"
	refused.SecretAccessKey = "not-the-password"

	_, err := (&Uploader{}).Upload(context.Background(), "argo/repo", refused, Request{
		Namespace: "argo", CommandID: "cmd-no-write", Filename: "seed.csv", Content: []byte("id\n1\n"),
	})
	if err == nil {
		t.Fatal("a credential the store refuses reported a successful upload")
	}
	if !strings.Contains(err.Error(), cfg.Bucket) {
		t.Errorf("the failure does not name the bucket it could not write to: %v", err)
	}
	if keys := objectKeys(t, cl, cfg.Bucket); len(keys) != 0 {
		t.Errorf("the bucket holds %v after a refused write", keys)
	}
}
