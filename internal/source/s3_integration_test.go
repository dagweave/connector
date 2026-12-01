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

// These tests exercise the S3 driver against a real S3-compatible endpoint,
// which is where the read-only, paged and metadata-only guarantees can be proven
// end-to-end. Each caller makes a bucket of its own, on the server
// CONNECTOR_TEST_S3 names or on a throwaway MinIO, seeds its objects under a
// prefix plus one sibling outside it, and reads them back:
//
//	go test -tags s3_integration ./internal/source/ -run IntegrationS3 -v
//
// `make test` runs it.
package source

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/minio/minio-go/v7"
)

// minioImage is the S3-compatible server these tests read. MinIO no longer
// publishes its server image, so this is Silo, a fork that takes the same
// environment and serves the same API. Pinned, like the images the dagweave
// repo's integration suites run.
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

// bucketSeq separates two buckets made by one process, the way nameSeq does databases.
var bucketSeq atomic.Uint64

// startObjectStore returns the connection half of an s3Config: the endpoint
// envS3 names, or a throwaway MinIO started for this test.
func startObjectStore(t *testing.T) s3Config {
	t.Helper()
	if raw := os.Getenv(envS3); raw != "" {
		u, err := url.Parse(raw)
		if err != nil || u.Host == "" {
			t.Fatalf("%s is not a URL naming a host: %v", envS3, err)
		}
		secret, _ := u.User.Password()
		cfg := s3Config{
			endpoint:        u.Host,
			accessKeyID:     u.User.Username(),
			secretAccessKey: secret,
			insecure:        u.Scheme != "https",
		}
		// A sidecar starts beside the step rather than before it, so a first no is not an answer.
		waitReady(t, envS3+" at "+u.Host, func() error { return minioLive(cfg) })
		return cfg
	}

	cfg := s3Config{
		endpoint: runContainer(t, minioImage, "9000",
			[]string{"MINIO_ROOT_USER=" + minioUser, "MINIO_ROOT_PASSWORD=" + minioPassword},
			"server", "/data"),
		accessKeyID:     minioUser,
		secretAccessKey: minioPassword,
		// The container serves plain HTTP.
		insecure: true,
	}
	waitReady(t, minioImage, func() error { return minioLive(cfg) })
	return cfg
}

// minioLive is the readiness probe both paths share.
func minioLive(cfg s3Config) error {
	scheme := "https://"
	if cfg.insecure {
		scheme = "http://"
	}
	resp, err := http.Get(scheme + cfg.endpoint + "/minio/health/live")
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check returned %s", resp.Status)
	}
	return nil
}

// freshBucket is a bucket name no other caller will pick, since a server given
// to this run is shared with every other test in it.
func freshBucket(label string) string {
	return fmt.Sprintf("%s-%d-%d", label, os.Getpid(), bucketSeq.Add(1))
}

// removeBucket is best effort: a bucket left behind is a leak on somebody's
// long-lived store, not a reason to redden a test that passed.
func removeBucket(t *testing.T, cl *minio.Client, endpoint, bucket string) {
	ctx := context.Background()
	for obj := range cl.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true}) {
		if obj.Err != nil {
			break
		}
		_ = cl.RemoveObject(ctx, bucket, obj.Key, minio.RemoveObjectOptions{})
	}
	if err := cl.RemoveBucket(ctx, bucket); err != nil {
		t.Logf("%s was left behind on %s: %v", bucket, endpoint, err)
	}
}

// integrationS3 makes the source's bucket and seeds a few objects under a
// prefix plus one sibling outside it, so a test can show enumeration is scoped
// and the escape guard holds. Returns the driver config, the client behind it
// and the configured prefix.
func integrationS3(t *testing.T) (s3Config, *minio.Client, string) {
	t.Helper()
	const prefix = "inside/"

	cfg := startObjectStore(t)
	cfg.bucket = freshBucket("dw-source-it")
	cfg.prefix = prefix
	bucket := cfg.bucket
	api, err := openS3(cfg)
	if err != nil {
		t.Fatalf("build s3 client: %v", err)
	}
	cl, ok := api.(*minio.Client)
	if !ok {
		t.Fatalf("openS3 returned %T, want *minio.Client", api)
	}

	ctx := context.Background()
	if err := cl.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
		t.Fatalf("create bucket %q: %v", bucket, err)
	}
	t.Cleanup(func() { removeBucket(t, cl, cfg.endpoint, bucket) })
	seed := map[string]string{
		prefix + "obj-00001": `{"id":1}`,
		prefix + "obj-00002": `{"id":2}`,
		prefix + "obj-00003": `{"id":3}`,
		outsideKey:           `{"secret":true}`,
	}
	for key, body := range seed {
		if _, err := cl.PutObject(ctx, bucket, key, bytes.NewReader([]byte(body)),
			int64(len(body)), minio.PutObjectOptions{ContentType: "application/json"}); err != nil {
			t.Fatalf("seed object %q: %v", key, err)
		}
	}
	return cfg, cl, prefix
}

// outsideKey is the seeded object that sits outside the configured prefix: the
// one a scoped list must not return and a get must refuse.
const outsideKey = "outside/secret"

// TestIntegrationS3ListScoped confirms enumeration returns only the objects under
// the configured prefix (the sibling object outside it is never listed).
func TestIntegrationS3ListScoped(t *testing.T) {
	cfg, api, prefix := integrationS3(t)
	items, next, err := cfg.list(context.Background(), api, "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("list returned %d items, want 3 (only in-prefix objects)", len(items))
	}
	if next != "" {
		t.Errorf("next cursor = %q, want empty (page not full)", next)
	}
	for _, it := range items {
		if !strings.HasPrefix(it.ID, prefix) {
			t.Errorf("item %q is not under the configured prefix %q", it.ID, prefix)
		}
		if it.Preview[fieldSize] == "" {
			t.Errorf("item %q has no size preview: %+v", it.ID, it.Preview)
		}
	}
}

// TestIntegrationS3GetMetadata fetches one object's metadata and confirms it is
// metadata-only JSON for the right key.
func TestIntegrationS3GetMetadata(t *testing.T) {
	cfg, api, prefix := integrationS3(t)
	key := prefix + "obj-00002"
	itemJSON, err := cfg.get(context.Background(), api, key)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	var meta map[string]any
	if err := json.Unmarshal(itemJSON, &meta); err != nil {
		t.Fatalf("decode item json: %v", err)
	}
	if meta[fieldKey] != key {
		t.Errorf("key = %v, want %q", meta[fieldKey], key)
	}
}

// TestIntegrationS3GetRejectsEscape proves the escape guard holds against a real
// endpoint: an object that exists outside the configured prefix cannot be fetched.
func TestIntegrationS3GetRejectsEscape(t *testing.T) {
	cfg, api, _ := integrationS3(t)
	if _, err := cfg.get(context.Background(), api, outsideKey); err == nil {
		t.Fatal("get of an object outside the prefix succeeded; escape guard broken")
	}
}
