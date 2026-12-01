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

package artifacts

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	"github.com/minio/minio-go/v7"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// offlineStat wraps a real presigner and answers the HEAD locally. Presigning is
// an HMAC and needs no endpoint, but a stat does, and every endpoint named in
// this file is a host nobody serves: minio-go spends about five seconds per
// artifact proving that before it gives up.
type offlineStat struct{ Presigner }

func (offlineStat) StatObject(context.Context, string, string, minio.StatObjectOptions) (minio.ObjectInfo, error) {
	return minio.ObjectInfo{Size: -1}, nil
}

// realPresigner is the production minio-go client with only its HEAD stubbed, for
// the tests below that are about the URL it signs.
func realPresigner(c Config) (Presigner, error) {
	p, err := newMinioPresigner(c)
	if err != nil {
		return nil, err
	}
	return offlineStat{p}, nil
}

// oneS3Node is a workflow node map with a single S3 output artifact.
func oneS3Node(name, bucket, key string) wfv1.Nodes {
	return wfv1.Nodes{
		"n1": {ID: "n1", Outputs: &wfv1.Outputs{Artifacts: wfv1.Artifacts{s3Art(name, bucket, key)}}},
	}
}

// TestPresignRealMinio drives the real minio-go presigner (no network: v4
// presigning is a local HMAC) and asserts the URL targets the right bucket/key
// and carries a signature and the configured expiry.
func TestPresignRealMinio(t *testing.T) {
	r := &Resolver{TTL: time.Hour, NewPresigner: realPresigner}
	cfg := &Config{
		Bucket:          "default-bucket",
		Region:          "us-east-1",
		Endpoint:        "localhost:9000", // path-style: bucket lands in the path
		AccessKeyID:     "AKIAEXAMPLE",
		SecretAccessKey: "secretkey",
		Insecure:        true,
	}

	refs, err := r.WorkflowArtifacts(context.Background(), "ns/repo", cfg,
		oneS3Node("model", "bucket-a", "runs/model.pkl"))
	if err != nil {
		t.Fatalf("WorkflowArtifacts: %v", err)
	}
	if len(refs) != 1 {
		t.Fatalf("refs = %d, want 1", len(refs))
	}
	raw := refs[0].GetPresignedUrl()
	if raw == "" {
		t.Fatal("expected a presigned URL")
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse presigned url: %v", err)
	}
	if u.Host != "localhost:9000" {
		t.Errorf("host = %q, want localhost:9000", u.Host)
	}
	if u.Scheme != "http" { // insecure -> http
		t.Errorf("scheme = %q, want http", u.Scheme)
	}
	if !strings.Contains(u.Path, "bucket-a") || !strings.Contains(u.Path, "runs/model.pkl") {
		t.Errorf("path = %q, want it to target bucket-a/runs/model.pkl", u.Path)
	}
	q := u.Query()
	if q.Get("X-Amz-Signature") == "" {
		t.Error("presigned URL missing X-Amz-Signature")
	}
	if got := q.Get("X-Amz-Expires"); got != "3600" {
		t.Errorf("X-Amz-Expires = %q, want 3600", got)
	}
	if q.Get("X-Amz-Credential") == "" {
		t.Error("presigned URL missing X-Amz-Credential")
	}
}

// TestPresignAddressingStyle checks that the addressing style in the artifact
// repo Secret changes the URL someone clicks in the run view, not just a field on
// a struct. Presigning is a local HMAC, so the endpoint below never has to exist.
// Unset must still land on path style for a non-AWS host, which is what people on
// MinIO get.
func TestPresignAddressingStyle(t *testing.T) {
	const endpoint = "minio.example.test:9000"

	cases := []struct {
		name     string
		style    string
		wantHost string
		wantPath string
	}{
		{"unset keeps auto-detection", "", endpoint, "/bucket-a/runs/model.pkl"},
		{"path", "path", endpoint, "/bucket-a/runs/model.pkl"},
		{"virtual-hosted", "virtual-hosted", "bucket-a." + endpoint, "/runs/model.pkl"},
		{"unrecognised falls back to auto", "dns", endpoint, "/bucket-a/runs/model.pkl"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := &Resolver{TTL: time.Hour, NewPresigner: realPresigner}
			cfg := &Config{
				Bucket:          "bucket-a",
				Region:          "us-east-1",
				Endpoint:        endpoint,
				AccessKeyID:     "AKIAEXAMPLE",
				SecretAccessKey: "secretkey",
				Insecure:        true,
				AddressingStyle: c.style,
			}

			refs, err := r.WorkflowArtifacts(context.Background(), "ns/repo", cfg,
				oneS3Node("model", "bucket-a", "runs/model.pkl"))
			if err != nil {
				t.Fatalf("WorkflowArtifacts: %v", err)
			}
			u, err := url.Parse(refs[0].GetPresignedUrl())
			if err != nil {
				t.Fatalf("parse presigned url: %v", err)
			}
			t.Logf("addressingStyle=%q -> %s", c.style, refs[0].GetPresignedUrl())
			if u.Host != c.wantHost {
				t.Errorf("host = %q, want %q", u.Host, c.wantHost)
			}
			if u.Path != c.wantPath {
				t.Errorf("path = %q, want %q", u.Path, c.wantPath)
			}
			if u.Query().Get("X-Amz-Signature") == "" {
				t.Error("presigned URL missing X-Amz-Signature")
			}
		})
	}
}

// stubPresigner records how it is called and returns a deterministic URL. stat
// and statErr are what its HEAD answers with.
type stubPresigner struct {
	calls      int
	lastTTL    time.Duration
	lastParams url.Values

	stat      minio.ObjectInfo
	statErr   error
	statCalls int
}

func (s *stubPresigner) PresignedGetObject(_ context.Context, bucket, object string, expires time.Duration, reqParams url.Values) (*url.URL, error) {
	s.calls++
	s.lastTTL = expires
	s.lastParams = reqParams
	return &url.URL{Scheme: "https", Host: "example.test", Path: "/" + bucket + "/" + object}, nil
}

func (s *stubPresigner) StatObject(_ context.Context, _, _ string, _ minio.StatObjectOptions) (minio.ObjectInfo, error) {
	s.statCalls++
	if s.statErr != nil {
		return minio.ObjectInfo{}, s.statErr
	}
	return s.stat, nil
}

// headers is the ObjectInfo.Metadata a store's HEAD response produces. minio-go
// copies the response headers it recognises into that map verbatim, so a header
// the store never sent is absent here.
func headers(kv ...string) http.Header {
	h := http.Header{}
	for i := 0; i+1 < len(kv); i += 2 {
		h.Set(kv[i], kv[i+1])
	}
	return h
}

// TestFeatureGateNoPresign proves that when cfg is nil (artifacts feature off or
// no repo secret) refs are still produced but carry no presigned URL, and the
// presigner is never built.
func TestFeatureGateNoPresign(t *testing.T) {
	built := 0
	r := &Resolver{NewPresigner: func(Config) (Presigner, error) {
		built++
		return &stubPresigner{}, nil
	}}

	refs, err := r.WorkflowArtifacts(context.Background(), "", nil,
		oneS3Node("model", "bucket-a", "runs/model.pkl"))
	if err != nil {
		t.Fatalf("WorkflowArtifacts: %v", err)
	}
	if len(refs) != 1 {
		t.Fatalf("refs = %d, want 1", len(refs))
	}
	if refs[0].GetS3Bucket() != "bucket-a" || refs[0].GetS3Key() != "runs/model.pkl" {
		t.Errorf("ref bucket/key not surfaced: %+v", refs[0])
	}
	if refs[0].GetPresignedUrl() != "" {
		t.Errorf("feature off must not presign, got %q", refs[0].GetPresignedUrl())
	}
	if built != 0 {
		t.Errorf("presigner built %d times with feature off, want 0", built)
	}
}

// TestPresignerCachedPerRef proves the client is built once per Secret ref and
// reused, and that the configured TTL flows through to the presigner.
func TestPresignerCachedPerRef(t *testing.T) {
	stub := &stubPresigner{}
	built := 0
	r := &Resolver{
		TTL: 15 * time.Minute,
		NewPresigner: func(Config) (Presigner, error) {
			built++
			return stub, nil
		},
	}
	cfg := &Config{Bucket: "b", Endpoint: "localhost:9000"}

	for i := range 3 {
		if _, err := r.WorkflowArtifacts(context.Background(), "ns/repo", cfg,
			oneS3Node("a", "b", "k")); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if built != 1 {
		t.Errorf("presigner built %d times, want 1 (cached per ref)", built)
	}
	if stub.lastTTL != 15*time.Minute {
		t.Errorf("presign TTL = %v, want 15m", stub.lastTTL)
	}
}

// TestDefaultTTL confirms a zero TTL falls back to DefaultTTL.
func TestDefaultTTL(t *testing.T) {
	stub := &stubPresigner{}
	r := &Resolver{NewPresigner: func(Config) (Presigner, error) { return stub, nil }}
	if _, err := r.WorkflowArtifacts(context.Background(), "ns/repo",
		&Config{Endpoint: "localhost:9000"}, oneS3Node("a", "b", "k")); err != nil {
		t.Fatal(err)
	}
	if stub.lastTTL != DefaultTTL {
		t.Errorf("TTL = %v, want DefaultTTL %v", stub.lastTTL, DefaultTTL)
	}
}

func TestConfigFromSecret(t *testing.T) {
	cfg, err := ConfigFromSecret(map[string][]byte{
		"bucket":          []byte("b"),
		"region":          []byte("us-west-2"),
		"endpoint":        []byte("s3.example.com"),
		"accessKeyID":     []byte("AK"),
		"secretAccessKey": []byte("SK"),
		"sessionToken":    []byte("ST"),
		"insecure":        []byte("true"),
		"addressingStyle": []byte("virtual-hosted\n"),
	})
	if err != nil {
		t.Fatalf("ConfigFromSecret: %v", err)
	}
	if cfg.Bucket != "b" || cfg.Region != "us-west-2" || cfg.Endpoint != "s3.example.com" ||
		cfg.AccessKeyID != "AK" || cfg.SecretAccessKey != "SK" || cfg.SessionToken != "ST" || !cfg.Insecure ||
		cfg.AddressingStyle != "virtual-hosted" {
		t.Errorf("parsed config = %+v", cfg)
	}

	if _, err := ConfigFromSecret(map[string][]byte{"bucket": []byte("b")}); err == nil {
		t.Error("expected error when endpoint missing")
	}
}

func TestEndpointHostSecure(t *testing.T) {
	cases := []struct {
		endpoint   string
		insecure   bool
		wantHost   string
		wantSecure bool
	}{
		{"s3.amazonaws.com", false, "s3.amazonaws.com", true},
		{"s3.amazonaws.com", true, "s3.amazonaws.com", false},
		{"https://minio.example.com:9000", false, "minio.example.com:9000", true},
		{"http://localhost:9000", false, "localhost:9000", false},
	}
	for _, c := range cases {
		host, secure := endpointHostSecure(c.endpoint, c.insecure)
		if host != c.wantHost || secure != c.wantSecure {
			t.Errorf("endpointHostSecure(%q,%v) = (%q,%v), want (%q,%v)",
				c.endpoint, c.insecure, host, secure, c.wantHost, c.wantSecure)
		}
	}
}

// TestPresignAsksForAnAttachment pins the two response overrides on the presigned
// URL. dagweave redirects a download and does not proxy it, so unbounded size
// never crosses it, and that holds only while the store is told to hand the bytes
// over as a download and not serve them inline.
func TestPresignAsksForAnAttachment(t *testing.T) {
	stub := &stubPresigner{}
	r := &Resolver{NewPresigner: func(Config) (Presigner, error) { return stub, nil }}
	if _, err := r.WorkflowArtifacts(context.Background(), "ns/repo",
		&Config{Bucket: "b", Endpoint: "localhost:9000"},
		oneS3Node("a", "b", "runs/r1/report.html")); err != nil {
		t.Fatal(err)
	}
	if got := stub.lastParams.Get("response-content-disposition"); got != "attachment" {
		t.Errorf("response-content-disposition = %q, want attachment; without it the store serves the object inline and an HTML artifact runs on whatever origin fetched it", got)
	}
	if got := stub.lastParams.Get("response-content-type"); got != "application/octet-stream" {
		t.Errorf("response-content-type = %q, want application/octet-stream; the connector has no type it chose at report time, so it must not let the store name one", got)
	}
	if got := stub.lastParams.Get("response-content-disposition"); strings.Contains(got, "filename") {
		t.Errorf("the disposition names a filename (%q); it would come from a key the workflow chose and the store echoes it into a header", got)
	}
}

// statResolver is a Resolver whose HEAD and presign both come from stub.
func statResolver(stub *stubPresigner) *Resolver {
	return &Resolver{NewPresigner: func(Config) (Presigner, error) { return stub, nil }}
}

// describeOne runs one artifact through the resolver and hands back the ref.
func describeOne(t *testing.T, stub *stubPresigner) *connectorv1.ArtifactRef {
	t.Helper()
	refs, err := statResolver(stub).WorkflowArtifacts(context.Background(), "ns/repo",
		&Config{Bucket: "b", Endpoint: "localhost:9000"},
		oneS3Node("report", "b", "runs/r1/report.html"))
	if err != nil {
		t.Fatalf("WorkflowArtifacts: %v", err)
	}
	if len(refs) != 1 {
		t.Fatalf("refs = %d, want 1", len(refs))
	}
	if stub.statCalls != 1 {
		t.Fatalf("StatObject called %d times, want 1", stub.statCalls)
	}
	return refs[0]
}

// TestSizeAndContentTypeComeFromTheStore is why the HEAD exists at all: Argo's
// declared output artifacts carry a name, a bucket and a key and nothing about
// the object, so both new fields have to come from the store or not at all.
func TestSizeAndContentTypeComeFromTheStore(t *testing.T) {
	ref := describeOne(t, &stubPresigner{stat: minio.ObjectInfo{
		Size:     4096,
		Metadata: headers("Content-Length", "4096", "Content-Type", "text/html; charset=utf-8"),
	}})

	if ref.SizeBytes == nil {
		t.Fatal("size unset after a HEAD that reported one")
	}
	if got := ref.GetSizeBytes(); got != 4096 {
		t.Errorf("size = %d, want 4096", got)
	}
	if got := ref.GetContentType(); got != "text/html; charset=utf-8" {
		t.Errorf("content type = %q, want the header the store sent", got)
	}
}

// TestStoreThatNamesNoTypeReportsNone is the assertion that keeps a guess off the
// wire. minio-go fills ObjectInfo.ContentType with application/octet-stream
// whenever the HEAD carried no Content-Type at all, so reading that field would
// tell dagweave the store named a type when it named nothing, and dagweave has
// no way left to tell the two apart.
func TestStoreThatNamesNoTypeReportsNone(t *testing.T) {
	ref := describeOne(t, &stubPresigner{stat: minio.ObjectInfo{
		Size:        10,
		ContentType: octetStream,
		Metadata:    headers("Content-Length", "10"),
	}})

	if got := ref.GetContentType(); got != "" {
		t.Errorf("content type = %q, want empty: the store named none, and octet-stream is the client library's substitute rather than the store's word", got)
	}
}

// TestStoreThatReportsNoLengthLeavesSizeUnset is the same rule for size. minio-go
// leaves ObjectInfo.Size at -1 when the HEAD carried no Content-Length, and the
// field has to stay absent and not land on zero, which is an empty file.
func TestStoreThatReportsNoLengthLeavesSizeUnset(t *testing.T) {
	ref := describeOne(t, &stubPresigner{stat: minio.ObjectInfo{
		Size:     -1,
		Metadata: headers("Content-Type", "application/pdf"),
	}})

	if ref.SizeBytes != nil {
		t.Errorf("size = %d, want unset: the store reported no Content-Length", ref.GetSizeBytes())
	}
	if got := ref.GetContentType(); got != "application/pdf" {
		t.Errorf("content type = %q, want application/pdf; one field failing must not take the other with it", got)
	}
}

// TestZeroByteObjectIsReportedAsZero is the other half of that rule, and the
// reason size is an optional field: a step really can write nothing, and "empty"
// has to survive as a different answer from "nobody asked".
func TestZeroByteObjectIsReportedAsZero(t *testing.T) {
	ref := describeOne(t, &stubPresigner{stat: minio.ObjectInfo{
		Size:     0,
		Metadata: headers("Content-Length", "0", "Content-Type", "text/plain"),
	}})

	if ref.SizeBytes == nil {
		t.Fatal("an empty object came back as unset, so dagweave cannot tell it from an object nobody statted")
	}
	if got := ref.GetSizeBytes(); got != 0 {
		t.Errorf("size = %d, want 0", got)
	}
}

// TestStatFailureStillReportsTheArtifact: a store that refuses the HEAD must cost
// the size and content type and nothing else. The refs still go out with name,
// bucket and key, the URL is still signed, and the failure comes back as an error
// the watcher logs, not as a status report that never happens.
func TestStatFailureStillReportsTheArtifact(t *testing.T) {
	stub := &stubPresigner{statErr: errors.New("AccessDenied")}
	refs, err := statResolver(stub).WorkflowArtifacts(context.Background(), "ns/repo",
		&Config{Bucket: "b", Endpoint: "localhost:9000"},
		oneS3Node("report", "b", "runs/r1/report.html"))

	if err == nil {
		t.Fatal("a refused HEAD returned no error, so nothing would reach the log")
	}
	if !strings.Contains(err.Error(), "AccessDenied") {
		t.Errorf("error = %v, want it to carry the store's reason", err)
	}
	if len(refs) != 1 {
		t.Fatalf("refs = %d, want 1: a failed HEAD must not drop the artifact", len(refs))
	}
	if refs[0].GetS3Bucket() != "b" || refs[0].GetS3Key() != "runs/r1/report.html" {
		t.Errorf("ref lost its identity: %+v", refs[0])
	}
	if refs[0].GetPresignedUrl() == "" {
		t.Error("a failed HEAD withheld the presigned URL, which does not depend on it")
	}
	if refs[0].SizeBytes != nil || refs[0].GetContentType() != "" {
		t.Errorf("size/content type invented after a failed HEAD: %v / %q",
			refs[0].SizeBytes, refs[0].GetContentType())
	}
}

// TestRenewSignsAFreshAttachmentLink drives the real presigner: the renewed URL
// targets the asked-for object, is served as an attachment, and the expiry the
// caller is told matches the one signed into it.
func TestRenewSignsAFreshAttachmentLink(t *testing.T) {
	r := &Resolver{TTL: 30 * time.Minute, NewPresigner: realPresigner}
	cfg := Config{Bucket: "default-bucket", Region: "us-east-1", Endpoint: "localhost:9000",
		AccessKeyID: "AKIAEXAMPLE", SecretAccessKey: "secretkey", Insecure: true}

	raw, expires, err := r.Renew(context.Background(), "ns/repo", cfg, "", "runs/model.pkl")
	if err != nil {
		t.Fatalf("Renew: %v", err)
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if !strings.Contains(u.Path, "default-bucket") || !strings.Contains(u.Path, "runs/model.pkl") {
		t.Errorf("path = %q, want the default bucket and the key", u.Path)
	}
	q := u.Query()
	if q.Get("X-Amz-Expires") != "1800" || q.Get("response-content-disposition") != "attachment" {
		t.Errorf("query = %v, want a 30 minute attachment link", q)
	}
	if d := time.Until(expires); d < 29*time.Minute || d > 31*time.Minute {
		t.Errorf("expiry is %v away, want about 30m", d)
	}
}

func TestRenewRefusesWhatItCannotSignFor(t *testing.T) {
	r := &Resolver{NewPresigner: realPresigner}
	if _, _, err := r.Renew(context.Background(), "ns/repo", Config{Endpoint: "localhost:9000"}, "", "k"); err == nil {
		t.Error("no bucket anywhere signed a link")
	}
	if _, _, err := r.Renew(context.Background(), "ns/repo", Config{Endpoint: "localhost:9000", Bucket: "b"}, "", ""); err == nil {
		t.Error("an empty key signed a link")
	}
}

// EKS Pod Identity hands the pod a credentials URL and a token file. With
// useSDKCreds the presigned URL is signed with what that URL returns.
func TestSDKCredsComeFromThePodIdentity(t *testing.T) {
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("pod-identity-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	var sawToken string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawToken = r.Header.Get("Authorization")
		_, _ = fmt.Fprintf(w, `{"AccessKeyId":"ASIAPODIDENTITY","SecretAccessKey":"sk","Token":"session","Expiration":%q}`,
			time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	defer srv.Close()
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", srv.URL)
	t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", tokenFile)

	cfg, err := ConfigFromSecret(map[string][]byte{
		"endpoint":    []byte("s3.eu-west-1.amazonaws.com"),
		"region":      []byte("eu-west-1"),
		"useSDKCreds": []byte("true"),
	})
	if err != nil {
		t.Fatalf("ConfigFromSecret: %v", err)
	}
	c, err := newMinioClient(cfg)
	if err != nil {
		t.Fatalf("newMinioClient: %v", err)
	}
	u, err := c.PresignedGetObject(context.Background(), "bucket-a", "runs/report.html", time.Hour, nil)
	if err != nil {
		t.Fatalf("presign: %v", err)
	}
	q := u.Query()
	if !strings.HasPrefix(q.Get("X-Amz-Credential"), "ASIAPODIDENTITY/") || q.Get("X-Amz-Security-Token") != "session" {
		t.Errorf("presigned with %q and token %q, want the pod identity credentials", q.Get("X-Amz-Credential"), q.Get("X-Amz-Security-Token"))
	}
	if sawToken != "pod-identity-token" {
		t.Errorf("credentials endpoint got Authorization %q, want the token file contents", sawToken)
	}
}

// An Amazon endpoint is signed and dialled as the Secret names it, not as the
// dualstack name minio-go would pick by default.
func TestAmazonEndpointIsNotSwappedForDualstack(t *testing.T) {
	c, err := newMinioClient(Config{Endpoint: "s3.eu-west-1.amazonaws.com", Region: "eu-west-1", AccessKeyID: "AK", SecretAccessKey: "SK"})
	if err != nil {
		t.Fatalf("newMinioClient: %v", err)
	}
	u, err := c.PresignedGetObject(context.Background(), "bucket-a", "runs/report.html", time.Hour, nil)
	if err != nil {
		t.Fatalf("presign: %v", err)
	}
	if strings.Contains(u.Host, "dualstack") || !strings.HasSuffix(u.Host, "s3.eu-west-1.amazonaws.com") {
		t.Errorf("presigned host = %q, want the endpoint from the Secret", u.Host)
	}
}

// hangingStore never answers, like a store behind an egress policy that drops the connection.
type hangingStore struct{}

func (hangingStore) PresignedGetObject(ctx context.Context, _, _ string, _ time.Duration, _ url.Values) (*url.URL, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (hangingStore) StatObject(ctx context.Context, _, _ string, _ minio.StatObjectOptions) (minio.ObjectInfo, error) {
	<-ctx.Done()
	return minio.ObjectInfo{}, ctx.Err()
}

// A store that never answers costs the status report storeTimeout, and the refs still come back.
func TestUnreachableStoreDoesNotHoldUpStatus(t *testing.T) {
	old := storeTimeout
	storeTimeout = 50 * time.Millisecond
	defer func() { storeTimeout = old }()

	r := &Resolver{NewPresigner: func(Config) (Presigner, error) { return hangingStore{}, nil }}
	start := time.Now()
	refs, err := r.WorkflowArtifacts(context.Background(), "ns/repo", &Config{Bucket: "bucket-a", Endpoint: "s3.example.test"},
		oneS3Node("report", "bucket-a", "runs/report.html"))
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("WorkflowArtifacts took %s against a store that never answers", took)
	}
	if err == nil {
		t.Error("expected an error for the store that never answered")
	}
	if len(refs) != 1 || refs[0].GetS3Key() != "runs/report.html" {
		t.Errorf("refs = %v, want the declared artifact without a URL", refs)
	}
}
