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

package source

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
)

// validS3Secret is a well-formed S3 source Secret's data.
func validS3Secret() map[string][]byte {
	return map[string][]byte{
		"bucket":            []byte("prod-orders"),
		"prefix":            []byte("exports/"),
		"region":            []byte("us-east-1"),
		"endpoint":          []byte("minio.internal:9000"),
		"access_key_id":     []byte("AKIAEXAMPLE"),
		"secret_access_key": []byte("s3cret"),
		"insecure":          []byte("true"),
		// Trailing newline: what `kubectl create secret --from-file` leaves behind.
		"addressing_style": []byte("virtual-hosted\n"),
	}
}

func TestParseS3ConfigValid(t *testing.T) {
	c, err := parseS3Config(validS3Secret())
	if err != nil {
		t.Fatalf("parseS3Config: %v", err)
	}
	if c.bucket != "prod-orders" || c.prefix != "exports/" || c.region != "us-east-1" {
		t.Errorf("bucket/prefix/region = %q/%q/%q", c.bucket, c.prefix, c.region)
	}
	if c.endpoint != "minio.internal:9000" || c.accessKeyID != "AKIAEXAMPLE" || c.secretAccessKey != "s3cret" {
		t.Errorf("endpoint/creds parsed wrong: %+v", c)
	}
	if !c.insecure {
		t.Error("insecure=true not parsed")
	}
	if c.addressingStyle != "virtual-hosted" {
		t.Errorf("addressing_style = %q, want %q trimmed", c.addressingStyle, "virtual-hosted")
	}
}

func TestParseS3ConfigDefaults(t *testing.T) {
	// Only bucket is required; everything else may be empty.
	c, err := parseS3Config(map[string][]byte{"bucket": []byte("b")})
	if err != nil {
		t.Fatalf("parseS3Config: %v", err)
	}
	if c.prefix != "" || c.region != "" || c.endpoint != "" || c.insecure || c.addressingStyle != "" {
		t.Errorf("unexpected non-empty defaults: %+v", c)
	}
}

func TestParseS3ConfigMissingBucket(t *testing.T) {
	if _, err := parseS3Config(map[string][]byte{"region": []byte("us-east-1")}); err == nil {
		t.Fatal("parseS3Config without bucket: want error, got nil")
	}
}

// TestS3ResolveKeyAllowlist is the key security test: the untrusted object key
// on GetSourceItem must be proven to sit inside the source's operator-configured
// prefix, so a caller cannot escape the source's scope. Every escape attempt is
// rejected; every legitimate in-prefix key is accepted.
func TestS3ResolveKeyAllowlist(t *testing.T) {
	cfg := s3Config{bucket: "b", prefix: "exports/"}

	rejected := []struct{ name, key string }{
		{"empty", ""},
		{"absolute", "/etc/passwd"},
		{"parent traversal", "../other/secret"},
		{"embedded traversal", "exports/../secrets/key"},
		{"dot segment", "exports/./key"},
		{"outside prefix", "internal/secret"},
		{"prefix sibling", "exports-private/key"},
		{"bare traversal", ".."},
	}
	for _, tc := range rejected {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			if _, err := cfg.resolveKey(tc.key); err == nil {
				t.Fatalf("resolveKey(%q): want rejection, got nil error", tc.key)
			}
		})
	}

	accepted := []string{"exports/2026/orders.json", "exports/a.csv", "exports/deep/nested/x"}
	for _, key := range accepted {
		t.Run("accept/"+key, func(t *testing.T) {
			got, err := cfg.resolveKey(key)
			if err != nil {
				t.Fatalf("resolveKey(%q): unexpected error %v", key, err)
			}
			if got != key {
				t.Errorf("resolveKey(%q) = %q, want unchanged", key, got)
			}
		})
	}
}

// TestS3PrefixBoundaryRejectsSiblingPrefix checks that prefix confinement is a
// path boundary and not a raw string prefix. A prefix configured without a
// trailing slash ("public") must still reject a sibling key like
// "public-internal/x" or "publications/secret.json", which share a string prefix
// but do not sit under the "public/" directory boundary. A key genuinely under
// the boundary ("public/x") is accepted.
func TestS3PrefixBoundaryRejectsSiblingPrefix(t *testing.T) {
	// Configured prefix has no trailing slash, which is what a raw HasPrefix check gets wrong.
	cfg := s3Config{bucket: "b", prefix: "public"}

	rejected := []string{
		"public-internal/x",        // sibling prefix (shares "public" string prefix)
		"publications/secret.json", // sibling prefix (the finding's example)
		"publicfoo",                // sibling, no separator at all
		"internal/secret",          // unrelated prefix
		"public",                   // the bare prefix is the directory node, not an object under it
	}
	for _, key := range rejected {
		t.Run("reject/"+key, func(t *testing.T) {
			if _, err := cfg.resolveKey(key); err == nil {
				t.Fatalf("resolveKey(%q) under prefix %q: want rejection, got nil", key, cfg.prefix)
			}
		})
	}

	accepted := []string{"public/x", "public/deep/nested/y", "public/"}
	for _, key := range accepted {
		t.Run("accept/"+key, func(t *testing.T) {
			got, err := cfg.resolveKey(key)
			if err != nil {
				t.Fatalf("resolveKey(%q) under prefix %q: unexpected error %v", key, cfg.prefix, err)
			}
			if got != key {
				t.Errorf("resolveKey(%q) = %q, want unchanged", key, got)
			}
		})
	}
}

// TestS3ListUsesPrefixBoundary is the M2 list-side test: the S3 list prefix the
// driver sends is the normalized boundary ("public/"), not the raw configured
// "public", so a sibling prefix can never be enumerated either.
func TestS3ListUsesPrefixBoundary(t *testing.T) {
	api := &stubS3{objects: []minio.ObjectInfo{
		{Key: "public/a.json", LastModified: time.Unix(1, 0)},
		{Key: "public-internal/secret.json", LastModified: time.Unix(2, 0)},
		{Key: "publications/x.json", LastModified: time.Unix(3, 0)},
	}}
	cfg := s3Config{bucket: "b", prefix: "public"} // no trailing slash

	items, _, err := cfg.list(context.Background(), api, "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if api.listPrefix != "public/" {
		t.Fatalf("list Prefix = %q, want %q (normalized boundary)", api.listPrefix, "public/")
	}
	for _, it := range items {
		if !strings.HasPrefix(it.ID, "public/") {
			t.Errorf("list enumerated a sibling-prefix key outside the boundary: %q", it.ID)
		}
	}
}

// TestS3ResolveKeyNoPrefix confirms that with no configured prefix (whole bucket)
// only traversal/absolute keys are rejected; any other key is in scope.
func TestS3ResolveKeyNoPrefix(t *testing.T) {
	cfg := s3Config{bucket: "b"}
	if _, err := cfg.resolveKey("anything/goes.json"); err != nil {
		t.Errorf("resolveKey with no prefix rejected a plain key: %v", err)
	}
	// Traversal is still refused even without a prefix.
	if _, err := cfg.resolveKey("../secret"); err == nil {
		t.Error("resolveKey(../secret) with no prefix: want rejection, got nil")
	}
	if _, err := cfg.resolveKey("/absolute"); err == nil {
		t.Error("resolveKey(/absolute) with no prefix: want rejection, got nil")
	}
}

// stubS3 is an in-memory s3API. It honours Prefix and StartAfter exactly as S3
// does (lexicographic order, StartAfter exclusive), so the driver's pagination
// can be exercised with no network. It streams every matching object and respects
// context cancellation, mirroring minio-go's ListObjects contract.
type stubS3 struct {
	objects []minio.ObjectInfo // kept sorted by Key by the test

	stat       minio.ObjectInfo
	statErr    error
	statCalls  int
	statKeys   []string
	listPrefix string // records the Prefix the driver passed to ListObjects
}

func (s *stubS3) ListObjects(ctx context.Context, _ string, opts minio.ListObjectsOptions) <-chan minio.ObjectInfo {
	s.listPrefix = opts.Prefix
	ch := make(chan minio.ObjectInfo)
	go func() {
		defer close(ch)
		for _, o := range s.objects {
			if opts.Prefix != "" && !strings.HasPrefix(o.Key, opts.Prefix) {
				continue
			}
			if opts.StartAfter != "" && o.Key <= opts.StartAfter {
				continue
			}
			select {
			case ch <- o:
			case <-ctx.Done():
				ch <- minio.ObjectInfo{Err: ctx.Err()}
				return
			}
		}
	}()
	return ch
}

func (s *stubS3) StatObject(_ context.Context, _, object string, _ minio.StatObjectOptions) (minio.ObjectInfo, error) {
	s.statCalls++
	s.statKeys = append(s.statKeys, object)
	if s.statErr != nil {
		return minio.ObjectInfo{}, s.statErr
	}
	return s.stat, nil
}

// makeObjects builds n sorted objects under prefix, keyed obj-0000..obj-NNNN so
// lexicographic order matches numeric order.
func makeObjects(prefix string, n int) []minio.ObjectInfo {
	objs := make([]minio.ObjectInfo, n)
	for i := range objs {
		objs[i] = minio.ObjectInfo{
			Key:          fmt.Sprintf("%sobj-%05d", prefix, i),
			Size:         int64(i),
			LastModified: time.Unix(int64(1_700_000_000+i), 0),
		}
	}
	return objs
}

// TestS3ListBoundedAndPaged proves enumeration is bounded (never more than
// maxPageItems per page) and pages deterministically via the StartAfter cursor,
// walking a source larger than one page to exhaustion.
func TestS3ListBoundedAndPaged(t *testing.T) {
	total := 2*maxPageItems + 17
	api := &stubS3{objects: makeObjects("exports/", total)}
	cfg := s3Config{bucket: "b", prefix: "exports/"}
	ctx := context.Background()

	var seen []string
	cursor := ""
	pages := 0
	for {
		items, next, err := cfg.list(ctx, api, cursor)
		if err != nil {
			t.Fatalf("list page %d: %v", pages, err)
		}
		if len(items) > maxPageItems {
			t.Fatalf("page %d returned %d items, exceeds bound %d", pages, len(items), maxPageItems)
		}
		for _, it := range items {
			seen = append(seen, it.ID)
		}
		pages++
		if next == "" {
			break
		}
		cursor = next
		if pages > 10 {
			t.Fatal("pagination did not terminate")
		}
	}

	if len(seen) != total {
		t.Fatalf("walked %d objects across pages, want %d", len(seen), total)
	}
	// Keys came back in order, each exactly once.
	for i, key := range seen {
		want := fmt.Sprintf("exports/obj-%05d", i)
		if key != want {
			t.Fatalf("object %d = %q, want %q (order/dup broken)", i, key, want)
		}
	}
}

// TestS3ListPreview asserts a preview is thin: key, size and last_modified only.
func TestS3ListPreview(t *testing.T) {
	api := &stubS3{objects: []minio.ObjectInfo{{
		Key:          "exports/a.json",
		Size:         42,
		LastModified: time.Date(2026, 7, 20, 10, 0, 0, 0, time.UTC),
	}}}
	cfg := s3Config{bucket: "b", prefix: "exports/"}

	items, next, err := cfg.list(context.Background(), api, "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if next != "" {
		t.Errorf("next = %q, want empty (short page)", next)
	}
	if len(items) != 1 {
		t.Fatalf("items = %d, want 1", len(items))
	}
	it := items[0]
	if it.ID != "exports/a.json" {
		t.Errorf("id = %q, want the object key", it.ID)
	}
	if it.Preview[fieldKey] != "exports/a.json" {
		t.Errorf("preview key = %q", it.Preview[fieldKey])
	}
	if it.Preview[fieldSize] != "42" {
		t.Errorf("preview size = %q, want 42", it.Preview[fieldSize])
	}
	if it.Preview[fieldLastModified] != "2026-07-20T10:00:00Z" {
		t.Errorf("preview last_modified = %q", it.Preview[fieldLastModified])
	}
}

// TestS3ListSurfacesError confirms a lister error becomes a driver error.
func TestS3ListSurfacesError(t *testing.T) {
	api := &stubS3{objects: []minio.ObjectInfo{{Err: fmt.Errorf("access denied")}}}
	cfg := s3Config{bucket: "b"}
	if _, _, err := cfg.list(context.Background(), api, ""); err == nil {
		t.Fatal("list with a lister error: want error, got nil")
	}
}

// TestS3GetMetadata proves get() returns exactly the object's identity + metadata
// as JSON (metadata-only: no bytes downloaded), and that a legitimate key reaches
// StatObject.
func TestS3GetMetadata(t *testing.T) {
	api := &stubS3{stat: minio.ObjectInfo{
		Key:          "exports/a.json",
		Size:         128,
		LastModified: time.Date(2026, 7, 20, 10, 0, 0, 0, time.UTC),
		ContentType:  "application/json",
		ETag:         `"abc123"`,
	}}
	cfg := s3Config{bucket: "b", prefix: "exports/"}

	itemJSON, err := cfg.get(context.Background(), api, "exports/a.json")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if api.statCalls != 1 {
		t.Fatalf("StatObject called %d times, want 1", api.statCalls)
	}

	var meta map[string]any
	if err := json.Unmarshal(itemJSON, &meta); err != nil {
		t.Fatalf("decode item json: %v", err)
	}
	if meta[fieldKey] != "exports/a.json" {
		t.Errorf("key = %v", meta[fieldKey])
	}
	if meta[fieldSize] != float64(128) {
		t.Errorf("size = %v, want 128", meta[fieldSize])
	}
	if meta[fieldContentType] != "application/json" {
		t.Errorf("content_type = %v", meta[fieldContentType])
	}
	if meta[fieldETag] != "abc123" {
		t.Errorf("etag = %v, want unquoted abc123", meta[fieldETag])
	}
	if meta[fieldLastModified] != "2026-07-20T10:00:00Z" {
		t.Errorf("last_modified = %v", meta[fieldLastModified])
	}
}

// TestS3GetRejectsEscapeBeforeStat proves the prefix-escape guard fires before
// any S3 call: an out-of-scope key is refused and StatObject is never reached, so
// a caller can never fetch an object outside the source's configured prefix.
func TestS3GetRejectsEscapeBeforeStat(t *testing.T) {
	cfg := s3Config{bucket: "b", prefix: "exports/"}
	for _, key := range []string{"../other/secret", "/etc/passwd", "internal/secret", "exports/../secret"} {
		api := &stubS3{stat: minio.ObjectInfo{Key: key}}
		if _, err := cfg.get(context.Background(), api, key); err == nil {
			t.Fatalf("get(%q): want rejection, got nil", key)
		}
		if api.statCalls != 0 {
			t.Fatalf("get(%q) reached StatObject %d times; escape guard did not fire first", key, api.statCalls)
		}
	}
}

// emptyListingXML is a well-formed, empty ListObjectsV2 response, enough for
// minio-go to finish the call so the recorded request can be inspected.
const emptyListingXML = `<?xml version="1.0" encoding="UTF-8"?>` +
	`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
	`<Name>bucket-a</Name><Prefix>exports/</Prefix><KeyCount>0</KeyCount>` +
	`<MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>`

// recordedRequest is one request as the object store saw it.
type recordedRequest struct{ method, host, path string }

// recordingStore is an S3 stand-in that answers a list and a stat and remembers
// how it was addressed.
func recordingStore(t *testing.T) (*httptest.Server, *[]recordedRequest) {
	t.Helper()
	var (
		mu   sync.Mutex
		seen []recordedRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen = append(seen, recordedRequest{r.Method, r.Host, r.URL.Path})
		mu.Unlock()

		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", "8")
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Last-Modified", "Mon, 20 Jul 2026 10:00:00 GMT")
			w.Header().Set("ETag", `"abc123"`)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, emptyListingXML)
	}))
	t.Cleanup(srv.Close)
	return srv, &seen
}

// TestS3AddressingStyleRequestShape checks that the addressing_style in the
// source Secret changes the request the store receives, not just a field on a
// struct. Both driver calls are exercised because both break on a
// virtual-hosted-only store. The dialer below ignores the hostname and always
// lands on the test server, so "bucket-a.127.0.0.1" needs no DNS.
func TestS3AddressingStyleRequestShape(t *testing.T) {
	srv, seen := recordingStore(t)
	addr := srv.Listener.Addr().String()

	cases := []struct {
		name     string
		style    string
		wantHost string
		wantList string
		wantStat string
	}{
		{"unset keeps auto-detection", "", addr, "/bucket-a/", "/bucket-a/exports/a.json"},
		{"path", "path", addr, "/bucket-a/", "/bucket-a/exports/a.json"},
		{"virtual-hosted", "virtual-hosted", "bucket-a." + addr, "/", "/exports/a.json"},
		{"unrecognised falls back to auto", "dns", addr, "/bucket-a/", "/bucket-a/exports/a.json"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cfg := s3Config{
				bucket:          "bucket-a",
				prefix:          "exports/",
				region:          "us-east-1",
				endpoint:        addr,
				accessKeyID:     "AKIAEXAMPLE",
				secretAccessKey: "secretkey",
				insecure:        true,
				addressingStyle: c.style,
			}
			host, opts := s3ClientOptions(cfg)
			opts.Transport = &http.Transport{
				DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, network, addr)
				},
			}
			api, err := minio.New(host, opts)
			if err != nil {
				t.Fatalf("minio.New: %v", err)
			}

			*seen = nil
			if _, _, err := cfg.list(context.Background(), api, ""); err != nil {
				t.Fatalf("list: %v", err)
			}
			if _, err := cfg.get(context.Background(), api, "exports/a.json"); err != nil {
				t.Fatalf("get: %v", err)
			}
			if len(*seen) != 2 {
				t.Fatalf("recorded %d requests, want 2: %+v", len(*seen), *seen)
			}

			list, stat := (*seen)[0], (*seen)[1]
			t.Logf("addressing_style=%q list: Host=%s path=%s", c.style, list.host, list.path)
			t.Logf("addressing_style=%q stat: Host=%s path=%s", c.style, stat.host, stat.path)
			if list.host != c.wantHost || list.path != c.wantList {
				t.Errorf("ListObjects sent Host=%s path=%s, want Host=%s path=%s",
					list.host, list.path, c.wantHost, c.wantList)
			}
			if stat.host != c.wantHost || stat.path != c.wantStat {
				t.Errorf("StatObject sent Host=%s path=%s, want Host=%s path=%s",
					stat.host, stat.path, c.wantHost, c.wantStat)
			}
		})
	}
}

func TestS3EndpointHostSecure(t *testing.T) {
	cases := []struct {
		endpoint   string
		region     string
		insecure   bool
		wantHost   string
		wantSecure bool
	}{
		{"", "", false, "s3.amazonaws.com", true},
		{"", "eu-west-1", false, "s3.eu-west-1.amazonaws.com", true},
		{"minio.internal:9000", "", false, "minio.internal:9000", true},
		{"minio.internal:9000", "", true, "minio.internal:9000", false},
		{"http://localhost:9000", "", false, "localhost:9000", false},
		{"https://minio.example.com:9000", "", true, "minio.example.com:9000", true},
	}
	for _, c := range cases {
		host, secure := s3EndpointHostSecure(c.endpoint, c.region, c.insecure)
		if host != c.wantHost || secure != c.wantSecure {
			t.Errorf("s3EndpointHostSecure(%q,%q,%v) = (%q,%v), want (%q,%v)",
				c.endpoint, c.region, c.insecure, host, secure, c.wantHost, c.wantSecure)
		}
	}
}
