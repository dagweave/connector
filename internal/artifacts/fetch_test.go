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

// The size ceiling and the perimeter, the two things this path has to get right.
// The ceiling is asserted as a GetObject that never happened, not as an error
// string: refusing after the bytes are already in the process would defeat the
// point of refusing, because the reply travels up the same stream every run's
// status does.
package artifacts

import (
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
)

// stubGetter stands in for the user's store and counts what it was asked to do.
type stubGetter struct {
	size    int64
	statErr error
	body    []byte
	getErr  error

	stats  int
	gets   int
	bucket string
	key    string
}

func (g *stubGetter) StatObject(
	_ context.Context, bucket, object string, _ minio.StatObjectOptions,
) (minio.ObjectInfo, error) {
	g.stats++
	g.bucket, g.key = bucket, object
	if g.statErr != nil {
		return minio.ObjectInfo{}, g.statErr
	}
	return minio.ObjectInfo{Size: g.size}, nil
}

func (g *stubGetter) GetObject(
	_ context.Context, bucket, object string, _ minio.GetObjectOptions,
) (io.ReadCloser, error) {
	g.gets++
	g.bucket, g.key = bucket, object
	if g.getErr != nil {
		return nil, g.getErr
	}
	return io.NopCloser(strings.NewReader(string(g.body))), nil
}

func fetcherOver(g *stubGetter) *Fetcher {
	return &Fetcher{NewGetter: func(Config) (Getter, error) { return g, nil }}
}

func TestFetchReturnsTheObject(t *testing.T) {
	g := &stubGetter{size: 5, body: []byte("hello")}
	got, err := fetcherOver(g).Fetch(context.Background(), "argo-system/repo", testConfig(),
		FetchRequest{Bucket: "reports", Key: "runs/1/out.html", MaxBytes: 1024})
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if string(got) != "hello" {
		t.Errorf("got %q, want hello", got)
	}
	if g.bucket != "reports" || g.key != "runs/1/out.html" {
		t.Errorf("read %s/%s, want reports/runs/1/out.html", g.bucket, g.key)
	}
}

// The one that matters. An oversized artifact sent anyway would be an oversized
// StatusUpdate, which connect-go drops whole, taking the status stream for every
// run on the cluster with it.
func TestFetchRefusesAnOversizedObjectWithoutReadingIt(t *testing.T) {
	g := &stubGetter{size: 4097}
	_, err := fetcherOver(g).Fetch(context.Background(), "argo-system/repo", testConfig(),
		FetchRequest{Bucket: "reports", Key: "big.html", MaxBytes: 4096})
	if err == nil {
		t.Fatal("a 4097-byte object passed a 4096-byte limit")
	}
	if g.gets != 0 {
		t.Errorf("the store was read %d times for an object that was refused", g.gets)
	}
	for _, want := range []string{"4097", "4096"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not name %s", err, want)
		}
	}
	// A refusal is the operator's to act on, so it crosses the perimeter whole.
	if PublicMessage(err) != err.Error() {
		t.Errorf("the refusal was flattened to %q", PublicMessage(err))
	}
}

// A caller cannot raise the ceiling by asking for more, including by asking for
// so much that the uint64 on the wire lands negative in an int64.
func TestFetchClampsWhatTheCallerAsksFor(t *testing.T) {
	for _, tc := range []struct {
		name string
		max  int64
	}{
		{"above the ceiling", math.MaxInt64},
		{"unset", 0},
		{"negative, as a huge uint64 arrives", -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := &stubGetter{size: MaxFetchBytes + 1}
			_, err := fetcherOver(g).Fetch(context.Background(), "argo-system/repo", testConfig(),
				FetchRequest{Bucket: "reports", Key: "big.html", MaxBytes: tc.max})
			if err == nil {
				t.Fatalf("an object one byte over MaxFetchBytes was served for max_bytes=%d", tc.max)
			}
			if g.gets != 0 {
				t.Errorf("the store was read for an object that was refused")
			}
		})
	}
}

// The HEAD and the GET are two round trips, so the object can change between
// them. Reading one byte past the limit is what tells the difference between an
// object that fits and one that was silently cut off.
func TestFetchRefusesAnObjectThatGrewSinceTheHead(t *testing.T) {
	g := &stubGetter{size: 4, body: []byte("hello")}
	_, err := fetcherOver(g).Fetch(context.Background(), "argo-system/repo", testConfig(),
		FetchRequest{Bucket: "reports", Key: "growing.html", MaxBytes: 4})
	if err == nil {
		t.Fatal("5 bytes were served under a 4-byte limit")
	}
	if !strings.Contains(err.Error(), "grew") {
		t.Errorf("refusal %q does not say the object grew", err)
	}
}

func TestFetchFallsBackToTheConfiguredBucket(t *testing.T) {
	g := &stubGetter{size: 2, body: []byte("hi")}
	if _, err := fetcherOver(g).Fetch(context.Background(), "argo-system/repo", testConfig(),
		FetchRequest{Key: "runs/1/out.html", MaxBytes: 1024}); err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if g.bucket != "argo-artifacts" {
		t.Errorf("read bucket %q, want the config's argo-artifacts", g.bucket)
	}
}

func TestFetchRefusesWhenNothingNamesABucket(t *testing.T) {
	g := &stubGetter{}
	_, err := fetcherOver(g).Fetch(context.Background(), "argo-system/repo", Config{Endpoint: "s3:9000"},
		FetchRequest{Key: "runs/1/out.html"})
	if err == nil {
		t.Fatal("a fetch with no bucket anywhere was attempted")
	}
	if g.stats != 0 {
		t.Errorf("the store was reached with no bucket to reach it in")
	}
}

// The perimeter. dagweave supplies the bucket and the key and got both from this
// connector; where the store lives it has never been told, and a minio error
// says so in the first clause.
func TestAStoreErrorDoesNotCarryTheEndpointAcross(t *testing.T) {
	g := &stubGetter{statErr: errors.New(`Get "https://s3.internal.corp:9000/reports/out.html": dial tcp: no route to host`)}
	_, err := fetcherOver(g).Fetch(context.Background(), "argo-system/repo", testConfig(),
		FetchRequest{Bucket: "reports", Key: "out.html", MaxBytes: 1024})
	if err == nil {
		t.Fatal("a store that refused the HEAD produced no error")
	}
	// The local log keeps all of it; that is the half of the split that makes the operator able to diagnose.
	if !strings.Contains(err.Error(), "s3.internal.corp") {
		t.Errorf("the local error lost the detail: %v", err)
	}
	if got := PublicMessage(err); strings.Contains(got, "s3.internal.corp") {
		t.Errorf("the endpoint crossed the perimeter in %q", got)
	}
	if got := PublicMessage(err); got != msgFetchFailed {
		t.Errorf("public message is %q, want the flattened one", got)
	}
}

// An error nobody marked flattens too: the default is the flattened one.
func TestAnUnmarkedErrorFlattens(t *testing.T) {
	if got := PublicMessage(errors.New("minio: endpoint s3.internal.corp:9000 is unreachable")); got != msgFetchFailed {
		t.Errorf("public message is %q, want the flattened one", got)
	}
	if got := PublicMessage(nil); got != "" {
		t.Errorf("public message for no error is %q, want empty", got)
	}
}
