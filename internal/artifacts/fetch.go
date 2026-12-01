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
	"io"
	"sync"

	"github.com/minio/minio-go/v7"
)

// MaxFetchBytes is the most this side will read for one artifact, whatever the
// caller asked for. It matches dagweave's render cap, and both numbers exist
// because the bytes ride a StatusUpdate: dagweave reads at most 24 MiB off that
// stream, and connect-go answers an over-large message by dropping it whole. A
// caller that asks for more than this has the request refused, which keeps the
// status stream intact.
const MaxFetchBytes = 20 << 20

// msgFetchFailed is what a failure inside the user's store flattens to
// before it is relayed. A minio error quotes the endpoint it dialled, and where
// the store lives is the one fact on this path dagweave has never been told: it
// supplies a bucket and a key, both of which came from this connector in the
// first place, and nothing else.
const msgFetchFailed = "artifact read failed: could not read the object from the store"

// Getter is the narrow slice of a minio client the read path depends on, so a
// test can prove the guards with no endpoint at all. GetObject hands back an
// io.ReadCloser and not minio's own *Object, which is what lets a stub satisfy
// this; NewGetter's default adapts a real client to it.
type Getter interface {
	StatObject(ctx context.Context, bucket, object string, opts minio.StatObjectOptions) (minio.ObjectInfo, error)
	GetObject(ctx context.Context, bucket, object string, opts minio.GetObjectOptions) (io.ReadCloser, error)
}

// FetchRequest is one object to read, as the connector received it from dagweave.
type FetchRequest struct {
	// Bucket the object lives in. Empty falls back to the Config's own bucket,
	// the same fallback extract applies to an artifact that declares none.
	Bucket string
	// Key within the bucket.
	Key string
	// MaxBytes is what the caller will accept. Zero, negative or anything above
	// MaxFetchBytes all mean MaxFetchBytes.
	MaxBytes int64
}

// Fetcher reads one artifact's bytes out of the user's store.
//
// This is the only place in the connector that reads artifact content. The store
// and the credentials are the operator's own, from the artifactRepoRef Secret,
// the bytes are handed to dagweave and kept nowhere, and the read only happens
// because a redirect cannot carry the Content-Security-Policy that makes an
// artifact safe to open.
//
// Clients are cached per Secret ref for the process lifetime, the way Resolver
// caches presigners, so a rotated credential is picked up on restart.
type Fetcher struct {
	// NewGetter builds a Getter from a Config. It defaults to a minio-go client;
	// tests inject a stub so the guards need no endpoint.
	NewGetter func(Config) (Getter, error)

	mu    sync.Mutex
	byRef map[string]Getter
}

// Fetch reads one object whole and returns its bytes.
//
// The size is checked with a HEAD before a byte is read, because the refusal has
// to happen on this side. An object too large is not truncated and not streamed:
// it is refused, and dagweave falls back to the presigned download that never
// comes through here at all.
func (f *Fetcher) Fetch(ctx context.Context, refKey string, cfg Config, req FetchRequest) ([]byte, error) {
	bucket := req.Bucket
	if bucket == "" {
		bucket = cfg.Bucket
	}
	if bucket == "" {
		return nil, Refuse("artifacts: no bucket to read from; the command named none and the artifact repo secret has none either")
	}
	if req.Key == "" {
		return nil, Refuse("artifacts: no object key to read")
	}
	limit := req.MaxBytes
	if limit <= 0 || limit > MaxFetchBytes {
		limit = MaxFetchBytes
	}

	g, err := f.getter(refKey, cfg)
	if err != nil {
		return nil, fmt.Errorf("artifacts: build client for %s: %w", refKey, err)
	}

	info, err := g.StatObject(ctx, bucket, req.Key, minio.StatObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("artifacts: stat %s/%s: %w", bucket, req.Key, err)
	}
	if info.Size > limit {
		return nil, Refuse("artifacts: this artifact is %d bytes and %d is the most that can be viewed; download it instead", info.Size, limit)
	}

	obj, err := g.GetObject(ctx, bucket, req.Key, minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("artifacts: get %s/%s: %w", bucket, req.Key, err)
	}
	defer func() { _ = obj.Close() }()

	// One byte past the limit, so an object that grew since the HEAD is caught here and not served short.
	b, err := io.ReadAll(io.LimitReader(obj, limit+1))
	if err != nil {
		return nil, fmt.Errorf("artifacts: read %s/%s: %w", bucket, req.Key, err)
	}
	if int64(len(b)) > limit {
		return nil, Refuse("artifacts: this artifact grew past %d bytes while it was being read", limit)
	}
	return b, nil
}

// getter returns a cached Getter for refKey, building one from cfg on first use.
func (f *Fetcher) getter(refKey string, cfg Config) (Getter, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if g, ok := f.byRef[refKey]; ok {
		return g, nil
	}
	build := f.NewGetter
	if build == nil {
		build = newMinioGetter
	}
	g, err := build(cfg)
	if err != nil {
		return nil, err
	}
	if f.byRef == nil {
		f.byRef = map[string]Getter{}
	}
	f.byRef[refKey] = g
	return g, nil
}

// newMinioGetter builds a client from cfg and adapts its GetObject return type.
// It goes through the same newMinioClient the presign and upload paths use, so
// one Secret cannot be read as three different endpoints.
func newMinioGetter(cfg Config) (Getter, error) {
	c, err := newMinioClient(cfg)
	if err != nil {
		return nil, err
	}
	return minioGetter{c}, nil
}

// minioGetter widens *minio.Object to io.ReadCloser, which is all this package wants of it.
type minioGetter struct{ c *minio.Client }

func (m minioGetter) StatObject(
	ctx context.Context, bucket, object string, opts minio.StatObjectOptions,
) (minio.ObjectInfo, error) {
	return m.c.StatObject(ctx, bucket, object, opts)
}

func (m minioGetter) GetObject(
	ctx context.Context, bucket, object string, opts minio.GetObjectOptions,
) (io.ReadCloser, error) {
	return m.c.GetObject(ctx, bucket, object, opts)
}

// refusal marks an error whose text may cross the perimeter verbatim.
type refusal struct{ error }

// Refuse builds a refusal: a failure whose reason names only what the caller
// sent and what limits this side chose, so dagweave can be told all of it.
// Every refusal on this path is fixed by somebody changing a value they own.
func Refuse(format string, a ...any) error {
	return refusal{fmt.Errorf(format, a...)}
}

// PublicMessage returns what is safe to relay to dagweave for err. A Refuse says
// exactly what happened; anything else flattens to msgFetchFailed and the detail
// stays in the connector's local log, which is the split internal/source draws
// and for the same reason.
//
// The default is the flattened one. Everything on this path that is not a
// refusal came out of minio, including the client build, whose error quotes the
// endpoint from the Secret when the host does not parse.
func PublicMessage(err error) string {
	if err == nil {
		return ""
	}
	var r refusal
	if errors.As(err, &r) {
		return r.Error()
	}
	return msgFetchFailed
}
