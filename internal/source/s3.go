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

// s3.go is the S3 source driver, the object-store sibling of the Postgres driver
// (postgres.go). It upholds the same four invariants: reads are read-only (only
// ListObjects/StatObject are ever issued, never a write or delete), use a
// least-privilege operator-provisioned credential, are paged, and are
// size-bounded. The bucket and optional key prefix come only from the
// operator-provisioned Secret; dagweave sends only a SourceRef. The one untrusted
// value that reaches the driver is the object key (item_id) on GetSourceItem, and
// it is validated against the configured prefix before any object is touched
// (resolveKey). That check stops a caller fetching an object outside the source's
// scope.
//
// The S3 client is minio-go/v7, the same library the artifacts feature already
// vendors (internal/artifacts/resolver.go), so there is no second S3 SDK.
package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// sourceTypeS3 is the source type this driver serves.
const sourceTypeS3 = "s3"

// Source Secret data keys for an S3 source. The bucket, optional prefix and the
// least-privilege read credentials all live in the operator-provisioned Secret
// (Option A). Snake_case mirrors the Postgres driver's key style (postgres.go).
const (
	keyBucket          = "bucket"
	keyPrefix          = "prefix"
	keyRegion          = "region"
	keyEndpoint        = "endpoint"
	keyAccessKeyID     = "access_key_id"
	keySecretAccessKey = "secret_access_key"
	keySessionToken    = "session_token"
	// keyInsecure connects over plain HTTP (S3-compatible stores like MinIO in
	// tests). A scheme in the endpoint overrides it.
	keyInsecure = "insecure"
	// keyAddressingStyle picks how the bucket is addressed. Argo's spelling of
	// the values, this file's spelling of the key.
	keyAddressingStyle      = "addressing_style"
	addressingPath          = "path"
	addressingVirtualHosted = "virtual-hosted"
)

// Item field names used in list previews and the get() metadata JSON.
const (
	fieldKey          = "key"
	fieldSize         = "size"
	fieldLastModified = "last_modified"
	fieldContentType  = "content_type"
	fieldETag         = "etag"
)

// s3Config is an S3 source's full connection + scope, parsed from the k8s Secret
// the source resolves to. bucket + prefix are the operator-blessed scope (never
// author input); access/secret keys are the least-privilege read credential.
// Nothing here comes from dagweave or the author.
type s3Config struct {
	bucket string
	// prefix optionally narrows the source to a key prefix; empty means the whole
	// bucket. It bounds enumeration and is the allowlist a get() key must sit under.
	prefix          string
	region          string
	endpoint        string
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
	insecure        bool
	// addressingStyle is "path", "virtual-hosted", or empty to leave the choice
	// to minio-go.
	addressingStyle string
}

// parseS3Config reads a source Secret's data into a validated s3Config. bucket is
// required (there is nothing to read without it); everything else is optional
// (an empty endpoint means AWS S3, an empty prefix means the whole bucket).
//
//	bucket             - the bucket to enumerate            (required)
//	prefix             - optional key prefix to scope to    (optional)
//	region             - AWS region / signing region        (optional)
//	endpoint           - S3-compatible endpoint (e.g. minio) (optional; empty=AWS)
//	access_key_id      - read credential                     (optional; empty=anon)
//	secret_access_key  - read credential                     (optional)
//	session_token      - optional STS session token          (optional)
//	insecure           - "true"/"1": connect over plain HTTP (optional)
//	addressing_style   - "path" or "virtual-hosted"          (optional; empty=auto)
func parseS3Config(data map[string][]byte) (s3Config, error) {
	get := func(k string) string { return strings.TrimSpace(string(data[k])) }

	c := s3Config{
		bucket:          get(keyBucket),
		prefix:          get(keyPrefix),
		region:          get(keyRegion),
		endpoint:        get(keyEndpoint),
		accessKeyID:     get(keyAccessKeyID),
		secretAccessKey: get(keySecretAccessKey),
		sessionToken:    get(keySessionToken),
		// get trims, so a trailing newline still matches the enum.
		addressingStyle: get(keyAddressingStyle),
	}
	if v := get(keyInsecure); v != "" {
		c.insecure, _ = strconv.ParseBool(v)
	}
	if c.bucket == "" {
		return s3Config{}, configError(keyBucket, errors.New("source: s3 config missing 'bucket'"))
	}
	return c, nil
}

// s3API is the narrow slice of a minio client this driver depends on, so tests
// inject a stub and never touch a real endpoint (mirrors artifacts.Presigner). A
// *minio.Client satisfies it. Only read operations appear here: the driver has no
// way to write or delete, by construction.
type s3API interface {
	ListObjects(ctx context.Context, bucket string, opts minio.ListObjectsOptions) <-chan minio.ObjectInfo
	StatObject(ctx context.Context, bucket, object string, opts minio.StatObjectOptions) (minio.ObjectInfo, error)
}

// openS3 builds a read-only minio-go client from the parsed config. Construction
// is local (no network round-trip); the client only ever lists and stats.
func openS3(c s3Config) (s3API, error) {
	host, opts := s3ClientOptions(c)
	cl, err := minio.New(host, opts)
	if err != nil {
		return nil, fmt.Errorf("source: build s3 client: %w", err)
	}
	return cl, nil
}

// s3ClientOptions is everything openS3 hands minio-go. It is split out from
// openS3 so a test can add a Transport and still go through the real wiring.
func s3ClientOptions(c s3Config) (string, *minio.Options) {
	host, secure := s3EndpointHostSecure(c.endpoint, c.region, c.insecure)
	return host, &minio.Options{
		Creds:        credentials.NewStaticV4(c.accessKeyID, c.secretAccessKey, c.sessionToken),
		Secure:       secure,
		Region:       c.region,
		BucketLookup: s3BucketLookup(c.addressingStyle),
	}
}

// s3BucketLookup maps the Secret's addressing_style onto minio-go's bucket
// lookup. Unset or unrecognised leaves minio-go auto-detecting, and its
// auto-detection is virtual-hosted only for Amazon, Google and Aliyun endpoints
// (s3utils.IsVirtualHostSupported). MinIO, R2 and Backblaze get path style
// whatever they actually support, which is the case this key exists for.
func s3BucketLookup(style string) minio.BucketLookupType {
	switch style {
	case addressingPath:
		return minio.BucketLookupPath
	case addressingVirtualHosted:
		return minio.BucketLookupDNS
	default:
		return minio.BucketLookupAuto
	}
}

// s3EndpointHostSecure resolves the host[:port] minio-go wants and whether to use
// TLS. An empty endpoint targets AWS S3 (region-specific host when a region is
// set). A scheme in the endpoint (http/https) decides TLS and overrides insecure;
// otherwise TLS is on unless insecure is set. Mirrors artifacts.endpointHostSecure.
func s3EndpointHostSecure(endpoint, region string, insecure bool) (string, bool) {
	if endpoint == "" {
		if region != "" {
			return "s3." + region + ".amazonaws.com", true
		}
		return "s3.amazonaws.com", true
	}
	if strings.Contains(endpoint, "://") {
		if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
			return u.Host, u.Scheme != "http"
		}
	}
	return endpoint, !insecure
}

// list enumerates one bounded, paged set of object previews under the configured
// bucket/prefix. Paging uses S3's lexicographic key order: cursor is the last key
// of the previous page (StartAfter, exclusive), the object-store analogue of the
// Postgres driver's offset. A page never exceeds maxPageItems objects; each
// preview is a thin map (key, size, last_modified), so the list that transits
// dagweave stays small. next_cursor is empty when the source is
// exhausted (a short page).
func (c s3Config) list(ctx context.Context, api s3API, cursor string) ([]Item, string, error) {
	// A cancellable child context: once a full page is read we cancel and drain
	// the channel so minio-go's lister goroutine cannot leak (its ListObjects doc
	// requires draining after a cancel).
	lctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ch := api.ListObjects(lctx, c.bucket, minio.ListObjectsOptions{
		Prefix:     c.prefixBoundary(),
		Recursive:  true,
		StartAfter: cursor,
		MaxKeys:    maxPageItems,
	})

	var items []Item
	for obj := range ch {
		if obj.Err != nil {
			cancel()
			drainObjects(ch)
			return nil, "", fmt.Errorf("source: list s3 bucket %q: %w", c.bucket, obj.Err)
		}
		items = append(items, Item{
			ID: obj.Key,
			Preview: map[string]string{
				fieldKey:          truncate(obj.Key, maxPreviewValueLen),
				fieldSize:         strconv.FormatInt(obj.Size, 10),
				fieldLastModified: obj.LastModified.UTC().Format(time.RFC3339),
			},
		})
		if len(items) == maxPageItems {
			cancel()
			drainObjects(ch)
			break
		}
	}

	next := ""
	if len(items) == maxPageItems {
		next = items[len(items)-1].ID
	}
	return items, next, nil
}

// drainObjects consumes the rest of a minio ListObjects channel so its producing
// goroutine finishes cleanly after the context has been cancelled.
func drainObjects(ch <-chan minio.ObjectInfo) {
	for range ch { //nolint:revive // intentional drain
	}
}

// get returns one object's identity and metadata (key, size, last_modified,
// content_type, etag) as size-capped JSON. It is metadata-only: a StatObject is a
// HEAD, so no object bytes are downloaded and there is no unbounded transfer out
// of the cluster. itemID is the untrusted object key and is validated against the
// configured prefix by resolveKey before any S3 call, so a caller cannot fetch an
// object outside the source's scope.
func (c s3Config) get(ctx context.Context, api s3API, itemID string) ([]byte, error) {
	key, err := c.resolveKey(itemID)
	if err != nil {
		return nil, err
	}

	info, err := api.StatObject(ctx, c.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("source: stat s3 object %q: %w", key, err)
	}

	meta := map[string]any{
		fieldKey:          info.Key,
		fieldSize:         info.Size,
		fieldLastModified: info.LastModified.UTC().Format(time.RFC3339),
		fieldContentType:  info.ContentType,
		fieldETag:         strings.Trim(info.ETag, `"`),
	}
	itemJSON, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("source: encode s3 object %q: %w", key, err)
	}
	if len(itemJSON) > maxItemJSONBytes {
		return nil, fmt.Errorf("source: item %q exceeds %d-byte size cap", key, maxItemJSONBytes)
	}
	return itemJSON, nil
}

// resolveKey is the security control for GetSourceItem: the object key is the one
// untrusted value in the driver, so it must be proven to sit inside the source's
// operator-configured scope before any object is touched. A key is rejected if it
// is empty, absolute ("/..."), contains a "." or ".." path segment (traversal), or
// does not sit under the configured prefix. Keys returned by list() (real object
// keys under the prefix) always pass; a crafted key like "../other/secret",
// "/etc/passwd" or "data/../secret", or any key outside the prefix, is refused so
// it can never reach StatObject.
func (c s3Config) resolveKey(itemID string) (string, error) {
	if itemID == "" {
		return "", errors.New("source: empty item id")
	}
	if strings.HasPrefix(itemID, "/") {
		return "", fmt.Errorf("source: item %q is an absolute key outside the source scope", itemID)
	}
	for seg := range strings.SplitSeq(itemID, "/") {
		if seg == "." || seg == ".." {
			return "", fmt.Errorf("source: item %q escapes the source prefix", itemID)
		}
	}
	if b := c.prefixBoundary(); b != "" && !strings.HasPrefix(itemID, b) {
		return "", fmt.Errorf("source: item %q is outside the configured prefix %q", itemID, c.prefix)
	}
	return itemID, nil
}

// prefixBoundary returns the configured prefix as a real path boundary: an empty
// prefix stays empty (the whole bucket), otherwise it is forced to end with "/".
// Membership is then a directory boundary (HasPrefix against "public/"), not a
// raw string prefix (HasPrefix against "public"), so a sibling key like
// "public-internal/x" or "publications/secret.json" does not satisfy a configured
// prefix of "public". Both list() (the S3 list prefix) and resolveKey() (the get
// guard) confine to this same boundary.
func (c s3Config) prefixBoundary() string {
	if c.prefix == "" || strings.HasSuffix(c.prefix, "/") {
		return c.prefix
	}
	return c.prefix + "/"
}
