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

// Package artifacts turns a workflow's S3 output artifacts into presigned
// references for dagweave.
//
// The connector handles the bytes as little as it can: artifacts live in the
// user's own object store (S3 or an S3-compatible service such as MinIO). The
// connector is given scoped read credentials via an ArgoConnection's
// artifactRepoRef Secret and mints short-lived presigned GET URLs from them.
// dagweave downloads directly from the user's store using those URLs, and for a
// download that is the whole story. Viewing one is the exception, and fetch.go
// handles it: a presigned URL cannot carry the nosniff header or the
// Content-Security-Policy that make an untrusted artifact safe to open in a
// browser, so dagweave serves those bytes itself and reads them from here. The
// connector still copies nothing and keeps nothing. Presigning with minio-go and
// static credentials is a pure local computation (an HMAC over the request), so
// producing a URL needs no network call. An artifact's size and content type do
// need one: a HEAD per ref, which reads stored metadata and none of the object's
// bytes. Both go through the Presigner seam, so this package tests without a live
// endpoint.
package artifacts

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// DefaultTTL is the lifetime of a minted presigned URL when a Resolver sets no
// explicit TTL.
const DefaultTTL = time.Hour

// octetStream is the neutral binary type, and it turns up twice for unrelated
// reasons: it is what the presign tells the store to serve a download as, and it
// is what minio-go substitutes into ObjectInfo.ContentType for a HEAD that named
// no type at all. describe never puts the second one on the wire.
const octetStream = "application/octet-stream"

// Presigner mints presigned GET URLs for objects and reads their stored
// metadata. It is the narrow slice of a minio client this package depends on, so
// tests can inject a stub and never touch a real endpoint. A *minio.Client
// satisfies it. StatObject is a HEAD, so it stays inside the read-only,
// no-bytes posture the package doc describes.
type Presigner interface {
	PresignedGetObject(ctx context.Context, bucket, object string, expires time.Duration, reqParams url.Values) (*url.URL, error)
	StatObject(ctx context.Context, bucket, object string, opts minio.StatObjectOptions) (minio.ObjectInfo, error)
}

// Config is the S3 connection parsed from an artifactRepoRef Secret's data.
type Config struct {
	Bucket          string
	Region          string
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string
	// Insecure connects to the endpoint over plain HTTP instead of HTTPS.
	Insecure bool
	// UseSDKCreds takes credentials from the pod's AWS identity in place of the
	// static keys: IRSA, EKS Pod Identity or the node's instance role, as Argo's
	// own useSDKCreds does.
	UseSDKCreds bool
	// AddressingStyle is Argo's S3Bucket.addressingStyle: "path",
	// "virtual-hosted", or empty to leave the choice to minio-go.
	AddressingStyle string
}

// Argo's two addressingStyle values, spelled as Argo spells them.
const (
	addressingStylePath          = "path"
	addressingStyleVirtualHosted = "virtual-hosted"
)

// ConfigFromSecret parses an artifactRepoRef Secret's data into a Config.
//
// Recognised keys: bucket, region, endpoint, accessKeyID, secretAccessKey and
// the optional sessionToken, useSDKCreds and insecure ("true"/"1" enable them) and
// addressingStyle ("path" or "virtual-hosted", spelled as Argo spells it). An
// endpoint is required because the user's store is not assumed to be AWS
// S3; everything else may be empty (e.g. anonymous read or ambient region).
func ConfigFromSecret(data map[string][]byte) (Config, error) {
	cfg := Config{
		Bucket:          string(data["bucket"]),
		Region:          string(data["region"]),
		Endpoint:        string(data["endpoint"]),
		AccessKeyID:     string(data["accessKeyID"]),
		SecretAccessKey: string(data["secretAccessKey"]),
		SessionToken:    string(data["sessionToken"]),
		// Trimmed so a trailing newline still matches the enum.
		AddressingStyle: strings.TrimSpace(string(data["addressingStyle"])),
	}
	if v := strings.TrimSpace(string(data["insecure"])); v != "" {
		cfg.Insecure, _ = strconv.ParseBool(v)
	}
	if v := strings.TrimSpace(string(data["useSDKCreds"])); v != "" {
		cfg.UseSDKCreds, _ = strconv.ParseBool(v)
	}
	if cfg.Endpoint == "" {
		return Config{}, errors.New("artifacts: repo secret missing 'endpoint'")
	}
	return cfg, nil
}

// Resolver builds (and caches) an S3 presigner per Secret ref for the process
// lifetime and turns a workflow's S3 output artifacts into ArtifactRefs.
type Resolver struct {
	// TTL is the lifetime of minted presigned URLs; zero uses DefaultTTL.
	TTL time.Duration

	// NewPresigner builds a Presigner from a Config. It defaults to a minio-go
	// client; tests inject a stub so presigning needs no endpoint.
	NewPresigner func(Config) (Presigner, error)

	mu    sync.Mutex
	byRef map[string]Presigner
}

// WorkflowArtifacts returns the S3 output artifacts declared across a workflow's
// nodes as ArtifactRefs, in a deterministic order (nodes sorted by id, artifacts
// in declared order).
//
// Every declared S3 artifact yields a ref carrying name/s3_bucket/s3_key so
// dagweave always learns the artifact exists. A presigned GET URL is attached
// A presigned GET URL is attached only when cfg is non-nil (the caller has
// confirmed the artifacts feature is on and an artifactRepoRef Secret is
// configured) and a client builds; when cfg is nil the refs carry no URL.
// artifact that omits its own. Size and content type are read on the same pass,
// by describe below, and stay unset on any ref the store could not be asked
// about. The returned error reports a presigner-build, presign or stat failure;
// refs are still returned alongside it so reporting never stalls on a credential
// problem.
func (r *Resolver) WorkflowArtifacts(ctx context.Context, refKey string, cfg *Config, nodes wfv1Nodes) ([]*connectorv1.ArtifactRef, error) {
	defaultBucket := ""
	if cfg != nil {
		defaultBucket = cfg.Bucket
	}
	refs := extract(nodes, defaultBucket)
	if cfg == nil || len(refs) == 0 {
		return refs, nil
	}
	// The run's status waits on this. A store behind an egress policy that drops
	// the connection would otherwise hold it for minio-go's dial timeout on every
	// retry, so the whole pass gets storeTimeout and the refs go out without
	// whatever it could not finish.
	ctx, cancel := context.WithTimeout(ctx, storeTimeout)
	defer cancel()

	p, err := r.presigner(refKey, *cfg)
	if err != nil {
		return refs, fmt.Errorf("artifacts: build presigner for %q: %w", refKey, err)
	}

	ttl := r.TTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}

	attachment := attachmentParams()

	var errs []error
	for _, ref := range refs {
		if ref.GetS3Bucket() == "" || ref.GetS3Key() == "" {
			continue
		}
		if err := describe(ctx, p, ref); err != nil {
			errs = append(errs, err)
		}
		u, err := p.PresignedGetObject(ctx, ref.GetS3Bucket(), ref.GetS3Key(), ttl, attachment)
		if err != nil {
			errs = append(errs, fmt.Errorf("presign %s/%s: %w", ref.GetS3Bucket(), ref.GetS3Key(), err))
			continue
		}
		ref.PresignedUrl = u.String()
	}
	return refs, errors.Join(errs...)
}

// storeTimeout bounds the store calls one status report makes. A var so a test can shorten it.
var storeTimeout = 10 * time.Second

// attachmentParams is what every presign tells the store to serve the object as.
// No filename: it would come from a key the workflow chose, and the store echoes it into a header.
func attachmentParams() url.Values {
	return url.Values{
		"response-content-disposition": []string{"attachment"},
		"response-content-type":        []string{octetStream},
	}
}

// Renew signs one fresh download URL for an object, the same way
// WorkflowArtifacts signs the ones it reports, and returns when the signature
// runs out. It makes no network call: presigning is local.
func (r *Resolver) Renew(ctx context.Context, refKey string, cfg Config, bucket, key string) (string, time.Time, error) {
	if bucket == "" {
		bucket = cfg.Bucket
	}
	if bucket == "" {
		return "", time.Time{}, Refuse("artifacts: no bucket to sign for; the command named none and the artifact repo secret has none either")
	}
	if key == "" {
		return "", time.Time{}, Refuse("artifacts: no object key to sign")
	}
	p, err := r.presigner(refKey, cfg)
	if err != nil {
		return "", time.Time{}, fmt.Errorf("artifacts: build presigner for %q: %w", refKey, err)
	}
	ttl := r.TTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	signed := time.Now()
	u, err := p.PresignedGetObject(ctx, bucket, key, ttl, attachmentParams())
	if err != nil {
		return "", time.Time{}, fmt.Errorf("presign %s/%s: %w", bucket, key, err)
	}
	return u.String(), signed.Add(ttl), nil
}

// describe fills in one ref's size and content type from a HEAD against the
// store, and leaves either one unset when the store did not report it.
//
// Neither value can be taken from the obvious field on ObjectInfo. ContentType
// there reads application/octet-stream whenever the response carried no
// Content-Type at all, because minio-go substitutes that, so the raw header is
// read back out of Metadata instead. Size there is -1 when the response carried
// no Content-Length, which is not the same thing as an object of zero bytes.
func describe(ctx context.Context, p Presigner, ref *connectorv1.ArtifactRef) error {
	info, err := p.StatObject(ctx, ref.GetS3Bucket(), ref.GetS3Key(), minio.StatObjectOptions{})
	if err != nil {
		return fmt.Errorf("stat %s/%s: %w", ref.GetS3Bucket(), ref.GetS3Key(), err)
	}
	if info.Size >= 0 {
		ref.SizeBytes = &info.Size
	}
	ref.ContentType = strings.TrimSpace(info.Metadata.Get("Content-Type"))
	return nil
}

// presigner returns a cached Presigner for refKey, building one from cfg on first
// use. Clients are cached per ref for the process lifetime, mirroring the offload
// reader cache; a later credential rotation in the Secret is not picked up until
// restart, which is acceptable for read-only presigning creds.
func (r *Resolver) presigner(refKey string, cfg Config) (Presigner, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.byRef[refKey]; ok {
		return p, nil
	}
	build := r.NewPresigner
	if build == nil {
		build = newMinioPresigner
	}
	p, err := build(cfg)
	if err != nil {
		return nil, err
	}
	if r.byRef == nil {
		r.byRef = map[string]Presigner{}
	}
	r.byRef[refKey] = p
	return p, nil
}

// newMinioPresigner builds a minio-go client from cfg. Construction is local
// (no network round-trip), and the client only ever presigns, so the scoped read
// credentials never fetch bytes.
func newMinioPresigner(cfg Config) (Presigner, error) {
	return newMinioClient(cfg)
}

// newMinioClient turns a Config into a client. Shared with the upload path so the
// two directions cannot end up reading one Secret as two different endpoints.
func newMinioClient(cfg Config) (*minio.Client, error) {
	host, secure := endpointHostSecure(cfg.Endpoint, cfg.Insecure)
	creds := credentials.NewStaticV4(cfg.AccessKeyID, cfg.SecretAccessKey, cfg.SessionToken)
	if cfg.UseSDKCreds {
		creds = credentials.NewIAM("")
	}
	c, err := minio.New(host, &minio.Options{
		Creds:        creds,
		Secure:       secure,
		Region:       cfg.Region,
		BucketLookup: bucketLookup(cfg.AddressingStyle),
	})
	if err != nil {
		return nil, err
	}
	// minio-go swaps an Amazon endpoint for its dualstack name by default. Dial
	// the endpoint the Secret names, which is the one an egress policy allows.
	c.SetS3EnableDualstack(false)
	return c, nil
}

// bucketLookup maps Argo's addressingStyle onto minio-go's bucket lookup, using
// the same switch Argo's own S3 driver uses. Unset or unrecognised leaves
// minio-go auto-detecting, which means virtual-hosted for Amazon, Google and
// Aliyun endpoints and path style for everyone else.
func bucketLookup(style string) minio.BucketLookupType {
	switch style {
	case addressingStylePath:
		return minio.BucketLookupPath
	case addressingStyleVirtualHosted:
		return minio.BucketLookupDNS
	default:
		return minio.BucketLookupAuto
	}
}

// endpointHostSecure splits an endpoint into the host[:port] minio-go wants and
// whether to use TLS. A scheme in the endpoint (http:// or https://) decides TLS
// and overrides the insecure flag; otherwise TLS is on unless insecure is set.
func endpointHostSecure(endpoint string, insecure bool) (string, bool) {
	if strings.Contains(endpoint, "://") {
		if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
			return u.Host, u.Scheme != "http"
		}
	}
	return endpoint, !insecure
}
