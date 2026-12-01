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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"k8s.io/apimachinery/pkg/util/validation"
)

// MaxUploadBytes is what one attached file may weigh, and it is derived. The
// bytes ride a Command, dagweave will not send a connector a message over
// connectorSendMaxBytes (4 MiB, in dagweave's api/connector_service.go), and
// connect-go answers an over-large message by discarding it whole with a
// resource_exhausted naming no file. So the number that matters is the one
// checked here, before the store is touched, where the refusal can carry the
// size and the limit. 3 MiB leaves a MiB for the rest of the message and for the
// fact that the 4 belongs to dagweave.
const MaxUploadBytes = 3 << 20

// uploadPrefix is the fixed root every uploaded object lands under. Argo's own
// server writes uploads/{namespace}/{uuid}/{filename} and a second convention in
// the same bucket would only make the objects harder to recognise.
const uploadPrefix = "uploads/"

// maxFilenameBytes caps the leaf. S3 allows 1024 bytes of key and the prefix,
// namespace and uuid spend about 110 of them, so this is nowhere near the real
// ceiling; it is here because a 900-byte filename is somebody probing.
const maxFilenameBytes = 255

// keyNamespace seeds the derived object uuid. Any constant would do; this one is
// fixed so a redelivered command lands on the key its first delivery wrote.
var keyNamespace = uuid.NewSHA1(uuid.NameSpaceURL, []byte("dagweave.io/run-artifact-uploads"))

// Putter is the narrow slice of a minio client the write path depends on, so a
// test can inject a stub and prove the guards with no endpoint at all. A
// *minio.Client satisfies it.
type Putter interface {
	PutObject(ctx context.Context, bucket, object string, reader io.Reader, size int64,
		opts minio.PutObjectOptions) (minio.UploadInfo, error)
}

// Request is one file to put, as the connector received it from dagweave.
type Request struct {
	// Namespace the run will execute in. It becomes a segment of the key, so it
	// is checked as a Kubernetes name and not trusted.
	Namespace string
	// CommandID correlates the command, and seeds the key's uuid so a redelivery
	// rewrites the same object instead of stranding a second copy.
	CommandID string
	// Filename is the leaf, with no directory part.
	Filename string
	// Content is the file, verbatim.
	Content []byte
}

// Object is where a completed upload landed.
type Object struct {
	Bucket string
	Key    string
}

// Uploader is the write direction, and the only thing in the connector that puts
// an object anywhere; the rest of this package presigns and reads metadata.
//
// The store and the credentials are the operator's, from the artifactRepoRef
// Secret in their own cluster. They are spent on a PutObject with bytes a user
// handed dagweave, so the destination cannot be named on the wire: a caller
// supplies a leaf filename and a namespace, and the key is built here under a
// fixed uploads/ prefix. Clients are cached per Secret ref for the process
// lifetime, the way Resolver caches presigners, so a rotated credential is
// picked up on restart.
type Uploader struct {
	// NewPutter builds a Putter from a Config. It defaults to a minio-go client;
	// tests inject a stub so the guards need no endpoint.
	NewPutter func(Config) (Putter, error)

	mu    sync.Mutex
	byRef map[string]Putter
}

// Upload writes one file and reports where it landed. Every refusal happens
// before the store is reached, so an error means nothing was written; an Object
// means the store confirmed the whole thing is there.
//
// The put is a single PUT with the length known up front and a Content-MD5 the
// server verifies. S3 publishes an object only on a complete, checked PUT, so a
// severed connection leaves the key absent and never holds a prefix of the file.
// Multipart is off because an interrupted multipart upload leaves parts behind
// that nobody is going to abort.
func (u *Uploader) Upload(ctx context.Context, refKey string, cfg Config, req Request) (Object, error) {
	if cfg.Bucket == "" {
		return Object{}, errors.New("artifacts: the artifact repo secret names no bucket to upload into")
	}
	if len(req.Content) > MaxUploadBytes {
		return Object{}, fmt.Errorf("artifacts: the attached file weighs %d bytes, over the %d-byte limit for one upload",
			len(req.Content), MaxUploadBytes)
	}
	key, err := ObjectKey(req.Namespace, req.CommandID, req.Filename)
	if err != nil {
		return Object{}, err
	}

	p, err := u.putter(refKey, cfg)
	if err != nil {
		return Object{}, fmt.Errorf("artifacts: build uploader for %q: %w", refKey, err)
	}
	opts := minio.PutObjectOptions{
		// A declared content type would be a claim about somebody else's bytes, and the read path serves every artifact as this for the same reason.
		ContentType:      octetStream,
		DisableMultipart: true,
		SendContentMd5:   true,
	}
	if _, err := p.PutObject(ctx, cfg.Bucket, key, bytes.NewReader(req.Content), int64(len(req.Content)), opts); err != nil {
		return Object{}, fmt.Errorf("artifacts: upload %s/%s: %w", cfg.Bucket, key, err)
	}
	return Object{Bucket: cfg.Bucket, Key: key}, nil
}

// ObjectKey builds the key one upload lands under:
// uploads/{namespace}/{uuid}/{filename}, the shape Argo's own server writes.
//
// The uuid is derived from the namespace and the command id and not drawn fresh,
// which gives a property a random one cannot: dagweave redelivers commands after
// a reconnect, and a redelivery then rewrites the same object with the same
// bytes instead of leaving a copy under a key nobody will reference. It is still
// a uuid, so a caller cannot aim it, and still fresh per command, so an upload
// cannot land on an object that is already there.
//
// The namespace is checked as a Kubernetes name because dagweave chooses it and
// an ArgoConnection with an empty spec.namespaces serves whatever string arrives.
func ObjectKey(namespace, commandID, filename string) (string, error) {
	if errs := validation.IsDNS1123Label(namespace); len(errs) > 0 {
		return "", fmt.Errorf("artifacts: %q is not a namespace name (%s), and it is part of the object key",
			namespace, strings.Join(errs, "; "))
	}
	if err := checkFilename(filename); err != nil {
		return "", err
	}
	id := uuid.NewSHA1(keyNamespace, []byte(namespace+"\x00"+commandID))
	return uploadPrefix + namespace + "/" + id.String() + "/" + filename, nil
}

// checkFilename refuses a name and does not repair one. path.Base("../../etc") is
// "etc" and looks harmless, but the file would then exist under a name its owner
// never typed and cannot search for, and nobody is told.
//
// Traversal matters even though an S3 key is a flat string. MinIO over a
// filesystem, and the several S3-compatible stores that do the same, turn the key
// back into a path when they write it down.
func checkFilename(name string) error {
	switch {
	case name == "":
		return errors.New("artifacts: the upload names no file")
	case len(name) > maxFilenameBytes:
		return fmt.Errorf("artifacts: the filename is %d bytes, over the %d-byte limit", len(name), maxFilenameBytes)
	case !utf8.ValidString(name):
		return errors.New("artifacts: the filename is not valid UTF-8")
	case strings.ContainsAny(name, `/\`):
		return fmt.Errorf("artifacts: %q carries a directory separator; a file is attached by its leaf name and the "+
			"connector chooses where it goes", name)
	case name == "." || name == "..":
		return fmt.Errorf("artifacts: %q is a directory reference, not a filename", name)
	case name != path.Clean(name):
		return fmt.Errorf("artifacts: %q is a path, not a filename", name)
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("artifacts: the filename carries the control character %q", r)
		}
	}
	return nil
}

// putter returns a cached Putter for refKey, building one from cfg on first use.
func (u *Uploader) putter(refKey string, cfg Config) (Putter, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if p, ok := u.byRef[refKey]; ok {
		return p, nil
	}
	build := u.NewPutter
	if build == nil {
		build = newMinioPutter
	}
	p, err := build(cfg)
	if err != nil {
		return nil, err
	}
	if u.byRef == nil {
		u.byRef = map[string]Putter{}
	}
	u.byRef[refKey] = p
	return p, nil
}

// newMinioPutter builds a minio-go client on the same endpoint, addressing and
// TLS rules the read path uses, because a write and a read that disagreed about
// which host the Secret meant would be the worst possible way to find out.
// Whether the credential in it may write is between the operator and their store.
func newMinioPutter(cfg Config) (Putter, error) {
	return newMinioClient(cfg)
}
