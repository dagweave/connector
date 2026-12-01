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
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/minio/minio-go/v7"
)

// refusingPutter fails the test if the store is reached at all. Every guard in
// the upload path is supposed to fire before a single byte leaves, so a test that
// only checked the returned error would pass on a version that wrote first and
// complained afterwards.
type refusingPutter struct{ t *testing.T }

func (p refusingPutter) PutObject(
	_ context.Context, bucket, object string, _ io.Reader, _ int64, _ minio.PutObjectOptions,
) (minio.UploadInfo, error) {
	p.t.Helper()
	p.t.Fatalf("the store was written to (%s/%s) on an upload that should have been refused first", bucket, object)
	return minio.UploadInfo{}, nil
}

// recordingPutter takes the write and remembers what it was asked to do.
type recordingPutter struct {
	bucket string
	object string
	body   []byte
	opts   minio.PutObjectOptions
	calls  int
}

func (p *recordingPutter) PutObject(
	_ context.Context, bucket, object string, r io.Reader, size int64, opts minio.PutObjectOptions,
) (minio.UploadInfo, error) {
	body, err := io.ReadAll(r)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	p.calls++
	p.bucket, p.object, p.body, p.opts = bucket, object, body, opts
	return minio.UploadInfo{Bucket: bucket, Key: object, Size: size}, nil
}

// testConfig is the operator's Secret, as far as these tests care.
func testConfig() Config {
	return Config{Bucket: "argo-artifacts", Endpoint: "s3.example:9000", Insecure: true}
}

// uploaderWith builds an Uploader over p, skipping the minio client entirely.
func uploaderWith(p Putter) *Uploader {
	return &Uploader{NewPutter: func(Config) (Putter, error) { return p, nil }}
}

// TestUploadWritesUnderTheConnectorsOwnKey is the shape of the whole feature: the
// caller hands over a leaf name, and everything about where the object goes is
// decided here.
func TestUploadWritesUnderTheConnectorsOwnKey(t *testing.T) {
	p := &recordingPutter{}
	obj, err := uploaderWith(p).Upload(context.Background(), "ns/repo", testConfig(), Request{
		Namespace: "argo", CommandID: "cmd-1", Filename: "seed.csv", Content: []byte("id,rows\n1,alpha\n"),
	})
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if !strings.HasPrefix(obj.Key, "uploads/argo/") || !strings.HasSuffix(obj.Key, "/seed.csv") {
		t.Errorf("key = %q, want uploads/{namespace}/{uuid}/{filename}, which is where Argo's own server puts one",
			obj.Key)
	}
	if obj.Bucket != "argo-artifacts" || p.bucket != "argo-artifacts" {
		t.Errorf("bucket = %q / %q, want the one from the operator's Secret", obj.Bucket, p.bucket)
	}
	if string(p.body) != "id,rows\n1,alpha\n" {
		t.Errorf("the store received %q, not the file", p.body)
	}
}

// TestUploadIsOnePutTheStoreCanRefuseWhole is the partial-upload answer, checked
// where it is actually decided. Multipart on, or no Content-MD5, and a severed
// connection can leave an object a workflow then reads as if it were the file.
func TestUploadIsOnePutTheStoreCanRefuseWhole(t *testing.T) {
	p := &recordingPutter{}
	if _, err := uploaderWith(p).Upload(context.Background(), "ns/repo", testConfig(), Request{
		Namespace: "argo", CommandID: "cmd-1", Filename: "seed.csv", Content: []byte("hello"),
	}); err != nil {
		t.Fatalf("upload: %v", err)
	}
	if !p.opts.DisableMultipart {
		t.Error("multipart is enabled, so an interrupted upload can leave parts nobody will abort")
	}
	if !p.opts.SendContentMd5 {
		t.Error("no Content-MD5, so the store cannot tell a truncated body from the file")
	}
}

// TestUploadRefusesAHostileFilename is the defence against a caller who names the
// destination through the one field they control. Each case asserts the store was
// never reached, because refusing after writing is not refusing.
func TestUploadRefusesAHostileFilename(t *testing.T) {
	for name, filename := range map[string]string{
		"traversal":          "../../etc/passwd",
		"absolute":           "/etc/passwd",
		"nested":             "a/b.csv",
		"windows separator":  `..\..\secret`,
		"dot":                ".",
		"dotdot":             "..",
		"trailing dot slash": "seed.csv/.",
		"empty":              "",
		"newline":            "seed\n.csv",
		"nul":                "seed\x00.csv",
		"too long":           strings.Repeat("a", maxFilenameBytes+1),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := uploaderWith(refusingPutter{t}).Upload(context.Background(), "ns/repo", testConfig(), Request{
				Namespace: "argo", CommandID: "cmd-1", Filename: filename, Content: []byte("x"),
			})
			if err == nil {
				t.Fatalf("%q was accepted as a filename", filename)
			}
		})
	}
}

// TestUploadDrawsTheControlLineAtC0PlusDEL pins the edge of the filename check,
// not its middle. The table above carries only 0x00 and 0x0a, both below 0x20,
// so it reads the same whether the check is this one, unicode.IsControl, or C0
// with DEL dropped.
//
// Acceptance is the half worth writing down. dagweave runs the same test before
// it dispatches, so widening this to unicode.IsControl would refuse a name both
// ends have accepted so far, and would refuse it at the far end of a run the near
// end had already let through.
func TestUploadDrawsTheControlLineAtC0PlusDEL(t *testing.T) {
	_, err := uploaderWith(refusingPutter{t}).Upload(context.Background(), "ns/repo", testConfig(), Request{
		Namespace: "argo", CommandID: "cmd-1", Filename: "seed\x7f.csv", Content: []byte("x"),
	})
	if err == nil {
		t.Error("DEL was accepted in a filename, and it is the last segment of a key some store writes down")
	}

	p := &recordingPutter{}
	obj, err := uploaderWith(p).Upload(context.Background(), "ns/repo", testConfig(), Request{
		Namespace: "argo", CommandID: "cmd-1", Filename: "seed\u0085.csv", Content: []byte("x"),
	})
	if err != nil {
		t.Fatalf("U+0085 was refused (%v); the check is C0 plus DEL and dagweave accepts this name today", err)
	}
	if !strings.HasSuffix(obj.Key, "/seed\u0085.csv") {
		t.Errorf("key = %q, want it to end in the name as it was given", obj.Key)
	}
}

// TestUploadRefusesANamespaceThatIsNotOne closes the other half of the key. An
// ArgoConnection with an empty spec.namespaces serves whatever arrives, so the
// resolve that routes this command will not catch a namespace full of slashes.
func TestUploadRefusesANamespaceThatIsNotOne(t *testing.T) {
	for _, ns := range []string{"../../elsewhere", "Argo", "argo/prod", "", strings.Repeat("n", 64)} {
		t.Run(ns, func(t *testing.T) {
			_, err := uploaderWith(refusingPutter{t}).Upload(context.Background(), "ns/repo", testConfig(), Request{
				Namespace: ns, CommandID: "cmd-1", Filename: "seed.csv", Content: []byte("x"),
			})
			if err == nil {
				t.Fatalf("%q was accepted as a namespace, and it is a segment of the object key", ns)
			}
		})
	}
}

// TestUploadIsCappedToTheByte holds the ceiling exactly where it is written down.
// The over-cap case is four times the limit as well as one byte over: a cap that
// only fires at the boundary would still let the interesting case through.
func TestUploadIsCappedToTheByte(t *testing.T) {
	for name, size := range map[string]int{
		"at the limit":    MaxUploadBytes,
		"one byte over":   MaxUploadBytes + 1,
		"four times over": MaxUploadBytes * 4,
	} {
		t.Run(name, func(t *testing.T) {
			over := size > MaxUploadBytes
			var p Putter = &recordingPutter{}
			if over {
				p = refusingPutter{t}
			}
			_, err := uploaderWith(p).Upload(context.Background(), "ns/repo", testConfig(), Request{
				Namespace: "argo", CommandID: "cmd-1", Filename: "big.bin", Content: make([]byte, size),
			})
			switch {
			case over && err == nil:
				t.Fatalf("a %d-byte file was accepted against a %d-byte limit", size, MaxUploadBytes)
			case over && !strings.Contains(err.Error(), strconv.Itoa(size)):
				t.Errorf("the refusal does not name the size somebody sent: %q", err)
			case over && !strings.Contains(err.Error(), strconv.Itoa(MaxUploadBytes)):
				t.Errorf("the refusal does not name the limit: %q", err)
			case !over && err != nil:
				t.Fatalf("a file of exactly the limit was refused: %v", err)
			}
		})
	}
}

// TestTheKeyIsStableAcrossARedelivery covers why the uuid is derived and not
// drawn. dagweave redelivers commands after a reconnect; a fresh uuid each time
// would leave a copy of the file under a key nothing ever references.
func TestTheKeyIsStableAcrossARedelivery(t *testing.T) {
	first, err := ObjectKey("argo", "cmd-1", "seed.csv")
	if err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	again, err := ObjectKey("argo", "cmd-1", "seed.csv")
	if err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	if first != again {
		t.Errorf("a redelivered command wrote %q the second time, not %q", again, first)
	}
	other, err := ObjectKey("argo", "cmd-2", "seed.csv")
	if err != nil {
		t.Fatalf("second command: %v", err)
	}
	if other == first {
		t.Errorf("two different commands share the key %q, so one upload lands on the other's object", first)
	}
}

// TestUploadNeedsABucketFromTheSecret keeps the destination on the operator's
// side of the line: with no bucket configured there is nowhere to fall back to.
func TestUploadNeedsABucketFromTheSecret(t *testing.T) {
	cfg := testConfig()
	cfg.Bucket = ""
	_, err := uploaderWith(refusingPutter{t}).Upload(context.Background(), "ns/repo", cfg, Request{
		Namespace: "argo", CommandID: "cmd-1", Filename: "seed.csv", Content: []byte("x"),
	})
	if err == nil || !strings.Contains(err.Error(), "bucket") {
		t.Fatalf("err = %v, want a refusal naming the missing bucket", err)
	}
}
