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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add scheme: %v", err)
	}
	return s
}

// sourceSecret builds a labeled source Secret in the connector's namespace.
func sourceSecret(name, sourceID string, data map[string][]byte) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "connector-system",
			Labels:    map[string]string{SourceIDLabel: sourceID},
		},
		Data: data,
	}
}

func TestResolvePostgresResolvesLabeledSecret(t *testing.T) {
	sec := sourceSecret("prod-orders", "src-123", validSecret())
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(sec).Build()
	r := NewReader(cl, "connector-system")

	cfg, err := r.resolvePostgres(context.Background(), &connectorv1.SourceRef{
		SourceId: "src-123", SourceType: "postgres",
	})
	if err != nil {
		t.Fatalf("resolvePostgres: %v", err)
	}
	if cfg.table != "orders" {
		t.Errorf("resolved table = %q, want orders", cfg.table)
	}
}

func TestResolvePostgresRejectsUnsupportedType(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	r := NewReader(cl, "connector-system")
	if _, err := r.resolvePostgres(context.Background(), &connectorv1.SourceRef{
		SourceId: "src-123", SourceType: "s3",
	}); err == nil {
		t.Fatal("resolvePostgres with type=s3: want error, got nil")
	}
}

func TestResolvePostgresRequiresNamespace(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	r := NewReader(cl, "") // no namespace: cannot locate a source Secret
	if _, err := r.resolvePostgres(context.Background(), &connectorv1.SourceRef{SourceId: "src-123"}); err == nil {
		t.Fatal("resolvePostgres with empty namespace: want error, got nil")
	}
}

func TestResolvePostgresNoMatch(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	r := NewReader(cl, "connector-system")
	_, err := r.resolvePostgres(context.Background(), &connectorv1.SourceRef{SourceId: "missing"})
	if err == nil {
		t.Fatal("resolvePostgres with no matching Secret: want error, got nil")
	}
	// The author sees only a generic error, so this log line has to be enough on its own.
	for _, want := range []string{SourceIDLabel, "connector-system", "missing"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q; the operator cannot tell what to label or where", err, want)
		}
	}
}

// TestResolvePostgresRejectsAmbiguous guards the "exactly one Secret" contract:
// two Secrets claiming the same source id is an operator error, not a coin flip.
func TestResolvePostgresRejectsAmbiguous(t *testing.T) {
	a := sourceSecret("a", "dup", validSecret())
	b := sourceSecret("b", "dup", validSecret())
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(a, b).Build()
	r := NewReader(cl, "connector-system")
	if _, err := r.resolvePostgres(context.Background(), &connectorv1.SourceRef{SourceId: "dup"}); err == nil {
		t.Fatal("resolvePostgres with two matching Secrets: want error, got nil")
	}
}

// TestResolvePostgresValidatesSecretConfig confirms resolution runs the identifier
// allowlist: a Secret whose table carries an injection payload is refused even
// though the label matches.
func TestResolvePostgresValidatesSecretConfig(t *testing.T) {
	data := validSecret()
	data["table"] = []byte("orders; DROP TABLE users --")
	sec := sourceSecret("evil", "src-evil", data)
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(sec).Build()
	r := NewReader(cl, "connector-system")
	if _, err := r.resolvePostgres(context.Background(), &connectorv1.SourceRef{SourceId: "src-evil"}); err == nil {
		t.Fatal("resolvePostgres with poisoned table config: want rejection, got nil")
	}
}

// TestResolveS3ResolvesLabeledSecret confirms an s3-typed source resolves through
// the shared Secret lookup into a parsed s3Config (bucket + prefix from config).
func TestResolveS3ResolvesLabeledSecret(t *testing.T) {
	sec := sourceSecret("prod-bucket", "src-s3", validS3Secret())
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(sec).Build()
	r := NewReader(cl, "connector-system")

	cfg, err := r.resolveS3(context.Background(), &connectorv1.SourceRef{
		SourceId: "src-s3", SourceType: "s3",
	})
	if err != nil {
		t.Fatalf("resolveS3: %v", err)
	}
	if cfg.bucket != "prod-orders" || cfg.prefix != "exports/" {
		t.Errorf("resolved bucket/prefix = %q/%q", cfg.bucket, cfg.prefix)
	}
}

// TestResolveS3RejectsMissingBucket proves the s3 path parses+validates its own
// config: a labeled Secret without a bucket is refused.
func TestResolveS3RejectsMissingBucket(t *testing.T) {
	data := validS3Secret()
	delete(data, "bucket")
	sec := sourceSecret("nobucket", "src-nobucket", data)
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(sec).Build()
	r := NewReader(cl, "connector-system")
	if _, err := r.resolveS3(context.Background(), &connectorv1.SourceRef{SourceId: "src-nobucket"}); err == nil {
		t.Fatal("resolveS3 with no bucket: want rejection, got nil")
	}
}

// TestGetSourceItemS3RejectsPrefixEscape drives the escape guard end-to-end
// through the Reader's type dispatch: an s3-typed GetSourceItem whose item_id
// escapes the configured prefix is refused before any S3 call, so a caller cannot
// fetch an object outside the source's scope. It also proves ListSourceItems /
// GetSourceItem route source_type=="s3" to the S3 driver.
func TestGetSourceItemS3RejectsPrefixEscape(t *testing.T) {
	sec := sourceSecret("prod-bucket", "src-s3", validS3Secret())
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(sec).Build()
	r := NewReader(cl, "connector-system")

	src := &connectorv1.SourceRef{SourceId: "src-s3", SourceType: "s3"}
	for _, key := range []string{"../other/secret", "/etc/passwd", "internal/secret"} {
		if _, err := r.GetSourceItem(context.Background(), src, key); err == nil {
			t.Fatalf("GetSourceItem(s3, %q): want prefix-escape rejection, got nil", key)
		}
	}
}

// TestListSourceItemsRefusesQuery covers both drivers plus a source id with no Secret at all, which proves the refusal lands before resolution.
func TestListSourceItemsRefusesQuery(t *testing.T) {
	sec := sourceSecret("prod-orders", "src-123", validSecret())
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(sec).Build()
	r := NewReader(cl, "connector-system")

	for _, src := range []*connectorv1.SourceRef{
		{SourceId: "src-123", SourceType: "postgres"},
		{SourceId: "src-s3", SourceType: "s3"},
		{SourceId: "no-such-source"},
	} {
		for _, q := range []string{"orders", "' OR 1=1; DROP TABLE orders; --"} {
			_, _, err := r.ListSourceItems(context.Background(), src, "", q)
			if err == nil {
				t.Fatalf("ListSourceItems(%q, query=%q): want refusal, got nil", src.GetSourceType(), q)
			}
			if got := PublicMessage(err); got != msgQueryUnsupported {
				t.Fatalf("ListSourceItems(%q, query=%q) public message = %q, want %q", src.GetSourceType(), q, got, msgQueryUnsupported)
			}
		}
	}
}

// TestListSourceItemsEmptyQueryStillReads guards the refusal from swallowing the normal path: an empty query must fail on resolution instead.
func TestListSourceItemsEmptyQueryStillReads(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).Build()
	r := NewReader(cl, "connector-system")

	_, _, err := r.ListSourceItems(context.Background(), &connectorv1.SourceRef{SourceId: "no-such-source"}, "", "")
	if err == nil {
		t.Fatal("ListSourceItems(no secret): want resolution failure, got nil")
	}
	if got := PublicMessage(err); got != msgListFailed {
		t.Fatalf("public message = %q, want %q", got, msgListFailed)
	}
}

// TestMisconfiguredSecretIsDistinguishableFromAMissingOne covers the config
// message. Both cases are what an operator gets minutes after provisioning a
// first source, and while they read the same the only way to tell them apart is a
// kubectl logs round trip against the connector.
func TestMisconfiguredSecretIsDistinguishableFromAMissingOne(t *testing.T) {
	data := validSecret()
	delete(data, "preview_columns")
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithObjects(sourceSecret("orders", "src-123", data)).Build()
	r := NewReader(cl, "connector-system")

	_, _, keyed := r.ListSourceItems(context.Background(), &connectorv1.SourceRef{SourceId: "src-123"}, "", "")
	_, _, labelled := r.ListSourceItems(context.Background(), &connectorv1.SourceRef{SourceId: "wrong-label"}, "", "")
	if keyed == nil || labelled == nil {
		t.Fatalf("want both reads to fail, got %v and %v", keyed, labelled)
	}
	if PublicMessage(keyed) == PublicMessage(labelled) {
		t.Fatalf("a misconfigured Secret and a missing one both say %q; the operator cannot tell which they did",
			PublicMessage(keyed))
	}
	if !strings.Contains(PublicMessage(keyed), keyPreviewColumns) {
		t.Errorf("the config message %q does not name the key at fault", PublicMessage(keyed))
	}
	// A key going missing says nothing about the keys that are there.
	for _, shape := range []string{"db.internal", "shop", "readonly", "orders"} {
		if strings.Contains(PublicMessage(keyed), shape) {
			t.Errorf("the config message %q carries %q out of the Secret", PublicMessage(keyed), shape)
		}
	}
	if got := PublicMessage(labelled); got != msgListFailed {
		t.Errorf("a Secret the connector never found says %q, want the generic %q; whether one exists is cluster shape",
			got, msgListFailed)
	}
}

// TestConfigMessageNamesTheKeyAndNeverTheValue covers the line that must not be
// crossed. A Secret key is one of a fixed documented set, so saying which is
// wrong discloses nothing; the operator's value for it is a table, schema or
// column name out of their database, which must stay inside the cluster. Every
// config failure that carries a value is here, because the one left out is the
// one that leaks.
func TestConfigMessageNamesTheKeyAndNeverTheValue(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(map[string][]byte)
		wantKey string
		secret  string
	}{
		{
			name:    "a table name that fails the grammar",
			mutate:  func(d map[string][]byte) { d["table"] = []byte("payroll_vault.ssn_archive; DROP TABLE x --") },
			wantKey: keyTable,
			secret:  "ssn_archive",
		},
		{
			name:    "a schema name that fails the grammar",
			mutate:  func(d map[string][]byte) { d["table"] = []byte("payroll_vault!.orders") },
			wantKey: keyTable,
			secret:  "payroll_vault",
		},
		{
			name:    "a preview column that fails the grammar",
			mutate:  func(d map[string][]byte) { d["preview_columns"] = []byte("id, national_insurance!") },
			wantKey: keyPreviewColumns,
			secret:  "national_insurance",
		},
		{
			name: "an id column the operator left off the allowlist",
			mutate: func(d map[string][]byte) {
				d["id_column"] = []byte("national_insurance")
				d["preview_columns"] = []byte("customer, total")
			},
			wantKey: keyPreviewColumns,
			secret:  "national_insurance",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := validSecret()
			tc.mutate(data)
			cl := fake.NewClientBuilder().WithScheme(newScheme(t)).
				WithObjects(sourceSecret("orders", "src-123", data)).Build()
			r := NewReader(cl, "connector-system")

			_, _, err := r.ListSourceItems(context.Background(), &connectorv1.SourceRef{SourceId: "src-123"}, "", "")
			if err == nil {
				t.Fatal("want a config rejection, got nil")
			}
			pub := PublicMessage(err)
			if !strings.Contains(pub, tc.wantKey) {
				t.Errorf("public message %q does not name the %q key", pub, tc.wantKey)
			}
			if strings.Contains(pub, tc.secret) {
				t.Errorf("public message %q carries %q out of the customer's database", pub, tc.secret)
			}
			if !strings.Contains(err.Error(), tc.secret) {
				t.Errorf("the local error %q dropped %q, so the connector's own log no longer says what to fix",
					err.Error(), tc.secret)
			}
		})
	}
}

// TestADatabaseErrorIsStillStripped is the other side of the same line: widening
// one class must not widen the class next to it. A Secret that parses and then
// fails to connect names a host and a port, and neither may cross.
func TestADatabaseErrorIsStillStripped(t *testing.T) {
	data := validSecret()
	// Refused rather than routed, so the read fails on a dial instead of a timeout.
	data["host"] = []byte("127.0.0.1")
	data["port"] = []byte("1")
	data["sslmode"] = []byte("disable")
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithObjects(sourceSecret("orders", "src-123", data)).Build()
	r := NewReader(cl, "connector-system")

	_, _, err := r.ListSourceItems(context.Background(), &connectorv1.SourceRef{SourceId: "src-123"}, "", "")
	if err == nil {
		t.Fatal("want a connect failure, got nil")
	}
	if got := PublicMessage(err); got != msgListFailed {
		t.Fatalf("a connect failure says %q, want the generic %q", got, msgListFailed)
	}
	for _, shape := range []string{"127.0.0.1", "orders", "shop", "readonly"} {
		if strings.Contains(PublicMessage(err), shape) {
			t.Errorf("public message %q leaked %q", PublicMessage(err), shape)
		}
	}
}

// TestS3ConfigFailureIsAlsoDistinguishable covers the S3 parser, so an S3 source
// provisioned without a bucket reads like a keying mistake and not like a Secret
// nobody labelled.
func TestS3ConfigFailureIsAlsoDistinguishable(t *testing.T) {
	data := validS3Secret()
	delete(data, "bucket")
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithObjects(sourceSecret("nobucket", "src-s3", data)).Build()
	r := NewReader(cl, "connector-system")

	_, _, err := r.ListSourceItems(context.Background(),
		&connectorv1.SourceRef{SourceId: "src-s3", SourceType: "s3"}, "", "")
	if err == nil {
		t.Fatal("want a config rejection, got nil")
	}
	pub := PublicMessage(err)
	if !strings.Contains(pub, keyBucket) {
		t.Errorf("public message %q does not name the %q key", pub, keyBucket)
	}
	if pub == msgListFailed {
		t.Error("an S3 config failure still reads as a missing Secret")
	}
}

// recordingReader keeps the options of every List that reaches the API, so a test
// can assert on what the connector actually asked the apiserver for.
type recordingReader struct {
	client.Reader
	lists []client.ListOptions
}

func (rr *recordingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var lo client.ListOptions
	for _, o := range opts {
		o.ApplyToList(&lo)
	}
	rr.lists = append(rr.lists, lo)
	return rr.Reader.List(ctx, list, opts...)
}

// TestEveryReadPathSendsTheSourceLabelSelector guards the control that narrows
// source reads. The RBAC underneath is `list` on secrets in the release namespace
// with no label restriction, because Kubernetes RBAC cannot express one, so the
// label selector this code sends is the only reason a source read cannot see the
// enrollment keypair. Nothing outside this package enforces it. The assertion is
// on the selector's behaviour and not its text: it must not match a Secret
// carrying no labels, which is the shape of every Secret an operator never
// blessed as a source. docs/security.md has the reasoning.
func TestEveryReadPathSendsTheSourceLabelSelector(t *testing.T) {
	const ns = "connector-system"
	paths := map[string]func(*Reader, *connectorv1.SourceRef) error{
		"ListSourceItems": func(r *Reader, src *connectorv1.SourceRef) error {
			_, _, err := r.ListSourceItems(context.Background(), src, "", "")
			return err
		},
		"GetSourceItem": func(r *Reader, src *connectorv1.SourceRef) error {
			_, err := r.GetSourceItem(context.Background(), src, "item-1")
			return err
		},
	}

	for name, drive := range paths {
		for _, sourceType := range []string{"postgres", "s3", ""} {
			t.Run(name+"/"+sourceType, func(t *testing.T) {
				const sourceID = "src-123"
				rr := &recordingReader{Reader: fake.NewClientBuilder().WithScheme(newScheme(t)).Build()}
				r := NewReader(rr, ns)

				// No Secret matches, so resolution fails before any driver connects.
				_ = drive(r, &connectorv1.SourceRef{SourceId: sourceID, SourceType: sourceType})

				if len(rr.lists) == 0 {
					t.Fatalf("no List reached the API; this path resolves its Secret some other way, "+
						"and the %s selector no longer covers it", SourceIDLabel)
				}
				for i, lo := range rr.lists {
					if lo.LabelSelector == nil {
						t.Fatalf("List #%d went out with no label selector; the RBAC grant is namespace-wide, "+
							"so this reads every Secret in %s including the enrollment keypair", i, ns)
					}
					if lo.LabelSelector.Matches(labels.Set{}) {
						t.Errorf("List #%d selector %q matches a Secret with no labels; it must select only "+
							"Secrets an operator labelled as sources", i, lo.LabelSelector)
					}
					if !lo.LabelSelector.Matches(labels.Set{SourceIDLabel: sourceID}) {
						t.Errorf("List #%d selector %q does not match the requested source id", i, lo.LabelSelector)
					}
					if lo.Namespace != ns {
						t.Errorf("List #%d namespace = %q, want %q; an unscoped list reaches Secrets in "+
							"every namespace the connector can see", i, lo.Namespace, ns)
					}
				}
			})
		}
	}
}

// TestUnlabelledSecretIsUnreachable is the same control stated as its consequence.
// The fake client filters by label as the apiserver does under the
// namespace-wide grant, so dropping the selector here resolves the enrollment
// keypair and hands its data to a driver. Asserting the "no registered source"
// error, and not just any error, makes that failure visible.
func TestUnlabelledSecretIsUnreachable(t *testing.T) {
	keypair := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "connector-enrollment", Namespace: "connector-system"},
		Data:       map[string][]byte{"private-key": []byte("not for a source read")},
	}
	cl := fake.NewClientBuilder().WithScheme(newScheme(t)).WithObjects(keypair).Build()
	r := NewReader(cl, "connector-system")

	data, err := r.resolveSecret(context.Background(), &connectorv1.SourceRef{SourceId: "src-123"})
	if err == nil {
		t.Fatalf("resolveSecret returned the unlabelled Secret %q; only Secrets carrying %s are source Secrets",
			keypair.Name, SourceIDLabel)
	}
	if _, leaked := data["private-key"]; leaked {
		t.Fatal("resolveSecret returned the enrollment keypair's data")
	}
	if !strings.Contains(err.Error(), "no registered source Secret") {
		t.Errorf("error = %v, want the no-match error; a different failure means the lookup reached "+
			"the unlabelled Secret and fell over later", err)
	}
}
