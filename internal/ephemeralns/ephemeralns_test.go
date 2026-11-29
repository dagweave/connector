// The tests that matter here are the refusals and the sweep. This code holds
// cluster-wide delete on namespaces, so "dagweave named something it did not
// create" and "the deadline passed but a run is still going" both have to come out
// the safe way round, every time.
package ephemeralns

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/argo"
)

const prefix = "dw-"

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	if err := argo.AddToScheme(s); err != nil {
		t.Fatalf("argo scheme: %v", err)
	}
	if err := connectorv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	return s
}

func newManager(t *testing.T, now time.Time, objs ...client.Object) (*Manager, client.Client) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).Build()
	return &Manager{Client: c, Reader: c, Now: func() time.Time { return now }}, c
}

// ours builds a namespace the connector created, optionally already expired.
func ours(name string, expiresAt time.Time) *corev1.Namespace {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:   name,
		Labels: map[string]string{LabelOwner: OwnerValue},
	}}
	if !expiresAt.IsZero() {
		ns.Annotations = map[string]string{AnnotationExpiresAt: expiresAt.UTC().Format(time.RFC3339)}
	}
	return ns
}

// workflow builds an Argo Workflow in a namespace, at a phase.
func workflow(namespace, name, phase string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(argo.GroupVersion.WithKind("Workflow"))
	u.SetNamespace(namespace)
	u.SetName(name)
	if phase != "" {
		_ = unstructured.SetNestedField(u.Object, phase, "status", "phase")
	}
	return u
}

// Cluster-wide delete on namespaces is the sharpest verb this connector
// holds, and the label is the only thing between it and kube-system.
func TestDeleteRefusesANamespaceDagweaveDidNotCreate(t *testing.T) {
	somebodyElses := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "dw-looks-like-ours"}}
	m, c := newManager(t, time.Now(), somebodyElses)

	_, err := m.Delete(context.Background(), "dw-looks-like-ours")
	if err == nil {
		t.Fatal("Delete removed a namespace carrying no dagweave.io/owner label")
	}
	if !strings.Contains(err.Error(), LabelOwner) {
		t.Errorf("refusal does not name the label that would have allowed it: %v", err)
	}
	var still corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-looks-like-ours"}, &still); err != nil {
		t.Fatalf("the namespace was deleted anyway: %v", err)
	}
}

// A name outside the prefix is dagweave reaching past what the operator authorised.
func TestCheckNameHonoursThePrefix(t *testing.T) {
	if err := CheckName("kube-system", prefix); err == nil {
		t.Fatal("CheckName accepted a name outside the prefix")
	}
	if err := CheckName("dw-team-data", prefix); err != nil {
		t.Fatalf("CheckName refused a name under the prefix: %v", err)
	}
}

// An empty prefix is the default, and it authorises nothing at all.
func TestEmptyPrefixAuthorisesNothing(t *testing.T) {
	err := CheckName("dw-team-data", "")
	if err == nil {
		t.Fatal("an empty prefix accepted a name; the feature must be inert until one is set")
	}
	if !strings.Contains(err.Error(), "ephemeralNamespacePrefix") {
		t.Errorf("refusal does not say which field to set: %v", err)
	}
}

// Adopting somebody else's namespace would mean being able to delete it later.
func TestEnsureRefusesToAdoptAnExistingNamespace(t *testing.T) {
	m, _ := newManager(t, time.Now(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "dw-taken"}})
	err := m.Ensure(context.Background(), Request{Name: "dw-taken"})
	if err == nil {
		t.Fatal("Ensure adopted a namespace it did not create")
	}
	if !strings.Contains(err.Error(), "adopt") {
		t.Errorf("refusal does not explain itself: %v", err)
	}
}

// A redelivered command must reconcile and not fail on AlreadyExists.
func TestEnsureIsIdempotent(t *testing.T) {
	deadline := time.Now().Add(time.Hour)
	m, c := newManager(t, time.Now())
	req := Request{Name: "dw-team-data", Labels: Labels(nil, "grp1", ""), ExpiresAt: deadline}
	for i := range 2 {
		if err := m.Ensure(context.Background(), req); err != nil {
			t.Fatalf("Ensure pass %d: %v", i, err)
		}
	}
	var ns corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-team-data"}, &ns); err != nil {
		t.Fatalf("get created namespace: %v", err)
	}
	if ns.Labels[LabelOwner] == "" || ns.Labels[LabelGroupID] != "grp1" {
		t.Errorf("labels an operator selects on are missing: %v", ns.Labels)
	}
	if ns.Annotations[AnnotationExpiresAt] == "" {
		t.Error("no expiry annotation, so nothing could ever reap this namespace with dagweave gone")
	}
}

// dagweave's labels are a convenience; the connector's are the recovery path, so they win.
func TestConnectorLabelsOverrideDagweaves(t *testing.T) {
	got := Labels(map[string]string{LabelOwner: "someone-else", "team": "data"}, "grp1", "run7")
	if got[LabelOwner] != "dagweave" {
		t.Errorf("a command shifted the owner label to %q", got[LabelOwner])
	}
	if got["team"] != "data" {
		t.Error("a label dagweave sent was dropped")
	}
	if got[LabelGroupID] != "grp1" || got[LabelRunID] != "run7" {
		t.Errorf("group/run labels not stamped: %v", got)
	}
}

// The orphan sweep is the whole reason this feature is safe to enable: an
// ownerReference cannot parent a namespace, so a connector that crashed or a
// dagweave that never came back leaves these standing with nothing else to collect
// them.
func TestSweepReapsAnOrphanPastItsDeadline(t *testing.T) {
	now := time.Now()
	m, c := newManager(t, now, ours("dw-orphan", now.Add(-time.Minute)))

	if err := m.SweepOnce(context.Background(), []string{prefix}); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	var gone corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-orphan"}, &gone); err == nil {
		t.Fatal("the sweep left an expired orphan standing")
	}
}

// A TTL set optimistically must not pull the floor out from under a long run.
func TestSweepLeavesANamespaceStillRunningAWorkflow(t *testing.T) {
	now := time.Now()
	m, c := newManager(t, now,
		ours("dw-busy", now.Add(-time.Hour)),
		workflow("dw-busy", "wf", "Running"))

	if err := m.SweepOnce(context.Background(), []string{prefix}); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	var still corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-busy"}, &still); err != nil {
		t.Fatalf("the sweep deleted a namespace with a live workflow in it: %v", err)
	}
}

// A finished workflow is not a reason to keep the namespace.
func TestSweepReapsANamespaceWhoseWorkflowFinished(t *testing.T) {
	now := time.Now()
	m, c := newManager(t, now,
		ours("dw-done", now.Add(-time.Hour)),
		workflow("dw-done", "wf", "Succeeded"))

	if err := m.SweepOnce(context.Background(), []string{prefix}); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	var gone corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-done"}, &gone); err == nil {
		t.Fatal("the sweep kept a namespace whose only workflow had finished")
	}
}

// A namespace with no deadline is never reaped on age. A leak an operator can find
// with one kubectl is better than a namespace deleted out from under a run.
func TestSweepNeverReapsWithoutADeadline(t *testing.T) {
	now := time.Now()
	m, c := newManager(t, now, ours("dw-no-ttl", time.Time{}))

	if err := m.SweepOnce(context.Background(), []string{prefix}); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	var still corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-no-ttl"}, &still); err != nil {
		t.Fatalf("a namespace with no expiry annotation was reaped: %v", err)
	}
}

// The prefix bounds the sweep too, not only the create. A namespace someone else
// labelled dagweave.io/owner outside the prefix is not the connector's to delete.
func TestSweepStaysUnderThePrefix(t *testing.T) {
	now := time.Now()
	m, c := newManager(t, now, ours("elsewhere-orphan", now.Add(-time.Hour)))

	if err := m.SweepOnce(context.Background(), []string{prefix}); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	var still corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "elsewhere-orphan"}, &still); err != nil {
		t.Fatalf("the sweep reached outside the prefix it was given: %v", err)
	}
}

// No prefix configured anywhere means the feature is off, and the sweep must not
// list, delete or otherwise touch a thing.
func TestSweepDoesNothingWithNoPrefixes(t *testing.T) {
	now := time.Now()
	m, c := newManager(t, now, ours("dw-orphan", now.Add(-time.Hour)))

	if err := m.SweepOnce(context.Background(), nil); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	var still corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-orphan"}, &still); err != nil {
		t.Fatalf("the sweep reaped with no prefix authorised: %v", err)
	}
}

// A namespace held in Terminating by a finalizer is the failure mode worth being
// explicit about. Delete is idempotent, so re-issuing one changes nothing; what
// matters is that the caller hears "not finished" and keeps its ledger row open
// instead of recording a deletion that did not happen.
func TestDeleteReportsATerminatingNamespaceAsUnfinished(t *testing.T) {
	stuck := ours("dw-stuck", time.Time{})
	deleting := metav1.NewTime(time.Now().Add(-time.Hour))
	stuck.DeletionTimestamp = &deleting
	stuck.Finalizers = []string{"example.com/protect-my-pvc"}
	m, _ := newManager(t, time.Now(), stuck)

	terminating, err := m.Delete(context.Background(), "dw-stuck")
	if err != nil {
		t.Fatalf("Delete errored on an already-terminating namespace: %v", err)
	}
	if !terminating {
		t.Fatal("a namespace stuck Terminating was reported as finished; dagweave would close its ledger row on a deletion that never happened")
	}
}

// And the sweep must not spin on it: a stuck namespace is left alone, its
// finalizers untouched, because forcing one through abandons whatever it protects.
func TestSweepLeavesAStuckNamespaceAlone(t *testing.T) {
	now := time.Now()
	stuck := ours("dw-stuck", now.Add(-time.Hour))
	deleting := metav1.NewTime(now.Add(-2 * time.Hour))
	stuck.DeletionTimestamp = &deleting
	stuck.Finalizers = []string{"example.com/protect-my-pvc"}
	m, c := newManager(t, now, stuck)

	if err := m.SweepOnce(context.Background(), []string{prefix}); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	var still corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-stuck"}, &still); err != nil {
		t.Fatalf("the sweep removed a terminating namespace's object: %v", err)
	}
	if len(still.Finalizers) != 1 {
		t.Errorf("the sweep touched the finalizers holding it: %v", still.Finalizers)
	}
}

// Prefixes needs both gates open on the same connection: the toggle and the prefix.
func TestPrefixesNeedsBothGates(t *testing.T) {
	conns := []connectorv1alpha1.ArgoConnection{
		{Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "on", EphemeralNamespacePrefix: "dw-",
			Features: connectorv1alpha1.FeatureToggles{EphemeralNamespaces: true},
		}},
		{Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "prefix-but-off", EphemeralNamespacePrefix: "off-",
		}},
		{Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "on-but-no-prefix",
			Features:       connectorv1alpha1.FeatureToggles{EphemeralNamespaces: true},
		}},
	}
	got := Prefixes(conns)
	if len(got) != 1 || got[0] != "dw-" {
		t.Fatalf("Prefixes = %v, want just the connection with both gates open", got)
	}
}
