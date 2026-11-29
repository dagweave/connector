// The tests that matter here are the refusals. This code grants permissions in a
// user's cluster, so "asking for something the operator did not offer" and
// "the API server said no" both have to fail loudly and leave nothing behind.
package runidentity

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/argo"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	if err := argo.AddToScheme(s); err != nil {
		t.Fatalf("argo scheme: %v", err)
	}
	return s
}

func newManager(t *testing.T, funcs interceptor.Funcs, objs ...client.Object) (*Manager, client.Client) {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).WithInterceptorFuncs(funcs).Build()
	return &Manager{Client: c, Reader: c}, c
}

// readConfigMap is the shape a real menu entry has: one parameter, named objects, a name-scopable verb.
var readConfigMap = connectorv1alpha1.PermissionTemplate{
	ID:    "read-named-configmaps",
	Label: "Read one ConfigMap",
	Params: []connectorv1alpha1.PermissionTemplateParam{
		{Name: "configMapName", Label: "ConfigMap name", Required: true},
	},
	Rules: []rbacv1.PolicyRule{{
		APIGroups: []string{""}, Resources: []string{"configmaps"},
		ResourceNames: []string{"${configMapName}"}, Verbs: []string{"get"},
	}},
}

// The central test. dagweave asking for a template this cluster never offered must
// be impossible, and the refusal has to name the id and say where the menu comes
// from.
func TestRenderRefusesTemplateOffTheMenu(t *testing.T) {
	menu, err := NewMenu([]connectorv1alpha1.PermissionTemplate{readConfigMap})
	if err != nil {
		t.Fatalf("NewMenu: %v", err)
	}
	_, err = menu.Render("cluster-admin-please", map[string]string{"configMapName": "x"})
	if err == nil {
		t.Fatal("Render accepted a template id the operator never wrote")
	}
	for _, want := range []string{"cluster-admin-please", "read-named-configmaps", "Helm values"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal does not mention %q: %v", want, err)
		}
	}
}

// An empty menu is a stock install, and every id is off it.
func TestEmptyMenuOffersNothing(t *testing.T) {
	menu, err := NewMenu(nil)
	if err != nil {
		t.Fatalf("NewMenu(nil): %v", err)
	}
	if _, err := menu.Render("anything", nil); err == nil {
		t.Fatal("an empty menu rendered a template; a stock install must offer none")
	}
}

// Parameters substitute only where the template declared them.
func TestRenderSubstitutesDeclaredParameters(t *testing.T) {
	menu, _ := NewMenu([]connectorv1alpha1.PermissionTemplate{readConfigMap})
	rules, err := menu.Render("read-named-configmaps", map[string]string{
		"configMapName": "db-conn", "resources": "secrets",
	})
	if err != nil {
		t.Fatalf("Render: %v", err)
	}
	if len(rules) != 1 || len(rules[0].ResourceNames) != 1 || rules[0].ResourceNames[0] != "db-conn" {
		t.Fatalf("rendered rules = %+v, want resourceNames [db-conn]", rules)
	}
	if rules[0].Resources[0] != "configmaps" {
		t.Fatalf("an undeclared parameter reached the rule: %+v", rules)
	}
}

// A required parameter left empty is refused, so no rule is rendered that names nothing.
func TestRenderRequiresDeclaredRequiredParams(t *testing.T) {
	menu, _ := NewMenu([]connectorv1alpha1.PermissionTemplate{readConfigMap})
	if _, err := menu.Render("read-named-configmaps", nil); err == nil {
		t.Fatal("Render accepted a missing required parameter")
	}
}

// resourceNames only restricts get, update, patch and delete. Pairing it with list
// or watch grants nothing at all, so the menu refuses to load and the operator is
// not given a permission they think they granted.
func TestMenuRefusesUnscopableResourceNames(t *testing.T) {
	for _, verb := range []string{"list", "watch", "create", "*"} {
		_, err := NewMenu([]connectorv1alpha1.PermissionTemplate{{
			ID: "bad", Rules: []rbacv1.PolicyRule{{
				APIGroups: []string{""}, Resources: []string{"configmaps"},
				ResourceNames: []string{"one"}, Verbs: []string{verb},
			}},
		}})
		if err == nil {
			t.Errorf("NewMenu accepted resourceNames with verb %q, which restricts nothing", verb)
			continue
		}
		if !strings.Contains(err.Error(), "grant nothing") {
			t.Errorf("verb %q: refusal does not explain itself: %v", verb, err)
		}
	}
}

// A placeholder nothing declares is an operator typo that would leave a literal
// ${name} in a Role, so it is refused at load.
func TestMenuRefusesUndeclaredPlaceholder(t *testing.T) {
	_, err := NewMenu([]connectorv1alpha1.PermissionTemplate{{
		ID: "typo", Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""}, Resources: []string{"${resourceKind}"}, Verbs: []string{"get"},
		}},
	}})
	if err == nil || !strings.Contains(err.Error(), "resourceKind") {
		t.Fatalf("NewMenu = %v, want a refusal naming the undeclared placeholder", err)
	}
}

func TestMenuRefusesDuplicateIDs(t *testing.T) {
	_, err := NewMenu([]connectorv1alpha1.PermissionTemplate{readConfigMap, readConfigMap})
	if err == nil {
		t.Fatal("NewMenu accepted the same id twice")
	}
}

// The happy path: three objects, labelled and annotated so an operator can find them without dagweave.
func TestEnsureWritesTheThreeObjects(t *testing.T) {
	m, c := newManager(t, interceptor.Funcs{})
	ctx := context.Background()
	expiry := time.Now().Add(time.Hour)

	err := m.Ensure(ctx, Request{
		Namespace: "prod", Name: "run-abc",
		Rules:     []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get"}}},
		Labels:    map[string]string{LabelOwner: "dagweave", LabelRunID: "run-abc"},
		ExpiresAt: expiry,
	})
	if err != nil {
		t.Fatalf("Ensure: %v", err)
	}

	var sa corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "run-abc"}, &sa); err != nil {
		t.Fatalf("ServiceAccount: %v", err)
	}
	if sa.Labels[LabelOwner] != "dagweave" || sa.Annotations[AnnotationExpiresAt] == "" {
		t.Fatalf("ServiceAccount is not findable with kubectl alone: %+v", sa.ObjectMeta)
	}
	var role rbacv1.Role
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "run-abc"}, &role); err != nil {
		t.Fatalf("Role: %v", err)
	}
	var rb rbacv1.RoleBinding
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "run-abc"}, &rb); err != nil {
		t.Fatalf("RoleBinding: %v", err)
	}
	if rb.RoleRef.Name != "run-abc" || rb.Subjects[0].Name != "run-abc" || rb.Subjects[0].Namespace != "prod" {
		t.Fatalf("RoleBinding does not join the two: %+v", rb)
	}

	// A redelivered command reconciles and does not fail on AlreadyExists.
	if err := m.Ensure(ctx, Request{Namespace: "prod", Name: "run-abc", ExpiresAt: expiry}); err != nil {
		t.Fatalf("Ensure is not idempotent: %v", err)
	}
}

// The second central test. When the API server refuses the Role because the
// connector does not hold what it was asked to grant, the error has to explain
// that and nothing may be left behind. A half-applied identity is worse than none.
func TestEscalationRefusalLeavesNothing(t *testing.T) {
	forbidden := apierrors.NewForbidden(
		schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "roles"}, "run-abc",
		errString(`user "system:serviceaccount:default:connector" (groups=...) is attempting to grant RBAC permissions not currently held`))

	m, c := newManager(t, interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*rbacv1.Role); ok {
				return forbidden
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	ctx := context.Background()

	err := m.Ensure(ctx, Request{
		Namespace: "prod", Name: "run-abc",
		Rules:  []rbacv1.PolicyRule{{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get"}}},
		Labels: map[string]string{LabelOwner: "dagweave"},
	})
	if err == nil {
		t.Fatal("Ensure succeeded while the cluster refused the Role")
	}
	for _, want := range []string{"not currently held", "Helm values", "Nothing was created"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal does not mention %q: %v", want, err)
		}
	}

	// The ServiceAccount is the thing that mints tokens. It must not exist.
	var sa corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "run-abc"}, &sa); !apierrors.IsNotFound(err) {
		t.Fatalf("a ServiceAccount survived a refused Role: %v", err)
	}
	var rb rbacv1.RoleBinding
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "run-abc"}, &rb); !apierrors.IsNotFound(err) {
		t.Fatalf("a RoleBinding survived a refused Role: %v", err)
	}
}

// A RoleBinding refused for lack of bind rights is the same story one object later,
// and it must still leave no ServiceAccount for anything to run as.
func TestBindRefusalLeavesNoServiceAccount(t *testing.T) {
	m, c := newManager(t, interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*rbacv1.RoleBinding); ok {
				return apierrors.NewForbidden(
					schema.GroupResource{Group: "rbac.authorization.k8s.io", Resource: "rolebindings"}, "run-abc",
					errString("attempting to grant RBAC permissions not currently held"))
			}
			return cl.Create(ctx, obj, opts...)
		},
	})
	ctx := context.Background()

	if err := m.Ensure(ctx, Request{Namespace: "prod", Name: "run-abc"}); err == nil {
		t.Fatal("Ensure succeeded while the cluster refused the RoleBinding")
	}
	var sa corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "run-abc"}, &sa); !apierrors.IsNotFound(err) {
		t.Fatalf("a ServiceAccount survived a refused RoleBinding: %v", err)
	}
	var role rbacv1.Role
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "run-abc"}, &role); !apierrors.IsNotFound(err) {
		t.Fatalf("the Role written before the refusal was not cleaned up: %v", err)
	}
}

// An owner in another namespace is refused and not written: Kubernetes would
// collect the identity at once and revoke it mid-run.
func TestAdoptRefusesCrossNamespaceOwner(t *testing.T) {
	m, _ := newManager(t, interceptor.Funcs{})
	err := m.Adopt(context.Background(), "prod", "run-abc",
		metav1.OwnerReference{Name: "wf", UID: types.UID("u1")}, "staging")
	if err == nil || !strings.Contains(err.Error(), "do not cross namespaces") {
		t.Fatalf("Adopt across namespaces = %v, want a refusal", err)
	}
}

// The repair half of the sweep: an identity orphaned between create and submit
// finds its Workflow by the run-id label and becomes its child.
func TestSweepRepairsBeforeItReaps(t *testing.T) {
	ctx := context.Background()
	m, c := newManager(t, interceptor.Funcs{})
	m.Now = func() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }

	// Two orphans, both long past their expiry. Only one has a Workflow.
	for _, name := range []string{"has-workflow", "no-workflow"} {
		if err := m.Ensure(ctx, Request{
			Namespace: "prod", Name: name,
			Labels:    map[string]string{LabelOwner: "dagweave", LabelRunID: name},
			ExpiresAt: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
		}); err != nil {
			t.Fatalf("Ensure %s: %v", name, err)
		}
	}
	wf := &unstructuredWorkflow{}
	wf.set("prod", "wf-1", map[string]string{LabelRunID: "has-workflow"}, "wf-uid-1")
	if err := c.Create(ctx, wf.obj); err != nil {
		t.Fatalf("create workflow: %v", err)
	}

	sweep := &Sweep{Manager: m, IdentityNamespaces: []string{"prod"}}
	if err := sweep.Once(ctx); err != nil {
		t.Fatalf("Once: %v", err)
	}

	var kept corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "has-workflow"}, &kept); err != nil {
		t.Fatalf("the sweep reaped a live run's identity: %v", err)
	}
	if len(kept.OwnerReferences) != 1 || kept.OwnerReferences[0].UID != types.UID("wf-uid-1") {
		t.Fatalf("the sweep did not repair the ownerRef: %+v", kept.OwnerReferences)
	}
	var role rbacv1.Role
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "has-workflow"}, &role); err != nil ||
		len(role.OwnerReferences) != 1 {
		t.Fatalf("the Role was not adopted alongside its ServiceAccount: %+v %v", role.OwnerReferences, err)
	}

	var reaped corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "no-workflow"}, &reaped); !apierrors.IsNotFound(err) {
		t.Fatalf("an expired orphan with no workflow survived the sweep: %v", err)
	}
}

// An identity past its expiry with no workflow is only reaped once the deadline
// has passed; before that the sweep leaves it alone.
func TestSweepLeavesUnexpiredOrphans(t *testing.T) {
	ctx := context.Background()
	m, c := newManager(t, interceptor.Funcs{})
	m.Now = func() time.Time { return time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC) }

	for _, req := range []Request{
		{Namespace: "prod", Name: "later", Labels: map[string]string{LabelOwner: "dagweave"}, ExpiresAt: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)},
		{Namespace: "prod", Name: "never", Labels: map[string]string{LabelOwner: "dagweave"}},
	} {
		if err := m.Ensure(ctx, req); err != nil {
			t.Fatalf("Ensure %s: %v", req.Name, err)
		}
	}
	if err := (&Sweep{Manager: m, IdentityNamespaces: []string{"prod"}}).Once(ctx); err != nil {
		t.Fatalf("Once: %v", err)
	}
	for _, name := range []string{"later", "never"} {
		var sa corev1.ServiceAccount
		if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: name}, &sa); err != nil {
			t.Fatalf("the sweep reaped %q early: %v", name, err)
		}
	}
}

// The sweep only ever looks at objects dagweave labelled, so the operator's own
// ServiceAccounts are never candidates for deletion.
func TestSweepIgnoresUnlabelledServiceAccounts(t *testing.T) {
	ctx := context.Background()
	theirs := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: "their-app", Namespace: "prod"}}
	m, c := newManager(t, interceptor.Funcs{}, theirs)
	m.Now = func() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }

	if err := (&Sweep{Manager: m, IdentityNamespaces: []string{"prod"}}).Once(ctx); err != nil {
		t.Fatalf("Once: %v", err)
	}
	var got corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "their-app"}, &got); err != nil {
		t.Fatalf("the sweep touched a ServiceAccount dagweave never created: %v", err)
	}
}

func TestReleaseRemovesAllThree(t *testing.T) {
	ctx := context.Background()
	m, c := newManager(t, interceptor.Funcs{})
	if err := m.Ensure(ctx, Request{Namespace: "prod", Name: "run-abc"}); err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	if err := m.Release(ctx, "prod", "run-abc"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	for _, obj := range []client.Object{&corev1.ServiceAccount{}, &rbacv1.Role{}, &rbacv1.RoleBinding{}} {
		if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "run-abc"}, obj); !apierrors.IsNotFound(err) {
			t.Fatalf("%T survived Release: %v", obj, err)
		}
	}
	// Releasing twice is not an error, so a retried command is harmless.
	if err := m.Release(ctx, "prod", "run-abc"); err != nil {
		t.Fatalf("Release is not idempotent: %v", err)
	}
}

// Describe is what dagweave audits, so it has to name the rules and not the template.
func TestDescribeNamesTheRules(t *testing.T) {
	lines := Describe([]rbacv1.PolicyRule{{
		APIGroups: []string{""}, Resources: []string{"configmaps"},
		ResourceNames: []string{"db-conn"}, Verbs: []string{"get"},
	}})
	if len(lines) != 1 || !strings.Contains(lines[0], "configmaps") || !strings.Contains(lines[0], "db-conn") {
		t.Fatalf("Describe = %v, want the resource and the name it was scoped to", lines)
	}
}

// errString is a bare error whose text the Forbidden wrapper carries through.
type errString string

func (e errString) Error() string { return string(e) }

// unstructuredWorkflow is a minimal Argo Workflow for the sweep's repair path.
type unstructuredWorkflow struct{ obj *unstructured.Unstructured }

func (w *unstructuredWorkflow) set(namespace, name string, labels map[string]string, uid string) {
	w.obj = &unstructured.Unstructured{}
	w.obj.SetGroupVersionKind(argo.GroupVersion.WithKind("Workflow"))
	w.obj.SetNamespace(namespace)
	w.obj.SetName(name)
	w.obj.SetLabels(labels)
	w.obj.SetUID(types.UID(uid))
}

// stubReaper records that the namespace half of the sweep ran, and can fail.
type stubReaper struct {
	ran bool
	err error
}

func (s *stubReaper) SweepOnce(context.Context) error {
	s.ran = true
	return s.err
}

// One ticker, two passes. Namespaces need sweeping for a harsher reason than
// identities do, and running them on separate timers would be two things to reason
// about for no gain.
func TestSweepAlsoReapsNamespaces(t *testing.T) {
	ctx := context.Background()
	m, _ := newManager(t, interceptor.Funcs{})
	reaper := &stubReaper{}
	if err := (&Sweep{Manager: m, Namespaces: reaper}).Once(ctx); err != nil {
		t.Fatalf("Once: %v", err)
	}
	if !reaper.ran {
		t.Fatal("the namespace pass did not run")
	}
}

// A namespace that will not reap must not stop an identity being repaired: the
// identity half is the one keeping a live run's credentials alive.
func TestSweepRepairsIdentitiesEvenWhenNamespacesFail(t *testing.T) {
	ctx := context.Background()
	m, c := newManager(t, interceptor.Funcs{})
	m.Now = func() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }
	if err := m.Ensure(ctx, Request{
		Namespace: "prod", Name: "orphan",
		Labels:    map[string]string{LabelOwner: "dagweave"},
		ExpiresAt: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	reaper := &stubReaper{err: errors.New("the apiserver said no")}
	if err := (&Sweep{Manager: m, Namespaces: reaper, IdentityNamespaces: []string{"prod"}}).Once(ctx); err != nil {
		t.Fatalf("Once returned the namespace pass's error: %v", err)
	}
	var sa corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "orphan"}, &sa); err == nil {
		t.Fatal("the identity pass was skipped because the namespace pass failed")
	}
}

// Nil is a connector where the feature was never configured, and the identity
// sweep has to behave exactly as it did before namespaces existed.
func TestSweepWithoutANamespaceReaper(t *testing.T) {
	ctx := context.Background()
	m, _ := newManager(t, interceptor.Funcs{})
	if err := (&Sweep{Manager: m}).Once(ctx); err != nil {
		t.Fatalf("Once: %v", err)
	}
}

// recordListedNamespaces captures the namespace of every ServiceAccount list the
// sweep issues. An empty string is a cluster-scoped list.
func recordListedNamespaces(into *[]string) interceptor.Funcs {
	return interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.ServiceAccountList); ok {
				var o client.ListOptions
				for _, opt := range opts {
					opt.ApplyToList(&o)
				}
				*into = append(*into, o.Namespace)
			}
			return c.List(ctx, list, opts...)
		},
	}
}

// expiredOrphan is an identity the sweep would reap if it could see it.
func expiredOrphan(t *testing.T, ctx context.Context, m *Manager, namespace, name string) {
	t.Helper()
	if err := m.Ensure(ctx, Request{
		Namespace: namespace, Name: name,
		Labels:    map[string]string{LabelOwner: "dagweave"},
		ExpiresAt: time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC),
	}); err != nil {
		t.Fatalf("Ensure %s/%s: %v", namespace, name, err)
	}
}

// A ServiceAccount list with no namespace is cluster-scoped, and no chart
// configuration binds this connector cluster-wide: the only serviceaccounts
// grant is a ClusterRole reached through a per-namespace RoleBinding. An
// unbounded list would be Forbidden on every install, on every tick.
func TestSweepNeverListsServiceAccountsClusterWide(t *testing.T) {
	ctx := context.Background()
	var listed []string
	m, c := newManager(t, recordListedNamespaces(&listed))
	m.Now = func() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }
	expiredOrphan(t, ctx, m, "prod", "orphan")

	if err := (&Sweep{Manager: m}).Once(ctx); err != nil {
		t.Fatalf("Once: %v", err)
	}

	for _, namespace := range listed {
		if namespace == "" {
			t.Fatalf("the sweep issued a cluster-scoped ServiceAccount list; the API server answers that with "+
				"cannot list resource serviceaccounts in API group at the cluster scope, on every configuration "+
				"this chart has. Listed: %v", listed)
		}
	}
	var survived corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "prod", Name: "orphan"}, &survived); err != nil {
		t.Fatalf("an unconfigured sweep reaped something: %v", err)
	}
}

// Configured, it lists once per namespace and nowhere else. A namespace outside
// the list has no RoleBinding, so reaching into it would be Forbidden too.
func TestSweepListsOnlyTheNamespacesItWasGiven(t *testing.T) {
	ctx := context.Background()
	var listed []string
	m, c := newManager(t, recordListedNamespaces(&listed))
	m.Now = func() time.Time { return time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC) }
	for _, namespace := range []string{"argo", "ci", "unlisted"} {
		expiredOrphan(t, ctx, m, namespace, "orphan")
	}

	if err := (&Sweep{Manager: m, IdentityNamespaces: []string{"argo", "ci"}}).Once(ctx); err != nil {
		t.Fatalf("Once: %v", err)
	}

	if !slices.Equal(listed, []string{"argo", "ci"}) {
		t.Fatalf("listed %v, want [argo ci]; the sweep has to stay inside the namespaces the chart bound it into", listed)
	}
	for _, namespace := range []string{"argo", "ci"} {
		var gone corev1.ServiceAccount
		err := c.Get(ctx, client.ObjectKey{Namespace: namespace, Name: "orphan"}, &gone)
		if !apierrors.IsNotFound(err) {
			t.Errorf("the expired orphan in %s survived a sweep that covers it: %v", namespace, err)
		}
	}
	var untouched corev1.ServiceAccount
	if err := c.Get(ctx, client.ObjectKey{Namespace: "unlisted", Name: "orphan"}, &untouched); err != nil {
		t.Errorf("the sweep reached into a namespace nobody listed: %v", err)
	}
}

// The namespace pass runs whatever the identity pass was given. Ephemeral namespaces
// are bound cluster-wide and gated on their own prefixes, so they are not this fix's business.
func TestNamespaceReaperStillRunsWithNoIdentityNamespaces(t *testing.T) {
	ctx := context.Background()
	m, _ := newManager(t, interceptor.Funcs{})
	reaper := &stubReaper{}
	if err := (&Sweep{Manager: m, Namespaces: reaper}).Once(ctx); err != nil {
		t.Fatalf("Once: %v", err)
	}
	if !reaper.ran {
		t.Fatal("bounding the identity pass turned the namespace pass off with it")
	}
}
