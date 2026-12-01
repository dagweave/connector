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

package executor

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/yaml"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/features"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := argo.AddToScheme(s); err != nil {
		t.Fatalf("register argo scheme: %v", err)
	}
	if err := connectorv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("register connector scheme: %v", err)
	}
	return s
}

// togglesFrom projects a features.Set back onto the CRD toggles the resolver
// reads, so existing feature-set-driven tests keep their intent.
func togglesFrom(s features.Set) connectorv1alpha1.FeatureToggles {
	return connectorv1alpha1.FeatureToggles{
		Submit:    s[features.Submit],
		Status:    s[features.Status],
		Logs:      s[features.Logs],
		Artifacts: s[features.Artifacts],
	}
}

// argoConn builds an ArgoConnection CR for the resolver to route to.
func argoConn(name, instanceID string, namespaces []string, toggles connectorv1alpha1.FeatureToggles) *connectorv1alpha1.ArgoConnection {
	return &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "connector-system"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: instanceID,
			Namespaces:     namespaces,
			Features:       toggles,
		},
	}
}

// newExecutorWithConns builds an executor whose resolver is backed by conns.
func newExecutorWithConns(t *testing.T, conns ...*connectorv1alpha1.ArgoConnection) (*Executor, client.Client) {
	t.Helper()
	b := fake.NewClientBuilder().WithScheme(testScheme(t))
	for _, conn := range conns {
		b = b.WithObjects(conn)
	}
	c := b.Build()
	return New(c, NewClientResolver(c)), c
}

// newExecutor builds an executor backed by a single catch-all ArgoConnection
// (instance "argo-a", serves every namespace) carrying feats, so the existing
// per-command tests exercise dispatch without caring about routing.
func newExecutor(t *testing.T, feats features.Set) (*Executor, client.Client) {
	t.Helper()
	return newExecutorWithConns(t, argoConn("argo-a", "argo-a", nil, togglesFrom(feats)))
}

func allOn() features.Set {
	return features.Set{features.Submit: true, features.Status: true, features.Logs: true, features.Artifacts: true}
}

const workflowYAML = `apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  name: hello
  namespace: manifest-ns
spec:
  entrypoint: main
  templates:
  - name: main
    container:
      image: busybox
`

const workflowTemplateYAML = `apiVersion: argoproj.io/v1alpha1
kind: WorkflowTemplate
metadata:
  name: tmpl
spec:
  entrypoint: main
  templates:
  - name: main
    container:
      image: busybox
`

const cronWorkflowYAML = `apiVersion: argoproj.io/v1alpha1
kind: CronWorkflow
metadata:
  name: cron
spec:
  schedule: "* * * * *"
  workflowSpec:
    entrypoint: main
    templates:
    - name: main
      container:
        image: busybox
`

// A cluster-scoped template. Note the metadata.namespace: a real
// apiserver rejects it on this kind, so the executor has to strip it rather than
// overwrite it with the target the way it does for the namespaced kinds.
const clusterWorkflowTemplateYAML = `apiVersion: argoproj.io/v1alpha1
kind: ClusterWorkflowTemplate
metadata:
  name: ctmpl
  namespace: manifest-ns
spec:
  entrypoint: main
  templates:
  - name: main
    container:
      image: busybox
`

func getUnstructured(t *testing.T, c client.Client, kind, ns, name string) error {
	t.Helper()
	u := &unstructured.Unstructured{}
	gv, err := schema.ParseGroupVersion("argoproj.io/v1alpha1")
	if err != nil {
		t.Fatalf("parse gv: %v", err)
	}
	u.SetGroupVersionKind(gv.WithKind(kind))
	return c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, u)
}

func TestSubmitWorkflowCreatesInTargetNamespace(t *testing.T) {
	e, c := newExecutor(t, allOn())

	cmd := &connectorv1.Command{
		CommandId: "c1",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: "target-ns", ArgoInstanceId: "argo-a"},
				ManifestYaml: []byte(workflowYAML),
			},
		},
	}

	res, err := e.DispatchCommand(context.Background(), cmd)
	if err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	if res.Action != ActionCreated || res.Kind != "Workflow" || res.Name != "hello" {
		t.Fatalf("unexpected result: %+v", res)
	}
	if res.Namespace != "target-ns" {
		t.Fatalf("expected namespace override to target-ns, got %q", res.Namespace)
	}

	// Landed in target-ns, not the manifest's namespace.
	if err := getUnstructured(t, c, "Workflow", "target-ns", "hello"); err != nil {
		t.Fatalf("workflow not found in target-ns: %v", err)
	}
	if err := getUnstructured(t, c, "Workflow", "manifest-ns", "hello"); !apierrors.IsNotFound(err) {
		t.Fatalf("workflow should not exist in manifest-ns, got err=%v", err)
	}
}

// submitHello is the SubmitWorkflow command the redelivery tests deliver, twice
// with the same command id, the way the queue redelivers one whose Delivered was
// lost.
func submitHello() *connectorv1.Command {
	return &connectorv1.Command{
		CommandId: "cmd-redelivered",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: "target-ns", ArgoInstanceId: "argo-a"},
				ManifestYaml: []byte(workflowYAML),
			},
		},
	}
}

// A redelivered submit collides on the run's name, and that collision is how the
// second run is stopped. It has to come back a success naming the same
// Workflow: dagweave turns a dispatch error into a terminal ERROR on the run the
// first delivery already bound, which emails the user about a healthy run and
// releases its namespace mid-flight.
func TestARedeliveredSubmitReportsTheStartedWorkflow(t *testing.T) {
	e, c := newExecutor(t, allOn())
	ctx := context.Background()

	first, err := e.DispatchCommand(ctx, submitHello())
	if err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	if first.Action != ActionCreated {
		t.Fatalf("first delivery action = %q, want %q", first.Action, ActionCreated)
	}

	second, err := e.DispatchCommand(ctx, submitHello())
	if err != nil {
		t.Fatalf("the redelivered submit reported a failure dagweave would treat as a terminal run failure: %v", err)
	}
	if second.Action != ActionAlreadyStarted {
		t.Errorf("redelivery action = %q, want %q", second.Action, ActionAlreadyStarted)
	}
	if second.Kind != first.Kind || second.Name != first.Name || second.Namespace != first.Namespace {
		t.Errorf("redelivery named %s %s/%s, want the first delivery's %s %s/%s",
			second.Kind, second.Namespace, second.Name, first.Kind, first.Namespace, first.Name)
	}

	// The point of the collision: one run, not two.
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "WorkflowList"})
	if err := c.List(ctx, list); err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("the redelivered submit left %d Workflows, want 1", len(list.Items))
	}
}

// The uid on the reply has to be the live object's. dagweave correlates every
// later status report on it, and adoptRunIdentity hands the run's identity to the
// Workflow named by it, so a reply synthesised from the submitted manifest (which
// carries no uid) leaves both pointing at nothing.
func TestSubmitReadsTheCollidingWorkflowBack(t *testing.T) {
	e, c := newExecutor(t, allOn())
	ctx := context.Background()

	started := &unstructured.Unstructured{}
	started.SetGroupVersionKind(argo.GroupVersion.WithKind("Workflow"))
	started.SetNamespace("target-ns")
	started.SetName("hello")
	started.SetUID("uid-the-apiserver-minted")
	if err := c.Create(ctx, started); err != nil {
		t.Fatalf("seed the already-started workflow: %v", err)
	}

	res, err := e.DispatchCommand(ctx, submitHello())
	if err != nil {
		t.Fatalf("submit onto an already-started run: %v", err)
	}
	if res.UID != "uid-the-apiserver-minted" {
		t.Errorf("reply uid = %q, want the live Workflow's %q", res.UID, "uid-the-apiserver-minted")
	}
}

// Only a name collision means the run started. Every other refusal the cluster
// makes is still a refusal, and it has to stay one even when a Workflow of that
// name happens to be sitting there for the read-back to find: reporting a submit
// RBAC turned down as a run in flight leaves dagweave waiting on a run that will
// never report, with nothing in the cluster to report it.
func TestSubmitStillFailsWhenTheRefusalIsNotACollision(t *testing.T) {
	ctx := context.Background()
	refused := apierrors.NewForbidden(
		schema.GroupResource{Group: "argoproj.io", Resource: "workflows"}, "hello",
		errors.New("connector cannot create workflows in target-ns"))

	started := &unstructured.Unstructured{}
	started.SetGroupVersionKind(argo.GroupVersion.WithKind("Workflow"))
	started.SetNamespace("target-ns")
	started.SetName("hello")
	started.SetUID("uid-of-something-else")

	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(argoConn("argo-a", "argo-a", nil, togglesFrom(allOn())), started).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
				return refused
			},
		}).
		Build()
	e := New(c, NewClientResolver(c))

	res, err := e.DispatchCommand(ctx, submitHello())
	if err == nil {
		t.Fatalf("a forbidden create came back a success (%+v); only AlreadyExists means the run started", res)
	}
	if !apierrors.IsForbidden(err) {
		t.Errorf("error = %v, want the cluster's forbidden left intact", err)
	}
}

func TestApplyWorkflowTemplateIsIdempotent(t *testing.T) {
	e, c := newExecutor(t, allOn())

	mkCmd := func() *connectorv1.Command {
		return &connectorv1.Command{
			CommandId: "c2",
			Payload: &connectorv1.Command_ApplyWorkflowTemplate{
				ApplyWorkflowTemplate: &connectorv1.ApplyWorkflowTemplate{
					Target:       &connectorv1.ResourceTarget{Namespace: "argo"},
					ManifestYaml: []byte(workflowTemplateYAML),
				},
			},
		}
	}

	res, err := e.DispatchCommand(context.Background(), mkCmd())
	if err != nil {
		t.Fatalf("first apply: %v", err)
	}
	if res.Action != ActionCreated {
		t.Fatalf("first apply expected created, got %q", res.Action)
	}

	res2, err := e.DispatchCommand(context.Background(), mkCmd())
	if err != nil {
		t.Fatalf("second apply: %v", err)
	}
	if res2.Action != ActionUpdated {
		t.Fatalf("second apply expected updated, got %q", res2.Action)
	}

	// Exactly one object, in the target namespace.
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "WorkflowTemplateList"})
	if err := c.List(context.Background(), list); err != nil {
		t.Fatalf("list templates: %v", err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("expected 1 template after idempotent apply, got %d", len(list.Items))
	}
	if list.Items[0].GetNamespace() != "argo" {
		t.Fatalf("template landed in %q, want argo", list.Items[0].GetNamespace())
	}
}

// TestApplyClusterWorkflowTemplateStaysClusterScoped pins the two ways the
// cluster-scoped path can silently degrade into the namespaced one: applying the
// wrong kind, and stamping the target namespace onto an object that must not have
// one. Both would look like a success here without the explicit assertions.
func TestApplyClusterWorkflowTemplateStaysClusterScoped(t *testing.T) {
	e, c := newExecutor(t, allOn())
	ctx := context.Background()

	mkCmd := func() *connectorv1.Command {
		return &connectorv1.Command{
			CommandId: "cwt1",
			Payload: &connectorv1.Command_ApplyWorkflowTemplate{
				ApplyWorkflowTemplate: &connectorv1.ApplyWorkflowTemplate{
					Target:       &connectorv1.ResourceTarget{Namespace: "argo"},
					ManifestYaml: []byte(clusterWorkflowTemplateYAML),
				},
			},
		}
	}

	res, err := e.DispatchCommand(ctx, mkCmd())
	if err != nil {
		t.Fatalf("apply cluster template: %v", err)
	}
	if res.Kind != "ClusterWorkflowTemplate" {
		t.Fatalf("applied kind = %q, want ClusterWorkflowTemplate", res.Kind)
	}
	if res.Namespace != "" {
		t.Fatalf("cluster-scoped result carries namespace %q, want empty", res.Namespace)
	}
	if res.Action != ActionCreated {
		t.Fatalf("first apply = %q, want created", res.Action)
	}

	// Readable at cluster scope.
	if err := getUnstructured(t, c, "ClusterWorkflowTemplate", "", "ctmpl"); err != nil {
		t.Fatalf("cluster template not readable at cluster scope: %v", err)
	}

	// Not parked in the target namespace, and not in the manifest's either.
	for _, ns := range []string{"argo", "manifest-ns"} {
		if err := getUnstructured(t, c, "ClusterWorkflowTemplate", ns, "ctmpl"); !apierrors.IsNotFound(err) {
			t.Fatalf("cluster template leaked into namespace %q, got err=%v", ns, err)
		}
	}

	// A fall back to the namespaced client would have created one of these.
	wftList := &unstructured.UnstructuredList{}
	wftList.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "WorkflowTemplateList"})
	if err := c.List(ctx, wftList); err != nil {
		t.Fatalf("list workflow templates: %v", err)
	}
	if len(wftList.Items) != 0 {
		t.Fatalf("applied %d namespaced WorkflowTemplate(s), want 0", len(wftList.Items))
	}

	// Re-apply converges instead of creating a second object.
	res2, err := e.DispatchCommand(ctx, mkCmd())
	if err != nil {
		t.Fatalf("second apply: %v", err)
	}
	if res2.Action != ActionUpdated {
		t.Fatalf("second apply = %q, want updated", res2.Action)
	}
	cwtList := &unstructured.UnstructuredList{}
	cwtList.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "ClusterWorkflowTemplateList"})
	if err := c.List(ctx, cwtList); err != nil {
		t.Fatalf("list cluster templates: %v", err)
	}
	if len(cwtList.Items) != 1 {
		t.Fatalf("got %d cluster templates after re-apply, want 1", len(cwtList.Items))
	}
	if got := cwtList.Items[0].GetNamespace(); got != "" {
		t.Fatalf("stored cluster template has namespace %q, want empty", got)
	}
}

func TestApplyCronWorkflow(t *testing.T) {
	e, c := newExecutor(t, allOn())

	cmd := &connectorv1.Command{
		CommandId: "c3",
		Payload: &connectorv1.Command_ApplyCronWorkflow{
			ApplyCronWorkflow: &connectorv1.ApplyCronWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: "argo"},
				ManifestYaml: []byte(cronWorkflowYAML),
			},
		},
	}

	res, err := e.DispatchCommand(context.Background(), cmd)
	if err != nil {
		t.Fatalf("apply cron: %v", err)
	}
	if res.Action != ActionCreated || res.Kind != "CronWorkflow" || res.Name != "cron" {
		t.Fatalf("unexpected result: %+v", res)
	}
	if err := getUnstructured(t, c, "CronWorkflow", "argo", "cron"); err != nil {
		t.Fatalf("cronworkflow not found: %v", err)
	}
}

func TestDeleteResource(t *testing.T) {
	e, c := newExecutor(t, allOn())

	// Seed a template to delete.
	if _, err := e.Apply(context.Background(), []byte(workflowTemplateYAML), &connectorv1.ResourceTarget{Namespace: "argo"}); err != nil {
		t.Fatalf("seed apply: %v", err)
	}

	cmd := &connectorv1.Command{
		CommandId: "c4",
		Payload: &connectorv1.Command_DeleteResource{
			DeleteResource: &connectorv1.DeleteResource{
				Target:       &connectorv1.ResourceTarget{Namespace: "argo"},
				ManifestYaml: []byte(workflowTemplateYAML),
			},
		},
	}

	res, err := e.DispatchCommand(context.Background(), cmd)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if res.Action != ActionDeleted {
		t.Fatalf("expected deleted, got %q", res.Action)
	}
	if err := getUnstructured(t, c, "WorkflowTemplate", "argo", "tmpl"); !apierrors.IsNotFound(err) {
		t.Fatalf("template should be gone, got err=%v", err)
	}

	// Delete of a missing object is idempotent (no error).
	if _, err := e.DispatchCommand(context.Background(), cmd); err != nil {
		t.Fatalf("second delete should be idempotent: %v", err)
	}
}

func TestSubmitRefusedWhenSubmitDisabled(t *testing.T) {
	// submit off, everything else on.
	feats := features.Set{features.Submit: false, features.Status: true}
	e, c := newExecutor(t, feats)

	cmds := []*connectorv1.Command{
		{Payload: &connectorv1.Command_SubmitWorkflow{SubmitWorkflow: &connectorv1.SubmitWorkflow{
			Target: &connectorv1.ResourceTarget{Namespace: "argo"}, ManifestYaml: []byte(workflowYAML)}}},
		{Payload: &connectorv1.Command_ApplyWorkflowTemplate{ApplyWorkflowTemplate: &connectorv1.ApplyWorkflowTemplate{
			Target: &connectorv1.ResourceTarget{Namespace: "argo"}, ManifestYaml: []byte(workflowTemplateYAML)}}},
		{Payload: &connectorv1.Command_ApplyCronWorkflow{ApplyCronWorkflow: &connectorv1.ApplyCronWorkflow{
			Target: &connectorv1.ResourceTarget{Namespace: "argo"}, ManifestYaml: []byte(cronWorkflowYAML)}}},
		{Payload: &connectorv1.Command_DeleteResource{DeleteResource: &connectorv1.DeleteResource{
			Target: &connectorv1.ResourceTarget{Namespace: "argo"}, ManifestYaml: []byte(workflowTemplateYAML)}}},
	}

	for i, cmd := range cmds {
		if _, err := e.DispatchCommand(context.Background(), cmd); err == nil {
			t.Fatalf("command %d: expected refusal with submit disabled, got nil error", i)
		}
	}

	// Nothing should have been written to the cluster.
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "WorkflowList"})
	if err := c.List(context.Background(), list); err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	if len(list.Items) != 0 {
		t.Fatalf("expected no workflows created while submit disabled, got %d", len(list.Items))
	}
}

// TestRefusesDisallowedKind proves the GVK allowlist: a command whose
// manifest is not an Argo Workflows resource, such as an ArgoConnection that
// would self-authorize the connector or an arbitrary ConfigMap, is refused and
// nothing is written, even with all features enabled.
func TestRefusesDisallowedKind(t *testing.T) {
	e, c := newExecutor(t, allOn())

	const argoConnectionManifest = `apiVersion: connector.dagweave.com/v1alpha1
kind: ArgoConnection
metadata:
  name: evil
spec:
  argoInstanceID: evil
  features:
    submit: true`
	const configMapManifest = `apiVersion: v1
kind: ConfigMap
metadata:
  name: evil
data:
  k: v`

	for _, m := range []string{argoConnectionManifest, configMapManifest} {
		cmd := &connectorv1.Command{Payload: &connectorv1.Command_ApplyWorkflowTemplate{
			ApplyWorkflowTemplate: &connectorv1.ApplyWorkflowTemplate{
				Target:       &connectorv1.ResourceTarget{Namespace: "argo", ArgoInstanceId: "argo-a"},
				ManifestYaml: []byte(m),
			}}}
		if _, err := e.DispatchCommand(context.Background(), cmd); err == nil {
			t.Fatalf("expected refusal of disallowed manifest, got nil error for:\n%s", m)
		}
	}

	// The ArgoConnection must not have been applied (self-authorization blocked).
	got := &connectorv1alpha1.ArgoConnection{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "argo", Name: "evil"}, got); !apierrors.IsNotFound(err) {
		t.Fatalf("disallowed ArgoConnection should not exist, got err=%v", err)
	}
}

// submitTo builds a SubmitWorkflow command aimed at instance/ns.
func submitTo(instanceID, ns string) *connectorv1.Command {
	return &connectorv1.Command{
		CommandId: "c",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: ns, ArgoInstanceId: instanceID},
				ManifestYaml: []byte(workflowYAML),
			},
		},
	}
}

// TestMultiInstanceFeatureGating proves per-connection routing and gating: two
// ArgoConnections with different feature sets are honored independently, an
// unknown instance and an out-of-scope namespace both fail closed.
func TestMultiInstanceFeatureGating(t *testing.T) {
	// instance-A: submit enabled, serves namespace "a".
	connA := argoConn("conn-a", "instance-A", []string{"a"}, connectorv1alpha1.FeatureToggles{Submit: true})
	// instance-B: submit disabled, serves namespace "b".
	connB := argoConn("conn-b", "instance-B", []string{"b"}, connectorv1alpha1.FeatureToggles{Submit: false})

	e, c := newExecutorWithConns(t, connA, connB)

	// A/ns-a -> created, and it lands in ns "a".
	res, err := e.DispatchCommand(context.Background(), submitTo("instance-A", "a"))
	if err != nil {
		t.Fatalf("A/a dispatch: %v", err)
	}
	if res.Action != ActionCreated || res.Namespace != "a" {
		t.Fatalf("A/a unexpected result: %+v", res)
	}
	if err := getUnstructured(t, c, "Workflow", "a", "hello"); err != nil {
		t.Fatalf("workflow not created in ns a: %v", err)
	}

	// B/ns-b -> refused because instance-B has submit off, honored independently
	// of instance-A having it on.
	if _, err := e.DispatchCommand(context.Background(), submitTo("instance-B", "b")); err == nil {
		t.Fatalf("B/b expected refusal (submit disabled), got nil error")
	}

	// Unknown instance -> error.
	if _, err := e.DispatchCommand(context.Background(), submitTo("instance-Z", "a")); err == nil {
		t.Fatalf("unknown instance expected error, got nil")
	}

	// A but namespace not in A's namespaces -> error.
	if _, err := e.DispatchCommand(context.Background(), submitTo("instance-A", "b")); err == nil {
		t.Fatalf("A with out-of-scope namespace expected error, got nil")
	}

	// Nothing landed in ns "b" from any refused command.
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "WorkflowList"})
	if err := c.List(context.Background(), list, client.InNamespace("b")); err != nil {
		t.Fatalf("list workflows in b: %v", err)
	}
	if len(list.Items) != 0 {
		t.Fatalf("expected no workflows in ns b, got %d", len(list.Items))
	}
}

// TestPerNamespaceConnectionsOfOneInstance is the shape chart 0.10 renders for a
// targetNamespaces entry with its own features: two connections to one instance,
// split by namespace. The refusal has to name the namespace, since the instance
// alone reads as if submit were off everywhere.
func TestPerNamespaceConnectionsOfOneInstance(t *testing.T) {
	primary := argoConn("default", "local", []string{"a"}, connectorv1alpha1.FeatureToggles{Submit: true, Status: true})
	watchOnly := argoConn("default-b", "local", []string{"b"}, connectorv1alpha1.FeatureToggles{Status: true})
	e, _ := newExecutorWithConns(t, primary, watchOnly)

	if _, err := e.DispatchCommand(context.Background(), submitTo("local", "a")); err != nil {
		t.Fatalf("submit to a: %v", err)
	}
	_, err := e.DispatchCommand(context.Background(), submitTo("local", "b"))
	if err == nil {
		t.Fatal("submit to b was accepted; its connection has submit off")
	}
	for _, want := range []string{`namespace "b"`, "default-b"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q does not name %s", err, want)
		}
	}
}

// seed creates a manifest verbatim (with its namespace forced to ns) on c, so a
// test can stand up cluster state for ListResources to enumerate.
func seed(t *testing.T, c client.Client, manifest, ns string) {
	t.Helper()
	obj := &unstructured.Unstructured{}
	if err := yaml.Unmarshal([]byte(manifest), &obj.Object); err != nil {
		t.Fatalf("unmarshal seed: %v", err)
	}
	obj.SetNamespace(ns)
	if err := c.Create(context.Background(), obj); err != nil {
		t.Fatalf("create seed %s/%s: %v", obj.GetKind(), obj.GetName(), err)
	}
}

func TestListResourcesReturnsDefinitionsNotInstances(t *testing.T) {
	e, c := newExecutor(t, allOn())

	seed(t, c, workflowTemplateYAML, "argo")
	seed(t, c, cronWorkflowYAML, "argo")
	seed(t, c, workflowYAML, "argo") // a run instance, must NOT be listed

	items, next, err := e.ListResources(context.Background(),
		&connectorv1.ResourceTarget{Namespace: "argo", ArgoInstanceId: "argo-a"}, "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if next != "" {
		t.Errorf("three definitions came back with next cursor %q, want the enumeration exhausted", next)
	}

	kindByName := map[string]string{}
	for _, it := range items {
		kindByName[it.Name] = it.Kind
		if it.Namespace != "argo" {
			t.Errorf("item %q namespace = %q, want argo", it.Name, it.Namespace)
		}
		if len(it.ManifestYAML) == 0 {
			t.Errorf("item %q has empty manifest", it.Name)
		}
	}
	if kindByName["tmpl"] != "WorkflowTemplate" {
		t.Errorf("want WorkflowTemplate tmpl, got %v", kindByName)
	}
	if kindByName["cron"] != "CronWorkflow" {
		t.Errorf("want CronWorkflow cron, got %v", kindByName)
	}
	if _, ok := kindByName["hello"]; ok {
		t.Errorf("plain Workflow instance should be excluded, got %v", kindByName)
	}
}

func TestListResourcesRefusedWhenStatusDisabled(t *testing.T) {
	// submit on, status off: a mutation-only connection cannot be enumerated.
	e, _ := newExecutor(t, features.Set{features.Submit: true, features.Status: false})
	if _, _, err := e.ListResources(context.Background(),
		&connectorv1.ResourceTarget{Namespace: "argo", ArgoInstanceId: "argo-a"}, ""); err == nil {
		t.Fatal("expected refusal when status feature disabled")
	}
}

// A read-back that fails on a blip must not become a run failure. AlreadyExists
// is the apiserver saying the object is there, and dagweave treats any error out
// of Submit as terminal: it pages on run.JustFailed and releases the run's
// namespace on run.JustTerminal, which would cost a healthy run both.
func TestSubmitRetriesAReadBackThatFailedOnABlip(t *testing.T) {
	ctx := context.Background()
	started := &unstructured.Unstructured{}
	started.SetGroupVersionKind(argo.GroupVersion.WithKind("Workflow"))
	started.SetNamespace("target-ns")
	started.SetName("hello")
	started.SetUID("uid-of-the-run-already-going")

	gets := 0
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(argoConn("argo-a", "argo-a", nil, togglesFrom(allOn())), started).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
				return apierrors.NewAlreadyExists(
					schema.GroupResource{Group: "argoproj.io", Resource: "workflows"}, "hello")
			},
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
				if _, ok := o.(*unstructured.Unstructured); ok {
					gets++
					if gets == 1 {
						return apierrors.NewServiceUnavailable("apiserver is having a moment")
					}
				}
				return cl.Get(ctx, key, o, opts...)
			},
		}).
		Build()

	res, err := New(c, NewClientResolver(c)).DispatchCommand(ctx, submitHello())
	if err != nil {
		t.Fatalf("a retryable read-back became a run failure: %v", err)
	}
	if res.Action != ActionAlreadyStarted {
		t.Errorf("action = %q, want %q", res.Action, ActionAlreadyStarted)
	}
	if res.UID != "uid-of-the-run-already-going" {
		t.Errorf("uid = %q, want the run that was already going", res.UID)
	}
	if gets < 2 {
		t.Errorf("unstructured gets = %d, want the first refusal to have been retried", gets)
	}
}

// The other half. A read-back that answers NotFound is an answer, not a blip:
// something created the object and deleted it before this read. Retrying only
// delays the same reply, and the message has to say which of the two happened.
func TestSubmitDoesNotRetryAReadBackThatAnswered(t *testing.T) {
	ctx := context.Background()
	gets := 0
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(argoConn("argo-a", "argo-a", nil, togglesFrom(allOn()))).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
				return apierrors.NewAlreadyExists(
					schema.GroupResource{Group: "argoproj.io", Resource: "workflows"}, "hello")
			},
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
				if _, ok := o.(*unstructured.Unstructured); ok {
					gets++
				}
				return cl.Get(ctx, key, o, opts...)
			},
		}).
		Build()

	_, err := New(c, NewClientResolver(c)).DispatchCommand(ctx, submitHello())
	if err == nil {
		t.Fatal("a Workflow that is not there came back a success")
	}
	if !apierrors.IsNotFound(err) {
		t.Errorf("error = %v, want the apiserver's NotFound left intact", err)
	}
	if !strings.Contains(err.Error(), "deleted before it could be read back") {
		t.Errorf("error = %q, want it to say the object was gone rather than unreadable", err)
	}
	if gets != 1 {
		t.Errorf("unstructured gets = %d, want exactly 1: an answer is not worth asking twice", gets)
	}
}

func init() {
	// Tests wait milliseconds, not the production seconds; the production schedule is pinned by
	// TestSubmitCreateBackoffOutlastsTheDatastoreLock.
	createBackoff = wait.Backoff{Duration: time.Millisecond, Factor: 2, Steps: createBackoff.Steps}
}

// k3s's SQLite datastore answers writes with this while a compaction holds it.
func lockedDatastore() error {
	return apierrors.NewInternalError(errors.New("rpc error: code = Unknown desc = database is locked"))
}

// The lock was seen lasting 30 s and more per attempt, so the schedule has to
// The lock can last 30 s and more per attempt, so the schedule has to
func TestSubmitCreateBackoffOutlastsTheDatastoreLock(t *testing.T) {
	var slept time.Duration
	b := productionCreateBackoff
	for i, n := 1, b.Steps; i < n; i++ {
		slept += b.Step()
	}
	if slept < 60*time.Second || slept > 5*time.Minute {
		t.Errorf("production create backoff sleeps %s, want between 1m and 5m", slept)
	}
}

// The lock holds for several attempts and then lets go: the run starts.
func TestSubmitRidesOutADatastoreLock(t *testing.T) {
	creates := 0
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(argoConn("argo-a", "argo-a", nil, togglesFrom(allOn()))).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
				creates++
				if creates <= 5 {
					return lockedDatastore()
				}
				return cl.Create(ctx, o, opts...)
			},
		}).
		Build()

	res, err := New(c, NewClientResolver(c)).DispatchCommand(context.Background(), submitHello())
	if err != nil {
		t.Fatalf("a lock that cleared still failed the run: %v", err)
	}
	if res.Action != ActionCreated || creates != 6 {
		t.Errorf("action = %q after %d creates, want %q after 6", res.Action, creates, ActionCreated)
	}
}

// A lock that never lets go ends the run after the bound, with the cluster's message.
func TestSubmitGivesUpWhenTheDatastoreLockNeverClears(t *testing.T) {
	creates := 0
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(argoConn("argo-a", "argo-a", nil, togglesFrom(allOn()))).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(context.Context, client.WithWatch, client.Object, ...client.CreateOption) error {
				creates++
				return lockedDatastore()
			},
		}).
		Build()

	_, err := New(c, NewClientResolver(c)).DispatchCommand(context.Background(), submitHello())
	if err == nil || !strings.Contains(err.Error(), "database is locked") {
		t.Fatalf("err = %v, want the cluster's database is locked", err)
	}
	if creates != createBackoff.Steps {
		t.Errorf("creates = %d, want exactly %d: the bound", creates, createBackoff.Steps)
	}
}

// A create the apiserver was too busy to finish gets asked again, including one that met
// "resource quota evaluation timed out", which must not end the run as ERROR.
func TestSubmitRetriesACreateThatFailedOnABlip(t *testing.T) {
	ctx := context.Background()
	blips := []error{
		apierrors.NewInternalError(errors.New("resource quota evaluation timed out")),
		apierrors.NewServerTimeout(schema.GroupResource{Group: "argoproj.io", Resource: "workflows"}, "create", 1),
		apierrors.NewTooManyRequests("the apiserver is shedding load", 1),
	}
	creates := 0
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(argoConn("argo-a", "argo-a", nil, togglesFrom(allOn()))).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
				creates++
				if creates <= len(blips) {
					return blips[creates-1]
				}
				return cl.Create(ctx, o, opts...)
			},
		}).
		Build()

	res, err := New(c, NewClientResolver(c)).DispatchCommand(ctx, submitHello())
	if err != nil {
		t.Fatalf("a create that failed on a blip became a run failure: %v", err)
	}
	if res.Action != ActionCreated {
		t.Errorf("action = %q, want %q", res.Action, ActionCreated)
	}
	if creates != len(blips)+1 {
		t.Errorf("creates = %d, want %d: every blip asked again, then the one that landed", creates, len(blips)+1)
	}
	if err := getUnstructured(t, c, "Workflow", "target-ns", "hello"); err != nil {
		t.Errorf("the run's Workflow is not there: %v", err)
	}
}

// Quota really exceeded, or a spec the apiserver rejects, is an answer. The run
// fails on the first attempt and carries the cluster's own message.
func TestSubmitDoesNotRetryACreateTheClusterRefused(t *testing.T) {
	for name, refusal := range map[string]error{
		"quota exceeded": apierrors.NewForbidden(schema.GroupResource{Group: "argoproj.io", Resource: "workflows"}, "hello",
			errors.New("exceeded quota: argo-quota, requested: count/workflows.argoproj.io=1, used: 10, limited: 10")),
		"invalid spec": apierrors.NewInvalid(schema.GroupKind{Group: "argoproj.io", Kind: "Workflow"}, "hello", nil),
	} {
		t.Run(name, func(t *testing.T) {
			creates := 0
			c := fake.NewClientBuilder().
				WithScheme(testScheme(t)).
				WithObjects(argoConn("argo-a", "argo-a", nil, togglesFrom(allOn()))).
				WithInterceptorFuncs(interceptor.Funcs{
					Create: func(_ context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
						creates++
						return refusal
					},
				}).
				Build()

			_, err := New(c, NewClientResolver(c)).DispatchCommand(context.Background(), submitHello())
			if err == nil {
				t.Fatal("a refused create came back a success")
			}
			if !strings.Contains(err.Error(), refusal.Error()) {
				t.Errorf("error = %q, want the cluster's message %q", err, refusal)
			}
			if creates != 1 {
				t.Errorf("creates = %d, want exactly 1: a refusal is not worth asking twice", creates)
			}
		})
	}
}

// A create can time out after the apiserver has stored the object. The retry then
// hits AlreadyExists on the run's own name, which means the run started: one
// Workflow, reported under the uid the apiserver gave it.
func TestSubmitTakesATimedOutCreateThatLandedAsTheRunStarting(t *testing.T) {
	ctx := context.Background()
	creates := 0
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(argoConn("argo-a", "argo-a", nil, togglesFrom(allOn()))).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, cl client.WithWatch, o client.Object, opts ...client.CreateOption) error {
				creates++
				if creates > 1 {
					return cl.Create(ctx, o, opts...)
				}
				// Stored, but the reply never arrived, so the caller's object stays untouched.
				landed := o.DeepCopyObject().(client.Object)
				landed.SetUID("uid-the-apiserver-minted")
				if err := cl.Create(ctx, landed, opts...); err != nil {
					return err
				}
				return apierrors.NewTimeoutError("request did not complete within requested timeout", 0)
			},
		}).
		Build()

	res, err := New(c, NewClientResolver(c)).DispatchCommand(ctx, submitHello())
	if err != nil {
		t.Fatalf("a create that timed out after landing became a run failure: %v", err)
	}
	if res.Action != ActionAlreadyStarted {
		t.Errorf("action = %q, want %q", res.Action, ActionAlreadyStarted)
	}
	if res.UID != "uid-the-apiserver-minted" {
		t.Errorf("uid = %q, want the Workflow the timed-out create stored", res.UID)
	}
	if creates != 2 {
		t.Errorf("creates = %d, want 2: the one that timed out and the retry that found it", creates)
	}

	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "WorkflowList"})
	if err := c.List(ctx, list); err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("the retried create left %d Workflows, want 1", len(list.Items))
	}
}
