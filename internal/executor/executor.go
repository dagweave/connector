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

// Package executor applies dagweave commands to the user's cluster by
// creating and updating Argo Workflows resources.
//
// The connector rides directly on Argo's own CRDs: "submit a workflow" creates
// an Argo Workflow object, "apply a template/cron" creates-or-updates a
// WorkflowTemplate/CronWorkflow, and Argo's controller does the actual running.
// The connector never models runs as its own CRDs.
//
// DispatchCommand is called once per Command received on the stream; this
// package does not own the channel.
package executor

import (
	"context"
	"fmt"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	wfclient "github.com/argoproj/argo-workflows/v4/pkg/client/clientset/versioned/typed/workflow/v1alpha1"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/features"
)

// FieldOwner identifies the connector as the server-side-apply field manager on
// every object it applies. A stable owner lets re-applies converge instead of
// fighting other managers over fields.
const FieldOwner = "dagweave-connector"

// Argo resource kinds the executor applies/lists, extracted to constants (each
// is referenced enough times across the apply and list paths to trip goconst).
const (
	kindWorkflow                = "Workflow"
	kindWorkflowTemplate        = "WorkflowTemplate"
	kindCronWorkflow            = "CronWorkflow"
	kindClusterWorkflowTemplate = "ClusterWorkflowTemplate"
)

// Action is what the executor did to an object.
type Action string

const (
	// ActionCreated means the object did not exist and was created.
	ActionCreated Action = "created"
	// ActionUpdated means the object already existed and was updated.
	ActionUpdated Action = "updated"
	// ActionDeleted means the object was deleted.
	ActionDeleted Action = "deleted"
	// ActionRetried means a finished Workflow's failed nodes were reset to run again.
	ActionRetried Action = "retried"
	// ActionResumed means a suspended Workflow was let go.
	ActionResumed Action = "resumed"
	// ActionAlreadyStarted means the Workflow was already there, so an earlier
	// delivery of the same command started the run.
	ActionAlreadyStarted Action = "already started"
)

// Result records what happened to a single object so workflow status can be
// correlated back to the command that produced it.
type Result struct {
	Action    Action
	Group     string
	Kind      string
	Name      string
	Namespace string
	UID       string
}

// Executor applies compiled Argo manifests to the cluster through a
// controller-runtime client. It is safe for concurrent use if the underlying
// client is.
//
// Feature gating is per ArgoConnection: every mutating command is
// routed to the ArgoConnection serving its target (via resolver) and allowed
// only if that connection enables the "submit" feature. Two Argo instances with
// different feature sets are therefore honored independently.
type Executor struct {
	client    client.Client
	resolver  Resolver
	workflows func(namespace string) wfclient.WorkflowInterface
	// reader reads whole objects past the manager cache; nil falls back to client.
	reader client.Reader
}

// New builds an Executor. resolver routes each command's target to the
// ArgoConnection that gates it; the client's scheme must know the Argo GVKs
// (see internal/argo.AddToScheme).
func New(c client.Client, resolver Resolver, opts ...Option) *Executor {
	e := &Executor{client: c, resolver: resolver}
	for _, o := range opts {
		o(e)
	}
	return e
}

// DispatchCommand maps one Command from dagweave onto an executor action. Every
// apply/submit/delete variant is guarded by the "submit" feature of the
// ArgoConnection serving the command's target: with submit disabled on that
// connection the connector refuses to mutate the cluster.
func (e *Executor) DispatchCommand(ctx context.Context, cmd *connectorv1.Command) (Result, error) {
	if cmd == nil {
		return Result{}, fmt.Errorf("executor: nil command")
	}

	switch p := cmd.GetPayload().(type) {
	case *connectorv1.Command_ApplyWorkflowTemplate:
		m := p.ApplyWorkflowTemplate
		if err := e.requireSubmit(ctx, m.GetTarget()); err != nil {
			return Result{}, err
		}
		return e.Apply(ctx, m.GetManifestYaml(), m.GetTarget())

	case *connectorv1.Command_SubmitWorkflow:
		m := p.SubmitWorkflow
		if err := e.requireSubmit(ctx, m.GetTarget()); err != nil {
			return Result{}, err
		}
		return e.Submit(ctx, m.GetManifestYaml(), m.GetTarget(),
			runStamp{annotations: m.GetRunAnnotations(), labels: m.GetRunLabels()})

	case *connectorv1.Command_ApplyCronWorkflow:
		m := p.ApplyCronWorkflow
		if err := e.requireSubmit(ctx, m.GetTarget()); err != nil {
			return Result{}, err
		}
		return e.Apply(ctx, m.GetManifestYaml(), m.GetTarget())

	case *connectorv1.Command_DeleteResource:
		m := p.DeleteResource
		if err := e.requireSubmit(ctx, m.GetTarget()); err != nil {
			return Result{}, err
		}
		return e.Delete(ctx, m.GetManifestYaml(), m.GetTarget())

	case *connectorv1.Command_RetryWorkflow:
		m := p.RetryWorkflow
		if err := e.requireSubmit(ctx, m.GetTarget()); err != nil {
			return Result{}, err
		}
		return e.Retry(ctx, m)

	case *connectorv1.Command_ResumeWorkflow:
		m := p.ResumeWorkflow
		if err := e.requireSubmit(ctx, m.GetTarget()); err != nil {
			return Result{}, err
		}
		return e.Resume(ctx, m)

	case nil:
		return Result{}, fmt.Errorf("executor: command %q has no payload", cmd.GetCommandId())

	default:
		return Result{}, fmt.Errorf("executor: unsupported command payload %T", p)
	}
}

// ResolveConnection returns the ArgoConnection serving target, so a caller that
// gates on a feature other than submit reaches the same routing decision the
// apply path does rather than inventing a second one.
func (e *Executor) ResolveConnection(ctx context.Context, target *connectorv1.ResourceTarget) (*connectorv1alpha1.ArgoConnection, error) {
	return e.resolver.Resolve(ctx, target)
}

// requireSubmit resolves the ArgoConnection serving target and refuses the
// command unless that connection's submit feature is enabled. A resolve failure
// (unknown instance, namespace not served, or ambiguous match) is also a refusal.
func (e *Executor) requireSubmit(ctx context.Context, target *connectorv1.ResourceTarget) error {
	conn, err := e.resolver.Resolve(ctx, target)
	if err != nil {
		return fmt.Errorf("executor: %w", err)
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.Submit) {
		return fmt.Errorf("executor: submit feature disabled for argo instance %q in namespace %q (ArgoConnection %s); refusing to apply resources",
			conn.Spec.ArgoInstanceID, target.GetNamespace(), conn.Name)
	}
	return nil
}

// requireStatus is the read counterpart of requireSubmit: it gates ListResources
// on the connection's status feature (its observe/read capability), not submit, so
// a read-only connection can still be enumerated for import.
func (e *Executor) requireStatus(ctx context.Context, target *connectorv1.ResourceTarget) error {
	conn, err := e.resolver.Resolve(ctx, target)
	if err != nil {
		return fmt.Errorf("executor: %w", err)
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.Status) {
		return fmt.Errorf("executor: status feature disabled for argo instance %q in namespace %q (ArgoConnection %s); refusing to list resources",
			conn.Spec.ArgoInstanceID, target.GetNamespace(), conn.Name)
	}
	return nil
}

// ListItem is one importable Argo resource definition ListResources found in a
// namespace, carried back to dagweave as verbatim YAML for its decompiler.
type ListItem struct {
	Kind         string
	Name         string
	Namespace    string
	ManifestYAML []byte
}

// ListResources enumerates one page of the importable Argo resource definitions
// (WorkflowTemplates and CronWorkflows) in target's namespace, returning each as
// clean, re-appliable YAML plus the cursor for the page after it. Plain Workflow
// run-instances are excluded: they are execution records, not
// definitions to import. The read is gated by requireStatus so it never depends
// on the submit feature.
//
// cursor is empty for the first page; the returned cursor is empty once the
// enumeration is exhausted, and non-empty only when this page filled, so a
// caller loops on it, not on how many items came back. A page is filled across
// the kind boundary instead of being cut at it, which keeps the "non-empty
// means there is more" rule true at the cost of one extra List call on the
// page the boundary falls in.
//
// The whole page is held in memory before it is sent, so listPageItems bounds
// its size.
func (e *Executor) ListResources(
	ctx context.Context, target *connectorv1.ResourceTarget, cursor string,
) ([]ListItem, string, error) {
	if err := e.requireStatus(ctx, target); err != nil {
		return nil, "", err
	}
	first, cont, err := resumeAt(target, cursor)
	if err != nil {
		return nil, "", err
	}

	ns := target.GetNamespace()
	items := make([]ListItem, 0, listPageItems)
	for ki := first; ki < len(listKinds); ki++ {
		kind := listKinds[ki]
		for {
			room := listPageItems - len(items)
			if room == 0 {
				next, err := encodeListCursor(listCursor{
					V: listCursorVersion, K: kind, C: cont,
					T: targetFingerprint(target), KF: kindsFingerprint(),
				})
				return items, next, err
			}
			list := &unstructured.UnstructuredList{}
			list.SetGroupVersionKind(argo.GroupVersion.WithKind(kind + "List"))
			opts := []client.ListOption{client.Limit(int64(room)), client.Continue(cont)}
			if kind != kindClusterWorkflowTemplate {
				opts = append(opts, client.InNamespace(ns))
			}
			if err := e.client.List(ctx, list, opts...); err != nil {
				// A cluster without the feature, or without the CRD, has none to show.
				if kind == kindClusterWorkflowTemplate && (apierrors.IsForbidden(err) || meta.IsNoMatchError(err)) {
					break
				}
				return nil, "", listErr(kind, ns, err)
			}
			page, err := exportAll(kind, list)
			if err != nil {
				return nil, "", err
			}
			items = append(items, page...)
			// An empty continue token ends this kind, so the next one starts fresh.
			cont = list.GetContinue()
			if cont == "" {
				break
			}
		}
	}
	return items, "", nil
}

// exportAll turns one chunk of listed objects into the clean, re-appliable YAML
// dagweave's decompiler consumes.
func exportAll(kind string, list *unstructured.UnstructuredList) ([]ListItem, error) {
	items := make([]ListItem, 0, len(list.Items))
	for i := range list.Items {
		obj := &list.Items[i]
		cleanForExport(obj)
		y, err := yaml.Marshal(obj.Object)
		if err != nil {
			return nil, fmt.Errorf("executor: marshal %s %q: %w", kind, obj.GetName(), err)
		}
		items = append(items, ListItem{
			Kind:         kind,
			Name:         obj.GetName(),
			Namespace:    obj.GetNamespace(),
			ManifestYAML: y,
		})
	}
	return items, nil
}

// listErr names a failed page read. An expired continue token gets its own
// message because it is the one failure a caller can act on: the apiserver has
// compacted the snapshot the enumeration was reading, and it will offer a token
// that resumes from a newer one. Taking that offer would let objects be listed
// twice or not at all across the seam, so the connector refuses and asks for a
// restart.
func listErr(kind, ns string, err error) error {
	if apierrors.IsResourceExpired(err) {
		return fmt.Errorf("executor: the cluster expired this page cursor while listing %ss in %q; "+
			"restart the enumeration from an empty cursor: %w", kind, ns, err)
	}
	return fmt.Errorf("executor: list %ss in %q: %w", kind, ns, err)
}

// cleanForExport strips server-managed runtime fields so an enumerated live
// object exports as a clean definition, like a tidied `kubectl get -o yaml`,
// without the status and managedFields the decompiler ignores.
func cleanForExport(obj *unstructured.Unstructured) {
	unstructured.RemoveNestedField(obj.Object, "status")
	unstructured.RemoveNestedField(obj.Object, "metadata", "managedFields")
	unstructured.RemoveNestedField(obj.Object, "metadata", "resourceVersion")
	unstructured.RemoveNestedField(obj.Object, "metadata", "uid")
	unstructured.RemoveNestedField(obj.Object, "metadata", "generation")
	unstructured.RemoveNestedField(obj.Object, "metadata", "creationTimestamp")
}

// worthRetrying matches the apiserver errors that mean "ask again". NotFound,
// Forbidden and the rest are final answers: retrying one only delays the same
// reply. These five are the apiserver being busy or briefly unavailable. An
// admission step that timed out, such as resource quota evaluation, arrives as
// InternalError.
func worthRetrying(err error) bool {
	return apierrors.IsServerTimeout(err) ||
		apierrors.IsTimeout(err) ||
		apierrors.IsTooManyRequests(err) ||
		apierrors.IsInternalError(err) ||
		apierrors.IsServiceUnavailable(err)
}

// createBackoff is how long Submit keeps asking a create the apiserver was too
// busy to finish. The k3s datastore (SQLite behind kine) answers every write with
// "database is locked" for as long as a compaction holds it, observed at 30 s or
// more per attempt and sporadically for minutes, so the default backoff (about a
// second in all) gave up inside one lock. Five sleeps of 5, 10, 20, 40 and 80
// seconds bound the wait at 155 s plus the attempts themselves.
var productionCreateBackoff = wait.Backoff{Duration: 5 * time.Second, Factor: 2, Steps: 6}

// createBackoff is a variable so tests can shrink the sleeps.
var createBackoff = productionCreateBackoff

// onErrorWithContext is retry.OnError that stops sleeping when ctx ends and then
// returns the last error the call gave, not the context's.
func onErrorWithContext(ctx context.Context, b wait.Backoff, retriable func(error) bool, fn func() error) error {
	var last error
	_ = wait.ExponentialBackoffWithContext(ctx, b, func(context.Context) (bool, error) {
		last = fn()
		switch {
		case last == nil:
			return true, nil
		case retriable(last):
			return false, nil
		default:
			return false, last
		}
	})
	return last
}

// Submit creates the Workflow that starts a run. dagweave names that object
// after the run, so the apiserver refuses a second create of the same name, and
// that refusal makes the command idempotent. AlreadyExists here
// means the run already started, so the live object is read back and reported
// under the same uid, name and namespace the first delivery reported. Returning
// an error instead would make dagweave mark a healthy run terminally failed.
//
// The read goes to the apiserver, not the informer: the manager client leaves
// Cache.Unstructured off, so an unstructured Get bypasses a cache that may not
// have seen the create it is racing.
func (e *Executor) Submit(ctx context.Context, manifestYAML []byte, target *connectorv1.ResourceTarget, stamp runStamp) (Result, error) {
	obj, err := decode(manifestYAML, target)
	if err != nil {
		return Result{}, err
	}
	if err := applyRunStamp(obj, stamp); err != nil {
		return Result{}, err
	}
	// A create that timed out may have landed anyway, and then its retry gets the AlreadyExists below.
	create := func() error { return e.client.Create(ctx, obj) }
	switch err := onErrorWithContext(ctx, createBackoff, worthRetrying, create); {
	case err == nil:
		return resultFor(obj, ActionCreated), nil
	case apierrors.IsAlreadyExists(err):
		existing := &unstructured.Unstructured{}
		existing.SetGroupVersionKind(obj.GroupVersionKind())
		// AlreadyExists means the object is there, so a read-back that fails on a
		// blip deserves another ask before it counts as an answer. dagweave treats
		// any error from here as terminal, which is the wrong ending for a run that
		// is going fine and merely could not be read.
		readBack := func() error {
			return e.client.Get(ctx, client.ObjectKeyFromObject(obj), existing)
		}
		if err := retry.OnError(retry.DefaultBackoff, worthRetrying, readBack); err != nil {
			if apierrors.IsNotFound(err) {
				// Created and then deleted before this read. That is an answer, not a
				// blip.
				return Result{}, fmt.Errorf("executor: %s %q already exists but was deleted before it could be read back: %w",
					obj.GetKind(), obj.GetName(), err)
			}
			return Result{}, fmt.Errorf("executor: %s %q already exists but could not be read back: %w",
				obj.GetKind(), obj.GetName(), err)
		}
		return resultFor(existing, ActionAlreadyStarted), nil
	default:
		return Result{}, fmt.Errorf("executor: create %s %q: %w", obj.GetKind(), obj.GetName(), err)
	}
}

// Apply create-or-updates a manifest (WorkflowTemplate / CronWorkflow) via
// server-side apply, so repeated applies of the same compiled bytes converge
// idempotently. A pre-flight Get only classifies the result as created vs
// updated; the apply itself is authoritative regardless of the race.
func (e *Executor) Apply(ctx context.Context, manifestYAML []byte, target *connectorv1.ResourceTarget) (Result, error) {
	obj, err := decode(manifestYAML, target)
	if err != nil {
		return Result{}, err
	}
	if err := refuseReserved(obj); err != nil {
		return Result{}, err
	}

	var action Action
	probe := &unstructured.Unstructured{}
	probe.SetGroupVersionKind(obj.GroupVersionKind())
	switch err := e.client.Get(ctx, client.ObjectKeyFromObject(obj), probe); {
	case err == nil:
		action = ActionUpdated
	case apierrors.IsNotFound(err):
		action = ActionCreated
	default:
		return Result{}, fmt.Errorf("executor: get %s %q: %w", obj.GetKind(), obj.GetName(), err)
	}

	// Server-side apply owns only the fields present in the manifest. Clear
	// fields the apiserver rejects on an apply patch.
	obj.SetManagedFields(nil)
	obj.SetResourceVersion("")
	if err := e.client.Apply(ctx, client.ApplyConfigurationFromUnstructured(obj), client.FieldOwner(FieldOwner), client.ForceOwnership); err != nil {
		return Result{}, fmt.Errorf("executor: apply %s %q: %w", obj.GetKind(), obj.GetName(), err)
	}
	return resultFor(obj, action), nil
}

// Delete removes a previously applied resource. The same compiled manifest used
// to apply can be replayed here; only apiVersion, kind, name and namespace are
// needed. A missing object is treated as success so deletes are idempotent.
func (e *Executor) Delete(ctx context.Context, manifestYAML []byte, target *connectorv1.ResourceTarget) (Result, error) {
	obj, err := decode(manifestYAML, target)
	if err != nil {
		return Result{}, err
	}
	if err := e.client.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
		return Result{}, fmt.Errorf("executor: delete %s %q: %w", obj.GetKind(), obj.GetName(), err)
	}
	return resultFor(obj, ActionDeleted), nil
}

// allowedGVKs is the closed set of resource kinds the connector will apply.
// dagweave sends compiled manifests over the channel; without this allowlist a
// compromised or man-in-the-middle dagweave could push any manifest, for
// example an ArgoConnection that flips its own feature toggles to
// self-authorize, or a privileged workload, and the connector would apply it
// with its ServiceAccount. RBAC is a backstop, not the primary control.
var allowedGVKs = func() map[schema.GroupVersionKind]bool {
	m := make(map[schema.GroupVersionKind]bool)
	for _, kind := range []string{kindWorkflow, kindWorkflowTemplate, kindCronWorkflow, kindClusterWorkflowTemplate} {
		m[argo.GroupVersion.WithKind(kind)] = true
	}
	return m
}()

// clusterScopedKinds are the allowed kinds that live outside any namespace. They
// need their own branch in decode: the apiserver rejects a cluster-scoped object
// carrying metadata.namespace, so stamping the target onto one fails every apply.
var clusterScopedKinds = map[string]bool{
	kindClusterWorkflowTemplate: true,
}

// decode parses a YAML manifest into an unstructured object and forces its
// namespace to the target so submissions always land where dagweave aimed them,
// overriding any namespace baked into the compiled manifest. Cluster-scoped kinds
// take the opposite treatment and come back with no namespace at all.
func decode(manifestYAML []byte, target *connectorv1.ResourceTarget) (*unstructured.Unstructured, error) {
	if len(manifestYAML) == 0 {
		return nil, fmt.Errorf("executor: empty manifest")
	}
	obj := &unstructured.Unstructured{}
	if err := yaml.Unmarshal(manifestYAML, &obj.Object); err != nil {
		return nil, fmt.Errorf("executor: decode manifest: %w", err)
	}
	if obj.GetKind() == "" || obj.GetAPIVersion() == "" {
		return nil, fmt.Errorf("executor: manifest missing apiVersion/kind")
	}
	if !allowedGVKs[obj.GroupVersionKind()] {
		return nil, fmt.Errorf("executor: refusing to apply disallowed resource %q; only Argo Workflows resources may be applied", obj.GroupVersionKind())
	}
	if clusterScopedKinds[obj.GetKind()] {
		// Target still picks the Argo instance but cannot place the object.
		obj.SetNamespace("")
		return obj, nil
	}
	if target != nil && target.GetNamespace() != "" {
		obj.SetNamespace(target.GetNamespace())
	}
	return obj, nil
}

func resultFor(obj *unstructured.Unstructured, action Action) Result {
	gvk := obj.GroupVersionKind()
	return Result{
		Action:    action,
		Group:     gvk.Group,
		Kind:      gvk.Kind,
		Name:      obj.GetName(),
		Namespace: obj.GetNamespace(),
		UID:       string(obj.GetUID()),
	}
}
