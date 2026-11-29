package ephemeralns

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/features"
)

// stuckWarnAfter is how long a namespace may sit Terminating before the sweep says
// so. Ordinary cleanup takes seconds; a finalizer nobody is going to satisfy takes
// forever, and the difference is only visible over time.
const stuckWarnAfter = 15 * time.Minute

// Reaper is what the connector's periodic sweep calls. It reads the prefixes off
// the ArgoConnections each pass instead of caching them, so turning the feature
// off, or clearing a prefix, stops the reaping without a restart.
//
// It has no ticker of its own. The run-identity sweep already runs one on the
// elected leader; see runidentity.Sweep.
type Reaper struct {
	Manager *Manager
	// Connections lists ArgoConnections. The connector's own CRD is already
	// watched, so this one read is served from the cache it was going to keep anyway.
	Connections client.Client
}

// SweepOnce reaps under every prefix the operator currently authorises. No
// connection with the feature on and a prefix set means nothing to do, which is
// every install until someone turns it on.
func (r *Reaper) SweepOnce(ctx context.Context) error {
	var list connectorv1alpha1.ArgoConnectionList
	if err := r.Connections.List(ctx, &list); err != nil {
		return fmt.Errorf("list ArgoConnections for the namespace sweep: %w", err)
	}
	return r.Manager.SweepOnce(ctx, Prefixes(list.Items))
}

// Prefixes collects the namespace prefixes the connections currently authorise.
// Both gates have to be open on the same connection: the feature toggle and a
// non-empty prefix.
func Prefixes(conns []connectorv1alpha1.ArgoConnection) []string {
	out := []string{}
	for i := range conns {
		c := &conns[i]
		if c.Spec.EphemeralNamespacePrefix == "" {
			continue
		}
		if !features.FromToggles(c.Spec.Features).Enabled(features.EphemeralNamespaces) {
			continue
		}
		out = append(out, c.Spec.EphemeralNamespacePrefix)
	}
	return out
}

// SweepOnce is the ephemeral-namespace half of the connector's periodic sweep. It
// exists because nothing else will do it: an ownerReference cannot parent a
// namespace, so a connector that crashed, or a dagweave that never came back,
// leaves namespaces standing until this deletes them.
//
// Three conditions have to hold before it deletes anything, and every one of them
// is the operator's: the dagweave.io/owner label, the configured prefix, and an
// expiry that has passed. A fourth is the run's: a namespace still holding a
// non-terminal Workflow is left alone whatever its clock says, because a TTL set
// optimistically must not pull the floor out from under a long run.
func (m *Manager) SweepOnce(ctx context.Context, prefixes []string) error {
	log := ctrl.LoggerFrom(ctx).WithName("ephemeral-namespace-sweep")
	if len(prefixes) == 0 {
		return nil
	}
	var namespaces corev1.NamespaceList
	// The label selector is what keeps this off every namespace in the cluster.
	if err := m.Reader.List(ctx, &namespaces, client.HasLabels{LabelOwner}); err != nil {
		return fmt.Errorf("list ephemeral namespaces: %w", err)
	}
	now := m.now()
	for i := range namespaces.Items {
		ns := &namespaces.Items[i]
		if !anyPrefix(ns.Name, prefixes) {
			continue
		}
		if ns.DeletionTimestamp != nil {
			m.reportStuck(ctx, ns, now)
			continue
		}
		if !expired(ns.Annotations[AnnotationExpiresAt], now) {
			continue
		}
		busy, err := m.hasLiveWorkflow(ctx, ns.Name)
		if err != nil {
			log.Error(err, "look for live workflows before reaping a namespace", "namespace", ns.Name)
			continue
		}
		if busy {
			log.V(1).Info("ephemeral namespace is past its deadline but still running a workflow; leaving it",
				"namespace", ns.Name)
			continue
		}
		if _, err := m.Delete(ctx, ns.Name); err != nil {
			log.Error(err, "reap expired ephemeral namespace", "namespace", ns.Name)
			continue
		}
		log.Info("reaped an ephemeral namespace whose deadline passed", "namespace", ns.Name,
			"expiresAt", ns.Annotations[AnnotationExpiresAt])
	}
	return nil
}

// reportStuck names a namespace that has been Terminating long enough to be stuck,
// and the finalizers holding it. The sweep does not remove them: forcing a
// namespace through its finalizers abandons whatever they were protecting, and an
// operator with the message in front of them can decide that for themselves. There
// is nothing to retry, because a second delete on a terminating namespace is a no-op.
func (m *Manager) reportStuck(ctx context.Context, ns *corev1.Namespace, now time.Time) {
	since := now.Sub(ns.DeletionTimestamp.Time)
	if since < stuckWarnAfter {
		return
	}
	ctrl.LoggerFrom(ctx).WithName("ephemeral-namespace-sweep").Info(
		"ephemeral namespace has been terminating for a long time; something in it holds a finalizer. "+
			"Nothing here will remove one: `kubectl get ns <name> -o json` shows what is holding it",
		"namespace", ns.Name, "terminatingFor", since.Round(time.Minute).String(),
		"finalizers", ns.Spec.Finalizers)
}

// hasLiveWorkflow reports whether the namespace still holds a Workflow that has
// not finished. A phase Argo has not set yet reads as live, so an unlabelled or
// just-created Workflow keeps its namespace.
func (m *Manager) hasLiveWorkflow(ctx context.Context, namespace string) (bool, error) {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(argo.GroupVersion.WithKind("WorkflowList"))
	if err := m.Reader.List(ctx, list, client.InNamespace(namespace)); err != nil {
		return false, err
	}
	for i := range list.Items {
		phase, _, err := unstructured.NestedString(list.Items[i].Object, "status", "phase")
		if err != nil || !terminalPhase(phase) {
			return true, nil
		}
	}
	return false, nil
}

// terminalPhase reports whether an Argo workflow phase is one nothing runs after.
func terminalPhase(phase string) bool {
	switch phase {
	case "Succeeded", "Failed", "Error":
		return true
	}
	return false
}

// anyPrefix reports whether name is under one of the prefixes the operator authorised.
func anyPrefix(name string, prefixes []string) bool {
	for _, p := range prefixes {
		if p != "" && strings.HasPrefix(name, p) {
			return true
		}
	}
	return false
}

// expired reports whether an absolute RFC3339 deadline has passed. A missing or
// unparseable one never expires, so a bad annotation cannot delete a live namespace.
func expired(at string, now time.Time) bool {
	if at == "" {
		return false
	}
	t, err := time.Parse(time.RFC3339, at)
	if err != nil {
		return false
	}
	return now.After(t)
}
