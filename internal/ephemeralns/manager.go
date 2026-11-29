// Package ephemeralns creates and deletes the namespaces dagweave owns the
// lifecycle of: one per group, or one per run. A namespace is the only Kubernetes
// isolation boundary that stops a lateral read, and deleting one cascades to the
// pods, the volumes and everything else the workflow made.
//
// Nothing garbage-collects a namespace on its own. An ownerReference cannot make a
// namespace the child of anything, so the mechanism run identity uses is not
// available here and the connector has to do the deleting. Every namespace
// therefore carries an absolute deadline the sweep can read with dagweave gone.
// The two verbs the feature needs sit behind their own gate: create cannot be
// narrowed by resourceNames, so this is cluster-wide create and delete on
// namespaces, which widens what the connector can do.
//
// The bounds are the operator's. A name outside spec.ephemeralNamespacePrefix is
// refused, and so is a delete aimed at a namespace with no dagweave.io/owner
// label.
package ephemeralns

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/dagweave/connector/internal/runidentity"
)

// Labels and the annotation an operator reads off a namespace with kubectl alone.
// They reuse run identity's owner label and expiry annotation so that one
// selector, `kubectl get ns -l dagweave.io/owner`, is the whole recovery path when
// dagweave is unreachable, whichever feature made the object.
const (
	// LabelOwner marks a namespace as dagweave's to delete. Without it, nothing here will.
	LabelOwner = runidentity.LabelOwner
	// LabelRunID is the run a per-run namespace belongs to.
	LabelRunID = runidentity.LabelRunID
	// LabelGroupID is the group a per-group namespace belongs to.
	LabelGroupID = "dagweave.io/group-id"
	// AnnotationExpiresAt is the absolute RFC3339 deadline the sweep reaps past.
	AnnotationExpiresAt = runidentity.AnnotationExpiresAt
	// OwnerValue is what LabelOwner carries.
	OwnerValue = runidentity.OwnerValue
)

// FieldOwner matches the executor's, so every object this connector writes is owned by the same manager.
const FieldOwner = runidentity.FieldOwner

// Manager creates and deletes ephemeral namespaces. Reader is the manager's
// uncached API reader: a cached read of namespaces would start a cluster-wide
// informer over every namespace in the cluster, as the Secret cache options in
// cmd/main.go avoid for Secrets.
type Manager struct {
	Client client.Client
	Reader client.Reader
	// Now is swapped in tests; nil means time.Now.
	Now func() time.Time
}

// Request is one EnsureNamespace, already checked against the operator's prefix.
type Request struct {
	Name      string
	Labels    map[string]string
	ExpiresAt time.Time
}

// Ensure creates the namespace, or leaves an existing one alone. It is idempotent:
// a redelivered command must not fail, and it must not stamp a fresh deadline onto
// a namespace a live run is using. An existing namespace the connector does not
// own is refused, because adopting someone else's namespace would give dagweave a
// delete on it later.
func (m *Manager) Ensure(ctx context.Context, req Request) error {
	var existing corev1.Namespace
	err := m.Reader.Get(ctx, client.ObjectKey{Name: req.Name}, &existing)
	switch {
	case err == nil:
		if existing.Labels[LabelOwner] == "" {
			return fmt.Errorf("namespace %q already exists and is not dagweave's (no %s label); "+
				"refusing to adopt it, because adopting it would mean being able to delete it", req.Name, LabelOwner)
		}
		if existing.DeletionTimestamp != nil {
			return fmt.Errorf("namespace %q is terminating; wait for it to go before reusing the name", req.Name)
		}
		return nil
	case !apierrors.IsNotFound(err):
		return fmt.Errorf("read namespace %q: %w", req.Name, err)
	}

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:        req.Name,
		Labels:      req.Labels,
		Annotations: expiryAnnotation(req.ExpiresAt),
	}}
	if err := m.Client.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create namespace %q: %w", req.Name, err)
	}
	return nil
}

// Delete removes a namespace the connector created, and with it everything inside.
// It refuses anything without the owner label: cluster-wide delete on namespaces
// is the sharpest verb this connector holds, and the label stops a compromised or
// impersonated dagweave from pointing it at kube-system.
//
// The bool reports "accepted but not finished". Kubernetes deletes a namespace
// asynchronously, and one held by a finalizer stays Terminating indefinitely, so
// the caller keeps its ledger row open until the namespace is gone. Nothing here
// removes a finalizer to force a delete through: that abandons whatever the
// finalizer was protecting.
func (m *Manager) Delete(ctx context.Context, name string) (terminating bool, err error) {
	var ns corev1.Namespace
	if err := m.Reader.Get(ctx, client.ObjectKey{Name: name}, &ns); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("read namespace %q: %w", name, err)
	}
	if ns.Labels[LabelOwner] == "" {
		return false, fmt.Errorf("namespace %q does not carry %s, so dagweave did not create it; refusing to delete it",
			name, LabelOwner)
	}
	if ns.DeletionTimestamp != nil {
		return true, nil
	}
	if err := m.Client.Delete(ctx, &ns); err != nil && !apierrors.IsNotFound(err) {
		return false, fmt.Errorf("delete namespace %q: %w", name, err)
	}
	return true, nil
}

// CheckName is the operator's bound on what dagweave may name. An empty prefix
// leaves the feature inert however the toggles are set, which is the default.
func CheckName(name, prefix string) error {
	if prefix == "" {
		return fmt.Errorf("ephemeral namespaces need spec.ephemeralNamespacePrefix on the ArgoConnection; " +
			"it is empty, so no name is authorised and none will be created")
	}
	if !strings.HasPrefix(name, prefix) {
		return fmt.Errorf("namespace %q is outside the prefix %q this ArgoConnection authorises", name, prefix)
	}
	return nil
}

// Labels are what the connector stamps, over whatever dagweave sent. dagweave's
// are a convenience; these are what an operator selects on when dagweave is gone,
// so a command must not be able to shift them.
func Labels(from map[string]string, groupID, runID string) map[string]string {
	out := map[string]string{}
	maps.Copy(out, from)
	out[LabelOwner] = OwnerValue
	if groupID != "" {
		out[LabelGroupID] = groupID
	}
	if runID != "" {
		out[LabelRunID] = runID
	}
	return out
}

func expiryAnnotation(at time.Time) map[string]string {
	if at.IsZero() {
		return nil
	}
	return map[string]string{AnnotationExpiresAt: at.UTC().Format(time.RFC3339)}
}

func (m *Manager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}
