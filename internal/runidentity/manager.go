package runidentity

import (
	"context"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// FieldOwner matches the executor's, so a run identity and the Workflow it belongs to are owned by the same manager.
const FieldOwner = "dagweave-connector"

// Manager creates, adopts and reaps run identities. Reader is the manager's
// uncached API reader: a cached read of ServiceAccounts, Roles or RoleBindings
// would start a cluster-wide informer for each, as the Secret cache options in
// cmd/main.go avoid for Secrets.
type Manager struct {
	Client client.Client
	Reader client.Reader
	// Now is swapped in tests; nil means time.Now.
	Now func() time.Time
}

// Request is one EnsureRunIdentity, already validated against the menu.
type Request struct {
	Namespace string
	Name      string
	Rules     []rbacv1.PolicyRule
	Labels    map[string]string
	ExpiresAt time.Time
}

// Ensure creates the Role, the RoleBinding and then the ServiceAccount, in that
// order. Both RBAC objects go through Kubernetes escalation prevention; the
// ServiceAccount does not. Creating it last means a refusal leaves no account for
// anything to run as, and no usable identity with half its permissions. Anything
// already written is removed before the error comes back, so a retry starts from
// nothing.
func (m *Manager) Ensure(ctx context.Context, req Request) error {
	meta := func() metav1.ObjectMeta {
		return metav1.ObjectMeta{
			Name:        req.Name,
			Namespace:   req.Namespace,
			Labels:      req.Labels,
			Annotations: expiryAnnotation(req.ExpiresAt),
		}
	}
	role := &rbacv1.Role{ObjectMeta: meta(), Rules: req.Rules}
	binding := &rbacv1.RoleBinding{
		ObjectMeta: meta(),
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: req.Name},
		Subjects: []rbacv1.Subject{{
			Kind: rbacv1.ServiceAccountKind, Name: req.Name, Namespace: req.Namespace,
		}},
	}
	sa := &corev1.ServiceAccount{ObjectMeta: meta()}

	for _, obj := range []client.Object{role, binding, sa} {
		if err := m.apply(ctx, obj); err != nil {
			m.cleanUp(ctx, req.Namespace, req.Name)
			return escalationHint(err, obj)
		}
	}
	return nil
}

// Release deletes the three objects by name. Ownership references already remove
// them when the Workflow goes; this is the explicit path.
func (m *Manager) Release(ctx context.Context, namespace, name string) error {
	var errs []error
	for _, obj := range objectsFor(namespace, name) {
		if err := m.Client.Delete(ctx, obj); err != nil && !apierrors.IsNotFound(err) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Adopt points the three objects at the Workflow that now owns them, so
// Kubernetes garbage collection takes the identity with the run. The owner has
// to be in the same namespace: an ownerReference cannot cross one, and a child
// naming an owner the collector cannot find in its own namespace is deleted
// immediately, which would revoke the identity mid-run.
func (m *Manager) Adopt(ctx context.Context, namespace, name string, owner metav1.OwnerReference, ownerNamespace string) error {
	if ownerNamespace != namespace {
		return fmt.Errorf("run identity %s/%s cannot be owned by %s in namespace %q: "+
			"ownerReferences do not cross namespaces and Kubernetes would collect the identity at once",
			namespace, name, owner.Name, ownerNamespace)
	}
	var errs []error
	for _, obj := range objectsFor(namespace, name) {
		if err := m.Reader.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			errs = append(errs, err)
			continue
		}
		if hasOwner(obj, owner.UID) {
			continue
		}
		patch := client.MergeFrom(obj.DeepCopyObject().(client.Object))
		obj.SetOwnerReferences(append(obj.GetOwnerReferences(), owner))
		if err := m.Client.Patch(ctx, obj, patch); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// apply writes the object idempotently: a redelivered command must reconcile the
// existing objects and not fail on AlreadyExists.
func (m *Manager) apply(ctx context.Context, obj client.Object) error {
	err := m.Client.Create(ctx, obj)
	if !apierrors.IsAlreadyExists(err) {
		return err
	}
	return m.Client.Update(ctx, obj)
}

// cleanUp removes whatever a failed Ensure managed to write, so nothing is left half-granted.
func (m *Manager) cleanUp(ctx context.Context, namespace, name string) {
	for _, obj := range objectsFor(namespace, name) {
		_ = m.Client.Delete(ctx, obj)
	}
}

// escalationHint keeps the API server's refusal intact and says what it means.
// "The connector does not itself hold the permission you asked it to grant" is
// the answer an operator needs, and the fix is a Helm value they own.
func escalationHint(err error, obj client.Object) error {
	if !apierrors.IsForbidden(err) {
		return fmt.Errorf("run identity: write %T: %w", obj, err)
	}
	switch obj.(type) {
	case *rbacv1.Role, *rbacv1.RoleBinding:
		return fmt.Errorf("run identity: the cluster refused to let this connector grant those permissions (%w). "+
			"Kubernetes will not let a subject hand out access it does not hold itself, and the connector holds "+
			"exactly the union of the permission templates in your Helm values. Nothing was created", err)
	}
	return fmt.Errorf("run identity: write %T: %w", obj, err)
}

// objectsFor names the three objects a run identity is made of.
func objectsFor(namespace, name string) []client.Object {
	key := metav1.ObjectMeta{Name: name, Namespace: namespace}
	return []client.Object{
		&corev1.ServiceAccount{ObjectMeta: key},
		&rbacv1.RoleBinding{ObjectMeta: key},
		&rbacv1.Role{ObjectMeta: key},
	}
}

func hasOwner(obj client.Object, uid types.UID) bool {
	for _, ref := range obj.GetOwnerReferences() {
		if ref.UID == uid {
			return true
		}
	}
	return false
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
