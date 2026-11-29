package runidentity

import (
	"context"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/dagweave/connector/internal/argo"
)

// SweepInterval is how often the connector looks for identities that lost their run.
const SweepInterval = 10 * time.Minute

// Sweep repairs before it reaps. A connector that dies between creating an
// identity and submitting its Workflow leaves three objects with no owner and
// nothing to collect them. One that dies between submitting and patching leaves a
// live run whose identity would otherwise be deleted the moment its clock ran
// out. Same list of objects either way, so the sweep hunts for the Workflow first
// and only deletes what it could not find an owner for.
//
// It runs on the leader only, like every other manager runnable.
type Sweep struct {
	Manager *Manager
	// Interval is swapped in tests; zero means SweepInterval.
	Interval time.Duration
	// Namespaces reaps the ephemeral namespaces on the same tick. They need a sweep
	// for a harsher reason than identities do: an ownerReference cannot parent a
	// namespace, so an offline connector leaves them standing with nothing else to
	// collect them. Nil means the feature is unconfigured and this pass does nothing.
	Namespaces NamespaceReaper
	// IdentityNamespaces are the namespaces the identity pass may list in, which is
	// exactly where the chart bound the run-identity Role. A ServiceAccount list with
	// no namespace is cluster-scoped, and no chart configuration binds this connector
	// cluster-wide, so an unbounded list is Forbidden on every install there is.
	// Empty means the feature was never configured and the pass does nothing, the same
	// way ephemeralns.SweepOnce returns on an empty prefix list.
	IdentityNamespaces []string
}

// NamespaceReaper is the ephemeral-namespace half of the sweep, satisfied by
// *ephemeralns.Reaper and injected so this package does not own namespace writes.
type NamespaceReaper interface {
	SweepOnce(ctx context.Context) error
}

// Start implements manager.Runnable.
func (s *Sweep) Start(ctx context.Context) error {
	every := s.Interval
	if every == 0 {
		every = SweepInterval
	}
	t := time.NewTicker(every)
	defer t.Stop()
	log := ctrl.LoggerFrom(ctx).WithName("runidentity-sweep")
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if err := s.Once(ctx); err != nil {
				log.Error(err, "run identity sweep failed")
			}
		}
	}
}

// NeedLeaderElection keeps one replica sweeping, so a standby never races the leader's repairs.
func (s *Sweep) NeedLeaderElection() bool { return true }

// Once is one pass: adopt anything whose Workflow turned up, delete the rest once
// their deadline has passed. An identity with no deadline is never reaped on age,
// only by the ownerReference its Workflow eventually gives it.
func (s *Sweep) Once(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("runidentity-sweep")
	if s.Namespaces != nil {
		// A namespace that will not reap must not stop an identity being repaired.
		if err := s.Namespaces.SweepOnce(ctx); err != nil {
			log.Error(err, "ephemeral namespace sweep failed")
		}
	}
	// No namespaces means no RoleBinding, so there is nothing here this install may read.
	if len(s.IdentityNamespaces) == 0 {
		return nil
	}
	now := s.Manager.now()
	for _, namespace := range s.IdentityNamespaces {
		if err := s.sweepNamespace(ctx, namespace, now); err != nil {
			return err
		}
	}
	return nil
}

// sweepNamespace is one namespace's worth of the identity pass.
func (s *Sweep) sweepNamespace(ctx context.Context, namespace string, now time.Time) error {
	log := ctrl.LoggerFrom(ctx).WithName("runidentity-sweep")
	var accounts corev1.ServiceAccountList
	// The label selector keeps this off the operator's own ServiceAccounts.
	if err := s.Manager.Reader.List(ctx, &accounts,
		client.InNamespace(namespace), client.HasLabels{LabelOwner}); err != nil {
		return fmt.Errorf("list run identities in %s: %w", namespace, err)
	}
	for i := range accounts.Items {
		sa := &accounts.Items[i]
		if len(sa.OwnerReferences) > 0 {
			continue
		}
		wf, err := s.findWorkflow(ctx, sa)
		if err != nil {
			log.Error(err, "look for the run identity's workflow", "namespace", sa.Namespace, "name", sa.Name)
			continue
		}
		if wf != nil {
			ref := metav1.OwnerReference{
				APIVersion: wf.GetAPIVersion(), Kind: wf.GetKind(),
				Name: wf.GetName(), UID: wf.GetUID(),
			}
			if err := s.Manager.Adopt(ctx, sa.Namespace, sa.Name, ref, wf.GetNamespace()); err != nil {
				log.Error(err, "adopt run identity", "namespace", sa.Namespace, "name", sa.Name)
			}
			continue
		}
		if !expired(sa.Annotations[AnnotationExpiresAt], now) {
			continue
		}
		if err := s.Manager.Release(ctx, sa.Namespace, sa.Name); err != nil {
			log.Error(err, "reap orphaned run identity", "namespace", sa.Namespace, "name", sa.Name)
		}
	}
	return nil
}

// findWorkflow looks for the Workflow this identity was built for, matching on
// the run-id label both carry. Nil means no Workflow to hang an ownerRef on.
func (s *Sweep) findWorkflow(ctx context.Context, sa *corev1.ServiceAccount) (*unstructured.Unstructured, error) {
	runID := sa.Labels[LabelRunID]
	if runID == "" {
		return nil, nil
	}
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(argo.GroupVersion.WithKind("WorkflowList"))
	if err := s.Manager.Reader.List(ctx, list,
		client.InNamespace(sa.Namespace), client.MatchingLabels{LabelRunID: runID}); err != nil {
		return nil, err
	}
	if len(list.Items) == 0 {
		return nil, nil
	}
	return &list.Items[0], nil
}

// expired reports whether an absolute RFC3339 deadline has passed. A missing or
// unparseable one never expires, so a bad annotation cannot delete a live identity.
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
