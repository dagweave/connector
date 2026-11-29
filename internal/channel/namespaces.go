// The connector half of ephemeral namespaces. dagweave names a namespace; whether
// that name is allowed, whether the feature is on, and whether the namespace is
// one dagweave created all belong to the operator. Creating and deleting
// namespaces is cluster-scoped and create cannot be narrowed by resourceNames, so
// the prefix on the ArgoConnection is doing the work resourceNames would have
// done.
package channel

import (
	"context"
	"fmt"
	"time"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/ephemeralns"
	"github.com/dagweave/connector/internal/features"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// reportEnsureNamespace creates the namespace and acks it correlated by
// command_id. A per-run dispatch blocks on this the way it blocks on the run
// identity: submitting a Workflow into a namespace that does not exist yet fails
// at admission, so a refusal has to come back as a result rather than a dropped
// command.
func (r *Runner) reportEnsureNamespace(ctx context.Context, cmd *connectorv1.Command, m *connectorv1.EnsureNamespace, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	name := m.GetTarget().GetNamespace()
	result := &connectorv1.NamespaceResult{Name: name}

	if err := r.checkNamespaceCommand(ctx, m.GetTarget()); err != nil {
		result.Error = err.Error()
	} else if err := r.Namespaces.Ensure(ctx, ephemeralns.Request{
		Name:      name,
		Labels:    ephemeralns.Labels(m.GetLabels(), m.GetGroupId(), m.GetRunId()),
		ExpiresAt: namespaceExpiry(m.GetTtlSeconds()),
	}); err != nil {
		log.Error(err, "ensure namespace failed", "commandID", cmd.GetCommandId(), "namespace", name)
		result.Error = err.Error()
	} else {
		result.Ok = true
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), NamespaceResult: result})
}

// reportReleaseNamespace deletes a namespace the connector created, taking
// everything in it. A namespace already terminating, or one that has gone, is a
// success: delete is idempotent and dagweave may redeliver. What is never a
// success is a namespace with no dagweave.io/owner label.
func (r *Runner) reportReleaseNamespace(ctx context.Context, cmd *connectorv1.Command, m *connectorv1.ReleaseNamespace, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	name := m.GetTarget().GetNamespace()
	result := &connectorv1.NamespaceResult{Name: name}

	if err := r.checkNamespaceCommand(ctx, m.GetTarget()); err != nil {
		result.Error = err.Error()
		sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), NamespaceResult: result})
		return
	}
	terminating, err := r.Namespaces.Delete(ctx, name)
	if err != nil {
		log.Error(err, "release namespace failed", "commandID", cmd.GetCommandId(), "namespace", name)
		result.Error = err.Error()
	} else {
		result.Ok = true
		result.Terminating = terminating
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), NamespaceResult: result})
}

// checkNamespaceCommand runs the operator's gates in turn: the manager being
// wired at all, the connection serving this Argo instance, its feature toggle, and
// the name being under the prefix that connection authorises.
//
// The connection is found by argo instance id alone, never by namespace. The
// namespace is the thing being created, so resolving on it would either fail
// (before the create) or succeed for the wrong reason (after it).
func (r *Runner) checkNamespaceCommand(ctx context.Context, target *connectorv1.ResourceTarget) error {
	if r.Namespaces == nil {
		return fmt.Errorf("ephemeral namespaces are not enabled on this connector")
	}
	if target.GetNamespace() == "" {
		return fmt.Errorf("ephemeral namespaces: the command named no namespace")
	}
	conn, err := r.connectionForInstance(ctx, target.GetArgoInstanceId())
	if err != nil {
		return fmt.Errorf("ephemeral namespaces: %w", err)
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.EphemeralNamespaces) {
		return fmt.Errorf("ephemeral namespaces: the ephemeralNamespaces feature is off for argo instance %q",
			conn.Spec.ArgoInstanceID)
	}
	return ephemeralns.CheckName(target.GetNamespace(), conn.Spec.EphemeralNamespacePrefix)
}

// connectionForInstance finds the one ArgoConnection serving an instance id.
// Exactly one must match: zero is an unknown instance, and more than one is
// overlapping specs an operator has to fix before a namespace is created under
// either one's prefix.
func (r *Runner) connectionForInstance(ctx context.Context, instanceID string) (*connectorv1alpha1.ArgoConnection, error) {
	var list connectorv1alpha1.ArgoConnectionList
	if err := r.Client.List(ctx, &list); err != nil {
		return nil, fmt.Errorf("list ArgoConnections: %w", err)
	}
	var matched []*connectorv1alpha1.ArgoConnection
	for i := range list.Items {
		conn := &list.Items[i]
		if instanceID == "" || conn.Spec.ArgoInstanceID == instanceID {
			matched = append(matched, conn)
		}
	}
	switch len(matched) {
	case 1:
		return matched[0], nil
	case 0:
		return nil, fmt.Errorf("no ArgoConnection for argo instance %q", instanceID)
	default:
		return nil, fmt.Errorf("argo instance %q matches %d ArgoConnections; name one instance per connection",
			instanceID, len(matched))
	}
}

// namespaceExpiry turns a relative TTL into the absolute deadline the sweep reads
// off the namespace. Zero means no deadline, which leaves the namespace to the
// explicit delete alone and so to a connector that might never come back; dagweave
// always sets one, and this is what happens if it ever stops.
func namespaceExpiry(ttlSeconds int64) time.Time {
	if ttlSeconds <= 0 {
		return time.Time{}
	}
	return time.Now().Add(time.Duration(ttlSeconds) * time.Second)
}
