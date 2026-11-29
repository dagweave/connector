package channel

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"google.golang.org/protobuf/types/known/timestamppb"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/features"
)

// Feature names the heartbeat reports beside the ArgoConnection toggles. Neither
// is a toggle: podEvents follows the status feature, whose Role carries the
// events grant, and archive follows the argo-server URL the operator set.
const (
	podEventsFeature = "podEvents"
	archiveFeature   = "archive"
)

const (
	// defaultArchiveLimit is what a command that names no limit gets.
	defaultArchiveLimit = 50
	// maxArchiveLimit bounds a reply that travels up the shared status stream.
	maxArchiveLimit = 200
)

// reportPodEvents answers GetPodEvents with the core/v1 Events of one pod. Like
// ListResources it is a read, so a refusal comes back as the result's error.
func (r *Runner) reportPodEvents(ctx context.Context, cmd *connectorv1.Command, g *connectorv1.GetPodEvents, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.PodEventsResult{}
	events, err := r.readPodEvents(ctx, g)
	if err != nil {
		log.Error(err, "get pod events failed", "commandID", cmd.GetCommandId())
		result.Error = err.Error()
	} else {
		result.Events = events
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), PodEventsResult: result})
}

func (r *Runner) readPodEvents(ctx context.Context, g *connectorv1.GetPodEvents) ([]*connectorv1.PodEvent, error) {
	ns, pod := g.GetTarget().GetNamespace(), g.GetPodName()
	if ns == "" || pod == "" {
		return nil, fmt.Errorf("pod events need a namespace and a pod name")
	}
	if r.Reader == nil || r.Executor == nil {
		return nil, fmt.Errorf("pod events are not available on this connector")
	}
	conn, err := r.Executor.ResolveConnection(ctx, g.GetTarget())
	if err != nil {
		return nil, err
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.Status) {
		return nil, fmt.Errorf("status feature disabled for namespace %q; refusing to read pod events", ns)
	}
	var list corev1.EventList
	err = r.Reader.List(ctx, &list, client.InNamespace(ns), client.MatchingFieldsSelector{
		Selector: fields.AndSelectors(
			fields.OneTermEqualSelector("involvedObject.kind", "Pod"),
			fields.OneTermEqualSelector("involvedObject.name", pod),
		),
	})
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	slices.SortFunc(list.Items, func(a, b corev1.Event) int {
		return eventTime(a).Compare(eventTime(b))
	})
	out := make([]*connectorv1.PodEvent, 0, len(list.Items))
	for _, e := range list.Items {
		first := e.FirstTimestamp
		if first.IsZero() {
			first = metav1.NewTime(eventTime(e))
		}
		out = append(out, &connectorv1.PodEvent{
			Type:      e.Type,
			Reason:    e.Reason,
			Message:   e.Message,
			Count:     max(e.Count, 1),
			FirstSeen: timestamppb.New(first.Time),
			LastSeen:  timestamppb.New(eventTime(e)),
		})
	}
	return out, nil
}

// eventTime is when the event last happened, whichever of the API's several time
// fields this event filled in.
func eventTime(e corev1.Event) time.Time {
	switch {
	case !e.LastTimestamp.IsZero():
		return e.LastTimestamp.Time
	case !e.EventTime.IsZero():
		return e.EventTime.Time
	case !e.FirstTimestamp.IsZero():
		return e.FirstTimestamp.Time
	}
	return e.CreationTimestamp.Time
}

// reportListArchived answers ListArchivedWorkflows from argo-server's archive.
func (r *Runner) reportListArchived(ctx context.Context, cmd *connectorv1.Command, l *connectorv1.ListArchivedWorkflows, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.ListArchivedWorkflowsResult{}
	wfs, err := r.readArchive(ctx, l)
	if err != nil {
		log.Error(err, "list archived workflows failed", "commandID", cmd.GetCommandId())
		result.Error = err.Error()
	} else {
		result.Workflows = wfs
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), ListArchivedWorkflowsResult: result})
}

func (r *Runner) readArchive(ctx context.Context, l *connectorv1.ListArchivedWorkflows) ([]*connectorv1.StatusUpdate, error) {
	if r.Archive == nil {
		return nil, fmt.Errorf("the archive is not enabled on this connector: set the argo-server URL")
	}
	ns := l.GetTarget().GetNamespace()
	var conns connectorv1alpha1.ArgoConnectionList
	if err := r.Client.List(ctx, &conns); err != nil {
		return nil, fmt.Errorf("list ArgoConnections: %w", err)
	}
	instance := l.GetTarget().GetArgoInstanceId()
	allowed := func(ns string) string {
		for i := range conns.Items {
			c := &conns.Items[i]
			if instance != "" && c.Spec.ArgoInstanceID != instance {
				continue
			}
			if !features.FromToggles(c.Spec.Features).Enabled(features.Status) {
				continue
			}
			if len(c.Spec.Namespaces) == 0 || slices.Contains(c.Spec.Namespaces, ns) {
				return c.Spec.ArgoInstanceID
			}
		}
		return ""
	}
	if ns != "" && allowed(ns) == "" {
		return nil, fmt.Errorf("namespace %q is not served with the status feature on; refusing to read its archive", ns)
	}
	limit := int(l.GetLimit())
	if limit <= 0 {
		limit = defaultArchiveLimit
	}
	limit = min(limit, maxArchiveLimit)
	updates, err := r.Archive.ListArchived(ctx, ns, l.GetNamePrefix(), limit)
	if err != nil {
		return nil, err
	}
	out := make([]*connectorv1.StatusUpdate, 0, len(updates))
	for _, u := range updates {
		id := allowed(u.GetWorkflowRef().GetNamespace())
		if id == "" {
			continue
		}
		u.WorkflowRef.ArgoInstanceId = id
		out = append(out, u)
	}
	return out, nil
}
