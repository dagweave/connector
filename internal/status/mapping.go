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

package status

import (
	"context"
	"slices"
	"strconv"
	"strings"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	metricsv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// WorkflowPodLabel is on every pod Argo makes for a workflow, naming it.
const WorkflowPodLabel = "workflows.argoproj.io/workflow"

// Argo stamps the pod backing a node with the workflow name (as a label) and the
// node id (as an annotation), which together key a pod back to its NodeStatus.
const (
	labelWorkflow     = WorkflowPodLabel
	annotationNodeID  = "workflows.argoproj.io/node-id"
	mainContainerName = "main"
	// Stamped on the Workflow by the controller once its span context is live.
	annotationTraceID = "workflows.argoproj.io/trace-id"
)

// mapPhase maps an Argo phase string onto the connector's WorkflowPhase enum.
//
// It is shared by workflow-level and node-level mapping because wfv1.WorkflowPhase
// and wfv1.NodePhase are both string types whose values coincide for the phases
// the connector reports (Pending/Running/Succeeded/Failed/Error). Node-only
// phases (Skipped/Omitted) and the empty/unknown phase fall through to
// UNSPECIFIED so dagweave is never told a run reached a phase it did not.
func mapPhase(phase string) connectorv1.WorkflowPhase {
	switch phase {
	case string(wfv1.WorkflowPending):
		return connectorv1.WorkflowPhase_WORKFLOW_PHASE_PENDING
	case string(wfv1.WorkflowRunning):
		return connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING
	case string(wfv1.WorkflowSucceeded):
		return connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED
	case string(wfv1.WorkflowFailed):
		return connectorv1.WorkflowPhase_WORKFLOW_PHASE_FAILED
	case string(wfv1.WorkflowError):
		return connectorv1.WorkflowPhase_WORKFLOW_PHASE_ERROR
	default:
		return connectorv1.WorkflowPhase_WORKFLOW_PHASE_UNSPECIFIED
	}
}

// toTimestamp converts an Argo metav1.Time to a protobuf timestamp, returning
// nil for the zero time so unset started/finished times stay unset on the wire.
func toTimestamp(t metav1.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t.Time)
}

// mapNodes turns Argo's node map into the connector's compact NodeStatus slice,
// sorted by node id so the reported order is deterministic (Argo stores nodes in
// a map with no stable iteration order).
// nodes is separate from wf because offloaded ones are not on the workflow.
// resources maps Argo node id -> the node's pod-spec resources; nil (or a missing
// key) leaves NodeStatus.resources unset, which is correct for non-pod nodes.
// pods is the same shape for the pod's own timestamps, and a missing key
// leaves the caller with wall clock rather than an invented split.
// segments is the OTLP receiver, or nil when it is not running; a node it has
// measured nothing for carries no breakdown rather than one made of zeroes.
func mapNodes(wf *wfv1.Workflow, nodes wfv1.Nodes, resources map[string]*connectorv1.NodeResources, pods map[string]*podTimes, segments SegmentSource) []*connectorv1.NodeStatus {
	if len(nodes) == 0 {
		return nil
	}
	ids := make([]string, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	holders := lockHolders(wf.Status.Synchronization)
	out := make([]*connectorv1.NodeStatus, 0, len(ids))
	for _, id := range ids {
		n := nodes[id]
		name := n.DisplayName
		if name == "" {
			name = n.Name
		}
		var segs *connectorv1.NodeSegments
		if segments != nil {
			segs = segments.Segments(n.ID)
		}
		pt := pods[id]
		out = append(out, &connectorv1.NodeStatus{
			Id:         n.ID,
			Name:       name,
			Phase:      mapPhase(string(n.Phase)),
			Message:    n.Message,
			Resources:  resources[n.ID],
			StartedAt:  toTimestamp(n.StartedAt),
			FinishedAt: toTimestamp(n.FinishedAt),
			Wait:       nodeWait(n, holders, wf.Namespace),

			ContainerStartedAt: pt.containerStart(),
			PodCreatedAt:       pt.createdAt(),
			PodScheduledAt:     pt.scheduledAt(),
			Segments:           segs,
			ExitCode:           exitCode(n),
			HasPod:             hasPod(n),

			Children:     n.Children,
			ParentId:     n.BoundaryID,
			NodeType:     string(n.Type),
			TemplateName: n.TemplateName,
			TemplateRef:  templateRef(n.TemplateRef),

			SuspendDuration: suspendDuration(wf, nodes, n),
		})
	}
	return out
}

// suspendDuration is the duration a Suspend node's template declares, as
// written, or nil when it declares none or the template cannot be found.
func suspendDuration(wf *wfv1.Workflow, nodes wfv1.Nodes, n wfv1.NodeStatus) *string {
	if n.Type != wfv1.NodeTypeSuspend {
		return nil
	}
	t := nodeTemplate(wf, nodes, n)
	if t == nil || t.Suspend == nil || t.Suspend.Duration == "" {
		return nil
	}
	return &t.Suspend.Duration
}

// nodeTemplate reads the template a node ran off the workflow. Argo's lookup is
// by template name, which an inline template has none of, so that one is read
// off the step or task in the enclosing template.
func nodeTemplate(wf *wfv1.Workflow, nodes wfv1.Nodes, n wfv1.NodeStatus) *wfv1.Template {
	if t := wf.GetTemplateFromSnapshot(wf.GetNodeTemplateKey(&n)); t != nil {
		return t
	}
	boundary, ok := nodes[n.BoundaryID]
	if !ok {
		return nil
	}
	parent := nodeTemplate(wf, nodes, boundary)
	if parent == nil {
		return nil
	}
	// Argo names the node "<parent>[0].<step>" or "<parent>.<task>", and loops and
	// retries add "(...)". The display name won't do: a template can set its own.
	name, _, _ := strings.Cut(strings.TrimPrefix(n.Name, boundary.Name), "(")
	_, name, _ = strings.Cut(name, ".")
	for _, group := range parent.Steps {
		for _, step := range group.Steps {
			if step.Name == name {
				return step.Inline
			}
		}
	}
	if parent.DAG != nil {
		for _, task := range parent.DAG.Tasks {
			if task.Name == name {
				return task.Inline
			}
		}
	}
	return nil
}

func templateRef(r *wfv1.TemplateRef) *connectorv1.NodeTemplateRef {
	if r == nil {
		return nil
	}
	return &connectorv1.NodeTemplateRef{Name: r.Name, Template: r.Template, ClusterScope: r.ClusterScope}
}

// hasPod says whether Argo ran a pod for this node. A cache hit is a Pod node
// that Argo answered from the memo, so nothing was scheduled for it.
func hasPod(n wfv1.NodeStatus) *bool {
	has := n.Type == wfv1.NodeTypePod && (n.MemoizationStatus == nil || !n.MemoizationStatus.Hit)
	return &has
}

// podTimes is what one pod says about when it was created, placed and started.
// Any of the three can be nil, and a nil *podTimes reads as all three nil.
type podTimes struct {
	created, scheduled, started *timestamppb.Timestamp
}

func (p *podTimes) createdAt() *timestamppb.Timestamp {
	if p == nil {
		return nil
	}
	return p.created
}

func (p *podTimes) scheduledAt() *timestamppb.Timestamp {
	if p == nil {
		return nil
	}
	return p.scheduled
}

func (p *podTimes) containerStart() *timestamppb.Timestamp {
	if p == nil {
		return nil
	}
	return p.started
}

// readPodTimes reads all three off a pod, or nil when it says none of them.
func readPodTimes(pod *corev1.Pod) *podTimes {
	pt := &podTimes{started: mainContainerStart(pod)}
	if !pod.CreationTimestamp.IsZero() {
		pt.created = timestamppb.New(pod.CreationTimestamp.Time)
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue && !c.LastTransitionTime.IsZero() {
			pt.scheduled = timestamppb.New(c.LastTransitionTime.Time)
		}
	}
	if pt.created == nil && pt.scheduled == nil && pt.started == nil {
		return nil
	}
	return pt
}

// exitCode reads Argo's own per-node exit code. Unparseable or absent reports
// nothing rather than 0, which is a code a process can return.
func exitCode(n wfv1.NodeStatus) *int32 {
	if n.Outputs == nil || n.Outputs.ExitCode == nil {
		return nil
	}
	code, err := strconv.ParseInt(*n.Outputs.ExitCode, 10, 32)
	if err != nil {
		return nil
	}
	out := int32(code)
	return &out
}

// lockHolder is what the workflow's synchronization status knows about one lock
// it is queued behind: whether the lock is a mutex or a semaphore, and who has
// it. Argo records the holders but never the order of the queue, so a caller
// can name the holder and nothing more.
type lockHolder struct {
	kind   connectorv1.NodeWaitKind
	holder string
}

// lockHolders indexes the workflow's waiting locks by Argo's lock key, the same
// key a node's SynchronizationStatus.Waiting carries, so the two join.
func lockHolders(sync *wfv1.SynchronizationStatus) map[string]lockHolder {
	if sync == nil {
		return nil
	}
	out := map[string]lockHolder{}
	if sync.Mutex != nil {
		for _, w := range sync.Mutex.Waiting {
			out[w.Mutex] = lockHolder{kind: connectorv1.NodeWaitKind_NODE_WAIT_KIND_MUTEX, holder: holderWorkflow(w.Holder)}
		}
	}
	if sync.Semaphore != nil {
		for _, w := range sync.Semaphore.Waiting {
			// Holders is every current holder, not a queue; the first is enough to name.
			h := ""
			if len(w.Holders) > 0 {
				h = holderWorkflow(w.Holders[0])
			}
			out[w.Semaphore] = lockHolder{kind: connectorv1.NodeWaitKind_NODE_WAIT_KIND_SEMAPHORE, holder: h}
		}
	}
	return out
}

// holderWorkflow pulls the workflow name out of an Argo holder key, which is
// "namespace/workflow/node" or the older "workflow/node". Anything else is
// returned whole rather than guessed at.
func holderWorkflow(key string) string {
	switch parts := strings.Split(key, "/"); len(parts) {
	case 3:
		return parts[1]
	case 2:
		return parts[0]
	default:
		return key
	}
}

// nodeWait reports why a pending node has not started. A lock wait is named
// from the lock key Argo puts on the node, joined to the workflow's own
// synchronization status for the holder. Everything else is read off the
// message Argo already copied from the pod, so no pod read is needed.
//
// dagweave also counts the runs holding an UNSCHEDULABLE node to tell how loaded
// a cluster is, and has no other source for it. Dropping the kind or narrowing
// the prefix match below removes that load signal silently.
func nodeWait(n wfv1.NodeStatus, holders map[string]lockHolder, wfNamespace string) *connectorv1.NodeWait {
	if n.Phase != wfv1.NodePending {
		return nil
	}
	if n.SynchronizationStatus != nil && n.SynchronizationStatus.Waiting != "" {
		key := n.SynchronizationStatus.Waiting
		h := holders[key]
		kind := h.kind
		if kind == connectorv1.NodeWaitKind_NODE_WAIT_KIND_UNSPECIFIED {
			kind = lockKindFromKey(key)
		}
		return &connectorv1.NodeWait{Kind: kind, Lock: lockDisplayName(key, wfNamespace), Holder: h.holder}
	}
	// Argo copies the scheduler's PodScheduled condition here verbatim.
	if strings.HasPrefix(n.Message, string(corev1.PodReasonUnschedulable)) {
		return &connectorv1.NodeWait{Kind: connectorv1.NodeWaitKind_NODE_WAIT_KIND_UNSCHEDULABLE}
	}
	return nil
}

// lockKindFromKey reads mutex-or-semaphore off the lock key itself, for the gap
// where a node names a lock the workflow status has not listed yet. Argo keys a
// configmap-backed semaphore by ConfigMap and everything else by lock kind.
func lockKindFromKey(key string) connectorv1.NodeWaitKind {
	if parts := strings.Split(key, "/"); len(parts) > 1 && parts[1] == "ConfigMap" {
		return connectorv1.NodeWaitKind_NODE_WAIT_KIND_SEMAPHORE
	}
	return connectorv1.NodeWaitKind_NODE_WAIT_KIND_MUTEX
}

// lockDisplayName turns Argo's "namespace/Kind/name[/key]" lock key into the
// name a person would recognise, keeping the namespace only when the lock lives
// outside the workflow's own.
func lockDisplayName(key, wfNamespace string) string {
	parts := strings.Split(key, "/")
	if len(parts) < 3 {
		return key
	}
	name := strings.Join(parts[2:], "/")
	if parts[0] != wfNamespace {
		return parts[0] + "/" + name
	}
	return name
}

// Feature "status": read the pods behind a workflow's nodes for their requests, limits and container starts. They come from an informer over the pods Argo labelled with a workflow, in the served namespaces only (cmd/main.go), so list and watch. internal/channel/clusterversion.go lists the same grant uncached for the Argo version, under the same feature gate. Nothing names a pod, so no get.

// +kubebuilder:rbac:groups="",resources=pods,verbs=list;watch

// PodCache caches the pods Argo made for a workflow, cut down to what the
// status reconcile reads, in the served namespaces or everywhere when none are
// named. Each namespace's informer starts on the first status read there, so a
// namespace whose connection has status off, and so has no pods grant, never
// gets one.
func PodCache(namespaces map[string]cache.Config) cache.ByObject {
	req, err := labels.NewRequirement(WorkflowPodLabel, selection.Exists, nil)
	if err != nil {
		panic(err)
	}
	return cache.ByObject{Namespaces: namespaces, Label: labels.NewSelector().Add(*req), Transform: SlimPod}
}

// WorkflowCache caches finished Workflows cut down to what the watch keeps in
// memory: the key, the resourceVersion and the phase and finish time that
// decide whether a reconcile has anything to report. The reconcile fetches a
// finished Workflow it has to map whole, through the uncached reader. A
// retained Workflow runs to about 83 KB with its nodes and stored templates;
// cut down it is about a kilobyte.
// Workflows still running stay whole: there are few, and the 30 second
// requeue that samples their usage then costs the API server nothing.
func WorkflowCache(namespaces map[string]cache.Config) cache.ByObject {
	return cache.ByObject{Namespaces: namespaces, Transform: SlimWorkflow}
}

// SlimWorkflow is the Workflow informer's transform. A finished Workflow keeps
// what reconcileWorkflow and resync read before they fetch it: name, namespace,
// UID, resourceVersion, phase and finish time. Any other Workflow passes whole.
func SlimWorkflow(obj any) (any, error) {
	wf, ok := obj.(*wfv1.Workflow)
	if !ok || !wf.Status.Phase.Completed() {
		return obj, nil
	}
	return &wfv1.Workflow{
		TypeMeta: wf.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:            wf.Name,
			Namespace:       wf.Namespace,
			UID:             wf.UID,
			ResourceVersion: wf.ResourceVersion,
		},
		Status: wfv1.WorkflowStatus{Phase: wf.Status.Phase, FinishedAt: wf.Status.FinishedAt},
	}, nil
}

// SlimPod is the pod informer's transform. It keeps only what
// podResourcesForWorkflow reads, so caching every Argo pod in a busy namespace
// costs a few hundred bytes a pod rather than the whole spec.
func SlimPod(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	slim := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              pod.Name,
			Namespace:         pod.Namespace,
			UID:               pod.UID,
			ResourceVersion:   pod.ResourceVersion,
			CreationTimestamp: pod.CreationTimestamp,
			Labels:            map[string]string{labelWorkflow: pod.Labels[labelWorkflow]},
			Annotations:       map[string]string{annotationNodeID: pod.Annotations[annotationNodeID]},
		},
		Status: corev1.PodStatus{Phase: pod.Status.Phase, StartTime: pod.Status.StartTime},
	}
	for _, c := range pod.Spec.Containers {
		if c.Name == mainContainerName {
			slim.Spec.Containers = []corev1.Container{{Name: c.Name, Resources: c.Resources}}
		}
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled {
			slim.Status.Conditions = append(slim.Status.Conditions, corev1.PodCondition{Type: c.Type, Status: c.Status, LastTransitionTime: c.LastTransitionTime})
		}
	}
	for _, c := range pod.Status.ContainerStatuses {
		if c.Name == mainContainerName {
			slim.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: c.Name, State: c.State}}
		}
	}
	return slim, nil
}

// podResourcesForWorkflow reads the pods backing a workflow's nodes and returns
// (1) each pod's main-container requests/limits keyed by Argo node id, (2) a
// pod name -> node id index used to overlay actual usage from metrics-server
// (PodMetrics is keyed by pod name, not node id, and does not carry Argo's
// node-id annotation), and (3) each pod's creation, scheduling and main-container
// start, keyed by node id, which is what tells queue time from run time.
// Production passes the cached client, so this costs no API call: a reconnect
// re-reports every workflow, and a list per workflow per reconnect would dominate
// a cluster's API traffic. A nil reader or a list error yields nil maps, so all
// three are best-effort and never stall status.
func podResourcesForWorkflow(ctx context.Context, r client.Reader, namespace, workflowName string) (map[string]*connectorv1.NodeResources, map[string]string, map[string]*podTimes) {
	if r == nil || workflowName == "" {
		return nil, nil, nil
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods,
		client.InNamespace(namespace),
		client.MatchingLabels{labelWorkflow: workflowName},
	); err != nil {
		return nil, nil, nil
	}
	resources := make(map[string]*connectorv1.NodeResources, len(pods.Items))
	podNodeIDs := make(map[string]string, len(pods.Items))
	starts := make(map[string]*podTimes, len(pods.Items))
	for i := range pods.Items {
		pod := &pods.Items[i]
		nodeID := pod.Annotations[annotationNodeID]
		if nodeID == "" {
			continue
		}
		podNodeIDs[pod.Name] = nodeID
		if res := mainContainerResources(pod); res != nil {
			resources[nodeID] = res
		}
		if pt := readPodTimes(pod); pt != nil {
			starts[nodeID] = pt
		}
	}
	if len(resources) == 0 {
		resources = nil
	}
	if len(podNodeIDs) == 0 {
		podNodeIDs = nil
	}
	if len(starts) == 0 {
		starts = nil
	}
	return resources, podNodeIDs, starts
}

// Feature "status": PodMetrics is an aggregated API, so it needs its own grant rather than riding on core pods. applyPodUsage Gets one pod at a time, so get is the whole verb set.

// +kubebuilder:rbac:groups=metrics.k8s.io,resources=pods,verbs=get

// applyPodUsage overlays each pod's actual resource usage onto
// the per-node resources map, reading live PodMetrics from metrics-server.
// PodMetrics only exists while a pod is alive and after metrics-server has
// sampled it (~15s cadence), so this is best-effort last-observed-while-running:
// a Get miss (pod gone / not yet sampled) leaves that node's usage unset.
// It never errors: usage is additive to the always-available requests/limits.
// The map is created on demand so a node that declared no requests/limits can
// still carry usage. Returns the (possibly newly-created) map.
func applyPodUsage(
	ctx context.Context,
	mc metricsclient.Interface,
	namespace string,
	resources map[string]*connectorv1.NodeResources,
	podNodeIDs map[string]string,
) map[string]*connectorv1.NodeResources {
	if mc == nil || len(podNodeIDs) == 0 {
		return resources
	}
	now := timestamppb.Now()
	for podName, nodeID := range podNodeIDs {
		pm, err := mc.MetricsV1beta1().PodMetricses(namespace).Get(ctx, podName, metav1.GetOptions{})
		if err != nil {
			continue // pod gone or not sampled yet; leave usage unset
		}
		usage := mainContainerUsage(pm)
		if usage == nil {
			continue
		}
		if resources == nil {
			resources = map[string]*connectorv1.NodeResources{}
		}
		nr := resources[nodeID]
		if nr == nil {
			nr = &connectorv1.NodeResources{}
			resources[nodeID] = nr
		}
		nr.Usage = usage
		nr.UsageObservedAt = now
	}
	return resources
}

// mainContainerUsage reads the Argo "main" container's observed usage from a
// PodMetrics, matching the same container mainContainerResources reports so
// requested and actual line up. Returns nil when the main container is absent or
// reports neither cpu nor memory.
func mainContainerUsage(pm *metricsv1beta1.PodMetrics) *connectorv1.ResourceQuantities {
	for i := range pm.Containers {
		c := &pm.Containers[i]
		if c.Name != mainContainerName {
			continue
		}
		return resourceQuantities(c.Usage)
	}
	return nil
}

// maxQuantities takes cpu and memory each at the larger of a and b. A value that
// does not parse loses to one that does.
func maxQuantities(a, b *connectorv1.ResourceQuantities) *connectorv1.ResourceQuantities {
	larger := func(x, y string) string {
		qx, errX := resource.ParseQuantity(x)
		qy, errY := resource.ParseQuantity(y)
		if errX != nil || (errY == nil && qy.Cmp(qx) > 0) {
			return y
		}
		return x
	}
	return &connectorv1.ResourceQuantities{
		Cpu:    larger(a.GetCpu(), b.GetCpu()),
		Memory: larger(a.GetMemory(), b.GetMemory()),
	}
}

// mainContainerResources reads the Argo "main" container's requests/limits from a
// pod spec. Whatever else the layout schedules around it, reporting the main
// container matches the log view's default and gives one clean number per node.
// Returns nil when the main container declares neither requests nor limits.
func mainContainerResources(pod *corev1.Pod) *connectorv1.NodeResources {
	for i := range pod.Spec.Containers {
		c := &pod.Spec.Containers[i]
		if c.Name != mainContainerName {
			continue
		}
		requests := resourceQuantities(c.Resources.Requests)
		limits := resourceQuantities(c.Resources.Limits)
		if requests == nil && limits == nil {
			return nil
		}
		return &connectorv1.NodeResources{Requests: requests, Limits: limits}
	}
	return nil
}

// mainContainerStart reads when the Argo "main" container began, which the node's
// own StartedAt does not say: Argo starts that clock at node creation, so the gap
// between the two is time the pod spent queueing. A terminated container keeps
// reporting its start, so a finished step still splits. Falls back to the pod's
// StartTime (kubelet admitting the pod, so no later than the container's start).
// Returns nil when the pod is gone or never ran, and the caller then reports
// nothing rather than a start it guessed.
func mainContainerStart(pod *corev1.Pod) *timestamppb.Timestamp {
	for i := range pod.Status.ContainerStatuses {
		c := &pod.Status.ContainerStatuses[i]
		if c.Name != mainContainerName {
			continue
		}
		if c.State.Running != nil && !c.State.Running.StartedAt.IsZero() {
			return timestamppb.New(c.State.Running.StartedAt.Time)
		}
		if c.State.Terminated != nil && !c.State.Terminated.StartedAt.IsZero() {
			return timestamppb.New(c.State.Terminated.StartedAt.Time)
		}
		break
	}
	if pod.Status.StartTime != nil && !pod.Status.StartTime.IsZero() {
		return timestamppb.New(pod.Status.StartTime.Time)
	}
	return nil
}

// resourceQuantities maps a k8s ResourceList's cpu/memory onto the wire message
// using each quantity's canonical string (e.g. "100m", "128Mi"). Returns nil when
// neither is set so the wire stays sparse.
func resourceQuantities(list corev1.ResourceList) *connectorv1.ResourceQuantities {
	q := &connectorv1.ResourceQuantities{}
	if v, ok := list[corev1.ResourceCPU]; ok {
		q.Cpu = v.String()
	}
	if v, ok := list[corev1.ResourceMemory]; ok {
		q.Memory = v.String()
	}
	if q.Cpu == "" && q.Memory == "" {
		return nil
	}
	return q
}

// ArchivedStatusUpdate maps a workflow read out of Argo's archive onto the same
// StatusUpdate the live watch sends, minus what only a live pod can tell: usage
// and start times.
func ArchivedStatusUpdate(wf *wfv1.Workflow, argoInstanceID string) *connectorv1.StatusUpdate {
	return workflowToStatusUpdate(wf, argoInstanceID, nil, nil, nil)
}

// workflowToStatusUpdate maps an Argo Workflow onto a StatusUpdate. The nodes it
// carries are whatever is inline on the object; offloaded node status is merged
// in by the caller (see Watcher.readOffload) because that needs a DB round-trip.
func workflowToStatusUpdate(wf *wfv1.Workflow, argoInstanceID string, resources map[string]*connectorv1.NodeResources, pods map[string]*podTimes, segments SegmentSource) *connectorv1.StatusUpdate {
	return &connectorv1.StatusUpdate{
		WorkflowRef: &connectorv1.WorkflowRef{
			Namespace:      wf.Namespace,
			Name:           wf.Name,
			Uid:            string(wf.UID),
			ArgoInstanceId: argoInstanceID,
		},
		Phase:             mapPhase(string(wf.Status.Phase)),
		Message:           wf.Status.Message,
		StartedAt:         toTimestamp(wf.Status.StartedAt),
		FinishedAt:        toTimestamp(wf.Status.FinishedAt),
		Progress:          string(wf.Status.Progress),
		Nodes:             mapNodes(wf, wf.Status.Nodes, resources, pods, segments),
		TraceId:           wf.Annotations[annotationTraceID],
		ParentWorkflowUid: parentWorkflowUID(wf),
	}
}

// parentWorkflowUID is the uid of the Workflow that owns wf, which is how Argo
// records a Workflow a resource step created with setOwnerReference.
func parentWorkflowUID(wf *wfv1.Workflow) string {
	for _, ref := range wf.OwnerReferences {
		if ref.Kind == "Workflow" && strings.HasPrefix(ref.APIVersion, "argoproj.io/") {
			return string(ref.UID)
		}
	}
	return ""
}
