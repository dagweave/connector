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
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

func TestMapPhase(t *testing.T) {
	cases := map[string]connectorv1.WorkflowPhase{
		string(wfv1.WorkflowPending):   connectorv1.WorkflowPhase_WORKFLOW_PHASE_PENDING,
		string(wfv1.WorkflowRunning):   connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING,
		string(wfv1.WorkflowSucceeded): connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED,
		string(wfv1.WorkflowFailed):    connectorv1.WorkflowPhase_WORKFLOW_PHASE_FAILED,
		string(wfv1.WorkflowError):     connectorv1.WorkflowPhase_WORKFLOW_PHASE_ERROR,
		string(wfv1.NodeSkipped):       connectorv1.WorkflowPhase_WORKFLOW_PHASE_UNSPECIFIED,
		"":                             connectorv1.WorkflowPhase_WORKFLOW_PHASE_UNSPECIFIED,
	}
	for in, want := range cases {
		if got := mapPhase(in); got != want {
			t.Errorf("mapPhase(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestWorkflowToStatusUpdate(t *testing.T) {
	started := metav1.NewTime(time.Unix(1700000000, 0))
	finished := metav1.NewTime(time.Unix(1700000600, 0))
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "wf-1", UID: "uid-1"},
		Status: wfv1.WorkflowStatus{
			Phase:      wfv1.WorkflowRunning,
			Message:    "running",
			Progress:   wfv1.Progress("1/2"),
			StartedAt:  started,
			FinishedAt: finished,
			Nodes: wfv1.Nodes{
				"b": {ID: "b", Name: "wf.step-b", DisplayName: "step-b", Phase: wfv1.NodeRunning, StartedAt: started},
				"a": {ID: "a", Name: "wf", Phase: wfv1.NodeSucceeded, Message: "ok", StartedAt: started, FinishedAt: finished},
			},
		},
	}

	su := workflowToStatusUpdate(wf, "argo-a", nil, nil, nil)

	if su.GetPhase() != connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING {
		t.Errorf("phase = %v", su.GetPhase())
	}
	if su.GetProgress() != "1/2" || su.GetMessage() != "running" {
		t.Errorf("progress/message = %q/%q", su.GetProgress(), su.GetMessage())
	}
	ref := su.GetWorkflowRef()
	if ref.GetNamespace() != "ns-a" || ref.GetName() != "wf-1" || ref.GetUid() != "uid-1" || ref.GetArgoInstanceId() != "argo-a" {
		t.Errorf("workflowRef = %+v", ref)
	}
	if su.GetStartedAt().GetSeconds() != 1700000000 || su.GetFinishedAt().GetSeconds() != 1700000600 {
		t.Errorf("timestamps = %v / %v", su.GetStartedAt(), su.GetFinishedAt())
	}
	// Nodes are sorted by id: "a" then "b"; DisplayName wins over Name when set.
	if len(su.GetNodes()) != 2 {
		t.Fatalf("nodes = %d, want 2", len(su.GetNodes()))
	}
	if su.GetNodes()[0].GetId() != "a" || su.GetNodes()[0].GetName() != "wf" {
		t.Errorf("node[0] = %+v", su.GetNodes()[0])
	}
	// Per-node timestamps: node "a" carries both; a running node reports
	// started_at only (finished_at stays nil).
	if su.GetNodes()[0].GetStartedAt().GetSeconds() != 1700000000 ||
		su.GetNodes()[0].GetFinishedAt().GetSeconds() != 1700000600 {
		t.Errorf("node[0] timestamps = %v / %v", su.GetNodes()[0].GetStartedAt(), su.GetNodes()[0].GetFinishedAt())
	}
	if su.GetNodes()[1].GetId() != "b" || su.GetNodes()[1].GetName() != "step-b" ||
		su.GetNodes()[1].GetPhase() != connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING {
		t.Errorf("node[1] = %+v", su.GetNodes()[1])
	}
	if su.GetNodes()[1].GetStartedAt().GetSeconds() != 1700000000 || su.GetNodes()[1].GetFinishedAt() != nil {
		t.Errorf("node[1] timestamps = %v / %v", su.GetNodes()[1].GetStartedAt(), su.GetNodes()[1].GetFinishedAt())
	}
}

func TestWorkflowToStatusUpdateUnsetTimestamps(t *testing.T) {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "wf", UID: "u"},
		Status:     wfv1.WorkflowStatus{Phase: wfv1.WorkflowPending},
	}
	su := workflowToStatusUpdate(wf, "argo", nil, nil, nil)
	if su.GetStartedAt() != nil || su.GetFinishedAt() != nil {
		t.Errorf("zero times should map to nil, got %v / %v", su.GetStartedAt(), su.GetFinishedAt())
	}
	if len(su.GetNodes()) != 0 {
		t.Errorf("no nodes expected, got %d", len(su.GetNodes()))
	}
	if su.GetTraceId() != "" {
		t.Errorf("a workflow with no trace-id annotation reported trace id %q", su.GetTraceId())
	}
}

// The annotation is the only place Argo leaves the workflow's trace id, and
// without it dagweave can only link to a search.
func TestWorkflowToStatusUpdateCarriesTheTraceID(t *testing.T) {
	wf := &wfv1.Workflow{ObjectMeta: metav1.ObjectMeta{
		Namespace: "argo", Name: "ci-env-snapshot-light-dev-1790241300", UID: "u",
		Annotations: map[string]string{"workflows.argoproj.io/trace-id": "4bf92f3577b34da6a3ce929d0e0e4736"},
	}}
	if got := workflowToStatusUpdate(wf, "local", nil, nil, nil).GetTraceId(); got != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("trace id = %q, want the annotation's value", got)
	}
}

// A resource step that creates a Workflow with setOwnerReference leaves the
// parent's uid on the child, and that is the only link Argo records.
func TestWorkflowToStatusUpdateNamesTheOwningWorkflow(t *testing.T) {
	wf := &wfv1.Workflow{ObjectMeta: metav1.ObjectMeta{
		Namespace: "argo", Name: "child-a", UID: "c",
		OwnerReferences: []metav1.OwnerReference{
			{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "cm"},
			{APIVersion: "argoproj.io/v1alpha1", Kind: "Workflow", Name: "parent", UID: "p"},
		},
	}}
	if got := workflowToStatusUpdate(wf, "local", nil, nil, nil).GetParentWorkflowUid(); got != "p" {
		t.Errorf("parent workflow uid = %q, want p", got)
	}
	wf.OwnerReferences = wf.OwnerReferences[:1]
	if got := workflowToStatusUpdate(wf, "local", nil, nil, nil).GetParentWorkflowUid(); got != "" {
		t.Errorf("a workflow no Workflow owns reported parent %q", got)
	}
}

// TestNodeWaitNamesTheLockAndItsHolder covers the half of "why is this run not
// moving" that Argo only tells us on the Workflow: a node names the lock key it
// is queued behind, and the workflow's synchronization status is the only place
// the current holder appears. The two join on that key.
func TestNodeWaitNamesTheLockAndItsHolder(t *testing.T) {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "score-daily", UID: "u"},
		Status: wfv1.WorkflowStatus{
			Phase: wfv1.WorkflowRunning,
			Synchronization: &wfv1.SynchronizationStatus{
				Mutex: &wfv1.MutexStatus{Waiting: []wfv1.MutexHolding{
					{Mutex: "ns-a/Mutex/deploy-lock", Holder: "ns-a/release-prod/release-prod-abc"},
				}},
				Semaphore: &wfv1.SemaphoreStatus{Waiting: []wfv1.SemaphoreHolding{
					{Semaphore: "ns-a/ConfigMap/build-locks/gpu", Holders: []string{"ns-a/train-model/train-xyz", "ns-a/other/other-1"}},
				}},
			},
			Nodes: wfv1.Nodes{
				"a": {ID: "a", Name: "deploy", Phase: wfv1.NodePending,
					SynchronizationStatus: &wfv1.NodeSynchronizationStatus{Waiting: "ns-a/Mutex/deploy-lock"}},
				"b": {ID: "b", Name: "train", Phase: wfv1.NodePending,
					SynchronizationStatus: &wfv1.NodeSynchronizationStatus{Waiting: "ns-a/ConfigMap/build-locks/gpu"}},
			},
		},
	}

	nodes := workflowToStatusUpdate(wf, "argo", nil, nil, nil).GetNodes()
	if len(nodes) != 2 {
		t.Fatalf("nodes = %d, want 2", len(nodes))
	}

	mutex := nodes[0].GetWait()
	if mutex.GetKind() != connectorv1.NodeWaitKind_NODE_WAIT_KIND_MUTEX {
		t.Errorf("mutex kind = %v", mutex.GetKind())
	}
	if mutex.GetLock() != "deploy-lock" {
		t.Errorf("mutex lock = %q, want the bare name in the workflow's own namespace", mutex.GetLock())
	}
	// The holder key is namespace/workflow/node; only the workflow name is worth showing.
	if mutex.GetHolder() != "release-prod" {
		t.Errorf("mutex holder = %q, want release-prod", mutex.GetHolder())
	}

	sem := nodes[1].GetWait()
	if sem.GetKind() != connectorv1.NodeWaitKind_NODE_WAIT_KIND_SEMAPHORE {
		t.Errorf("semaphore kind = %v", sem.GetKind())
	}
	if sem.GetLock() != "build-locks/gpu" {
		t.Errorf("semaphore lock = %q", sem.GetLock())
	}
	if sem.GetHolder() != "train-model" {
		t.Errorf("semaphore holder = %q", sem.GetHolder())
	}
}

// TestNodeWaitCrossNamespaceLockKeepsItsNamespace guards the one case where the
// bare lock name would be ambiguous.
func TestNodeWaitCrossNamespaceLockKeepsItsNamespace(t *testing.T) {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "wf", UID: "u"},
		Status: wfv1.WorkflowStatus{
			Nodes: wfv1.Nodes{"a": {ID: "a", Phase: wfv1.NodePending,
				SynchronizationStatus: &wfv1.NodeSynchronizationStatus{Waiting: "other-ns/Mutex/deploy-lock"}}},
		},
	}
	got := workflowToStatusUpdate(wf, "argo", nil, nil, nil).GetNodes()[0].GetWait()
	if got.GetLock() != "other-ns/deploy-lock" {
		t.Errorf("lock = %q, want other-ns/deploy-lock", got.GetLock())
	}
	if got.GetKind() != connectorv1.NodeWaitKind_NODE_WAIT_KIND_MUTEX {
		t.Errorf("kind = %v, want mutex read off the key when the workflow lists no holder", got.GetKind())
	}
	if got.GetHolder() != "" {
		t.Errorf("holder = %q, want empty rather than invented", got.GetHolder())
	}
}

// TestNodeWaitUnschedulableComesFromArgosMessage proves the scheduling half
// needs no pod read: Argo already copies the PodScheduled condition onto the
// node, so classifying that message is the whole job.
func TestNodeWaitUnschedulableComesFromArgosMessage(t *testing.T) {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "wf", UID: "u"},
		Status: wfv1.WorkflowStatus{
			Nodes: wfv1.Nodes{
				"a": {ID: "a", Phase: wfv1.NodePending, Message: "Unschedulable: 0/9 nodes are available: 9 Insufficient nvidia.com/gpu."},
				"b": {ID: "b", Phase: wfv1.NodePending, Message: "ImagePullBackOff: failed to pull image"},
				"c": {ID: "c", Phase: wfv1.NodeRunning, Message: "Unschedulable: stale message on a node that moved"},
			},
		},
	}
	nodes := workflowToStatusUpdate(wf, "argo", nil, nil, nil).GetNodes()

	if got := nodes[0].GetWait(); got.GetKind() != connectorv1.NodeWaitKind_NODE_WAIT_KIND_UNSCHEDULABLE {
		t.Errorf("unschedulable kind = %v", got.GetKind())
	}
	if got := nodes[0].GetWait(); got.GetLock() != "" || got.GetHolder() != "" {
		t.Errorf("unschedulable carries no lock, got %+v", got)
	}
	// The scheduler's own sentence stays on message rather than being restated.
	if nodes[0].GetMessage() == "" {
		t.Error("scheduler message should survive alongside the wait")
	}
	if nodes[1].GetWait() != nil {
		t.Errorf("image pull is not a kind we claim to recognise, got %+v", nodes[1].GetWait())
	}
	if nodes[2].GetWait() != nil {
		t.Errorf("a running node is not waiting, got %+v", nodes[2].GetWait())
	}
}

// podWithMain builds an Argo-shaped pod whose main container is in the given state.
func podWithMain(nodeID string, state corev1.ContainerState, podStart *metav1.Time) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "pod-" + nodeID,
			Annotations: map[string]string{annotationNodeID: nodeID},
		},
		Status: corev1.PodStatus{
			StartTime:         podStart,
			ContainerStatuses: []corev1.ContainerStatus{{Name: mainContainerName, State: state}},
		},
	}
}

// TestMainContainerStartPrefersTheContainerOverThePod covers the read that makes
// queue time visible at all. Argo starts the node clock at node creation, so only
// the container's own start says when work began; the pod's StartTime is the
// fallback and is never used when the container reported for itself.
func TestMainContainerStartPrefersTheContainerOverThePod(t *testing.T) {
	container := metav1.NewTime(time.Date(2026, 7, 31, 10, 31, 0, 0, time.UTC))
	pod := metav1.NewTime(time.Date(2026, 7, 31, 10, 0, 0, 0, time.UTC))

	running := podWithMain("a", corev1.ContainerState{
		Running: &corev1.ContainerStateRunning{StartedAt: container},
	}, &pod)
	if got := mainContainerStart(running); got == nil || !got.AsTime().Equal(container.Time) {
		t.Errorf("running container start = %v, want %v", got, container.Time)
	}

	// A finished step still has to split, so terminated keeps reporting its start.
	terminated := podWithMain("b", corev1.ContainerState{
		Terminated: &corev1.ContainerStateTerminated{StartedAt: container},
	}, &pod)
	if got := mainContainerStart(terminated); got == nil || !got.AsTime().Equal(container.Time) {
		t.Errorf("terminated container start = %v, want %v", got, container.Time)
	}

	// Still waiting: no container start, so the pod's own admission time stands in.
	waiting := podWithMain("c", corev1.ContainerState{
		Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"},
	}, &pod)
	if got := mainContainerStart(waiting); got == nil || !got.AsTime().Equal(pod.Time) {
		t.Errorf("waiting container start = %v, want the pod StartTime %v", got, pod.Time)
	}
}

// TestMainContainerStartReportsNothingRatherThanGuessing is the degrade. Plenty
// of clusters garbage-collect pods, and a node with no measured container start
// must arrive unset so the timeline falls back to one wall-clock bar.
func TestMainContainerStartReportsNothingRatherThanGuessing(t *testing.T) {
	neverRan := podWithMain("a", corev1.ContainerState{
		Waiting: &corev1.ContainerStateWaiting{Reason: "Unschedulable"},
	}, nil)
	if got := mainContainerStart(neverRan); got != nil {
		t.Errorf("unscheduled pod = %v, want nil rather than an invented start", got)
	}

	// No main container at all, and no pod StartTime to fall back on.
	bare := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p"}}
	if got := mainContainerStart(bare); got != nil {
		t.Errorf("bare pod = %v, want nil", got)
	}

	// A zero timestamp is not a measurement either.
	zero := podWithMain("a", corev1.ContainerState{
		Running: &corev1.ContainerStateRunning{StartedAt: metav1.Time{}},
	}, nil)
	if got := mainContainerStart(zero); got != nil {
		t.Errorf("zero container start = %v, want nil", got)
	}
}

// TestWorkflowToStatusUpdateCarriesContainerStart proves the pod's start reaches
// the wire as its own field, beside the node's start rather than replacing it.
// Collapsing the two would erase the queue time the whole feature turns on.
func TestWorkflowToStatusUpdateCarriesContainerStart(t *testing.T) {
	nodeStart := metav1.NewTime(time.Date(2026, 7, 31, 10, 0, 0, 0, time.UTC))
	containerStart := time.Date(2026, 7, 31, 10, 31, 0, 0, time.UTC)
	finish := metav1.NewTime(containerStart.Add(106 * time.Second))

	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "wf", UID: "u"},
		Status: wfv1.WorkflowStatus{
			Nodes: wfv1.Nodes{
				"a": {ID: "a", Phase: wfv1.NodeSucceeded, StartedAt: nodeStart, FinishedAt: finish},
				"b": {ID: "b", Phase: wfv1.NodeSucceeded, StartedAt: nodeStart, FinishedAt: finish},
			},
		},
	}
	starts := map[string]*podTimes{"a": {started: timestamppb.New(containerStart)}}
	nodes := workflowToStatusUpdate(wf, "argo", nil, starts, nil).GetNodes()

	if got := nodes[0].GetContainerStartedAt(); got == nil || !got.AsTime().Equal(containerStart) {
		t.Fatalf("node a container start = %v, want %v", got, containerStart)
	}
	if got := nodes[0].GetStartedAt(); got == nil || !got.AsTime().Equal(nodeStart.Time) {
		t.Errorf("node a lost its own start: %v", got)
	}
	// 33m26s of wall clock, 31m of it queued.
	queue := nodes[0].GetContainerStartedAt().AsTime().Sub(nodes[0].GetStartedAt().AsTime())
	if queue != 31*time.Minute {
		t.Errorf("queue = %v, want 31m", queue)
	}
	// Node b had no pod read, so it must arrive unset, not zero.
	if got := nodes[1].GetContainerStartedAt(); got != nil {
		t.Errorf("node b = %v, want nil for a node whose pod we never read", got)
	}
}

// fakeSegments answers for the node ids it was given and nil for the rest, the
// way the real receiver behaves when only some nodes have been traced.
type fakeSegments map[string]*connectorv1.NodeSegments

func (f fakeSegments) Segments(nodeID string) *connectorv1.NodeSegments { return f[nodeID] }

// TestWorkflowToStatusUpdateCarriesSegments proves the OTLP receiver's durations
// reach the wire on the node they were measured for, and that a node the receiver
// never saw is left alone rather than given an empty breakdown.
func TestWorkflowToStatusUpdateCarriesSegments(t *testing.T) {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "wf", UID: "u"},
		Status: wfv1.WorkflowStatus{
			Nodes: wfv1.Nodes{
				"a": {ID: "a", Phase: wfv1.NodeSucceeded},
				"b": {ID: "b", Phase: wfv1.NodeSucceeded},
			},
		},
	}
	segs := fakeSegments{"a": {
		PodCreation:  durationpb.New(250 * time.Millisecond),
		ArtifactSave: durationpb.New(3 * time.Minute),
	}}
	nodes := workflowToStatusUpdate(wf, "argo", nil, nil, segs).GetNodes()

	got := nodes[0].GetSegments()
	if got == nil {
		t.Fatal("node a lost the segments the receiver measured for it")
	}
	if d := got.GetArtifactSave().AsDuration(); d != 3*time.Minute {
		t.Errorf("artifact save = %v, want 3m", d)
	}
	// Never measured, so it must stay absent; a zero would draw a segment.
	if got.GetArtifactLoad() != nil || got.GetLogSave() != nil {
		t.Errorf("node a gained a segment nobody measured: %+v", got)
	}
	if got := nodes[1].GetSegments(); got != nil {
		t.Errorf("node b = %+v, want nil for a node the receiver never saw", got)
	}
}

// TestWorkflowToStatusUpdateWithoutAReceiver is the default install: the feature
// is off, no source is wired in, and every node reports no breakdown at all.
func TestWorkflowToStatusUpdateWithoutAReceiver(t *testing.T) {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "wf", UID: "u"},
		Status: wfv1.WorkflowStatus{
			Nodes: wfv1.Nodes{"a": {ID: "a", Phase: wfv1.NodeSucceeded}},
		},
	}
	if got := workflowToStatusUpdate(wf, "argo", nil, nil, nil).GetNodes()[0].GetSegments(); got != nil {
		t.Errorf("segments = %+v with no receiver running, want nil", got)
	}
}

// TestHasPodIsFalseOnlyWhereNoPodRan pins the one case the run view may leave
// the wait blank for. Everything else ran a pod and has a wait to show.
func TestHasPodIsFalseOnlyWhereNoPodRan(t *testing.T) {
	cases := map[string]struct {
		node wfv1.NodeStatus
		want bool
	}{
		"pod":         {wfv1.NodeStatus{Type: wfv1.NodeTypePod}, true},
		"cache miss":  {wfv1.NodeStatus{Type: wfv1.NodeTypePod, MemoizationStatus: &wfv1.MemoizationStatus{Hit: false}}, true},
		"cache hit":   {wfv1.NodeStatus{Type: wfv1.NodeTypePod, MemoizationStatus: &wfv1.MemoizationStatus{Hit: true}}, false},
		"dag":         {wfv1.NodeStatus{Type: wfv1.NodeTypeDAG}, false},
		"steps":       {wfv1.NodeStatus{Type: wfv1.NodeTypeSteps}, false},
		"retry":       {wfv1.NodeStatus{Type: wfv1.NodeTypeRetry}, false},
		"suspend":     {wfv1.NodeStatus{Type: wfv1.NodeTypeSuspend}, false},
		"skipped":     {wfv1.NodeStatus{Type: wfv1.NodeTypeSkipped}, false},
		"task group":  {wfv1.NodeStatus{Type: wfv1.NodeTypeTaskGroup}, false},
		"step group":  {wfv1.NodeStatus{Type: wfv1.NodeTypeStepGroup}, false},
		"no type yet": {wfv1.NodeStatus{}, false},
	}
	for name, c := range cases {
		if got := hasPod(c.node); got == nil || *got != c.want {
			t.Errorf("%s: hasPod = %v, want %v", name, got, c.want)
		}
	}
}

func nodesByID(nodes []*connectorv1.NodeStatus) map[string]*connectorv1.NodeStatus {
	byID := make(map[string]*connectorv1.NodeStatus, len(nodes))
	for _, n := range nodes {
		byID[n.GetId()] = n
	}
	return byID
}

func TestDAGNodeCarriesItsShapeAndTemplateRef(t *testing.T) {
	nodes := wfv1.Nodes{
		"wf": {ID: "wf", Name: "wf", DisplayName: "wf", Type: wfv1.NodeTypeDAG, TemplateName: "main", Children: []string{"wf-1"}},
		"wf-1": {
			ID: "wf-1", Name: "wf.build", DisplayName: "build", Type: wfv1.NodeTypePod, BoundaryID: "wf",
			TemplateRef: &wfv1.TemplateRef{Name: "shared-build", Template: "compile", ClusterScope: true},
			Children:    []string{"wf-2"},
		},
		"wf-2": {ID: "wf-2", Name: "wf.test", DisplayName: "test", Type: wfv1.NodeTypePod, BoundaryID: "wf", TemplateName: "test"},
	}
	byID := nodesByID(mapNodes(&wfv1.Workflow{ObjectMeta: metav1.ObjectMeta{Namespace: "ns"}}, nodes, nil, nil, nil))

	root := byID["wf"]
	if root.GetParentId() != "" || root.GetNodeType() != "DAG" || root.GetTemplateName() != "main" || root.GetTemplateRef() != nil {
		t.Errorf("root = %+v", root)
	}
	if got := root.GetChildren(); len(got) != 1 || got[0] != "wf-1" {
		t.Errorf("root children = %v, want [wf-1]", got)
	}

	build := byID["wf-1"]
	if build.GetName() != "build" || build.GetParentId() != "wf" || build.GetNodeType() != "Pod" || build.GetTemplateName() != "" {
		t.Errorf("build = %+v", build)
	}
	if got := build.GetChildren(); len(got) != 1 || got[0] != "wf-2" {
		t.Errorf("build children = %v, want [wf-2]", got)
	}
	ref := build.GetTemplateRef()
	if ref.GetName() != "shared-build" || ref.GetTemplate() != "compile" || !ref.GetClusterScope() {
		t.Errorf("build template_ref = %+v", ref)
	}

	if test := byID["wf-2"]; test.GetTemplateRef() != nil || test.GetTemplateName() != "test" || len(test.GetChildren()) != 0 {
		t.Errorf("test = %+v", test)
	}
}

// The StepGroups order the steps, so they reach the app like any other node.
func TestStepsWorkflowKeepsItsStepGroups(t *testing.T) {
	nodes := wfv1.Nodes{
		"s":     {ID: "s", Name: "s", DisplayName: "s", Type: wfv1.NodeTypeSteps, TemplateName: "main", Children: []string{"s-g0"}},
		"s-g0":  {ID: "s-g0", Name: "s[0]", DisplayName: "[0]", Type: wfv1.NodeTypeStepGroup, BoundaryID: "s", TemplateName: "main", Children: []string{"s-hi"}},
		"s-hi":  {ID: "s-hi", Name: "s[0].hi", DisplayName: "hi", Type: wfv1.NodeTypePod, BoundaryID: "s", TemplateName: "echo", Children: []string{"s-g1"}},
		"s-g1":  {ID: "s-g1", Name: "s[1]", DisplayName: "[1]", Type: wfv1.NodeTypeStepGroup, BoundaryID: "s", TemplateName: "main", Children: []string{"s-bye"}},
		"s-bye": {ID: "s-bye", Name: "s[1].bye", DisplayName: "bye", Type: wfv1.NodeTypePod, BoundaryID: "s", TemplateName: "echo"},
	}
	out := mapNodes(&wfv1.Workflow{ObjectMeta: metav1.ObjectMeta{Namespace: "ns"}}, nodes, nil, nil, nil)
	if len(out) != len(nodes) {
		t.Fatalf("nodes = %d, want %d", len(out), len(nodes))
	}
	byID := nodesByID(out)

	for _, id := range []string{"s-g0", "s-g1"} {
		g := byID[id]
		if g.GetNodeType() != "StepGroup" || g.GetParentId() != "s" {
			t.Errorf("%s = %+v, want a StepGroup inside s", id, g)
		}
	}
	if got := byID["s-g0"].GetChildren(); len(got) != 1 || got[0] != "s-hi" {
		t.Errorf("[0] children = %v, want [s-hi]", got)
	}
	if hi := byID["s-hi"]; hi.GetParentId() != "s" || hi.GetTemplateName() != "echo" {
		t.Errorf("hi = %+v", hi)
	}
}

// The exit handler is a root of its own, and its steps sit inside it, not the entrypoint.
func TestExitHandlerHasItsOwnBoundary(t *testing.T) {
	nodes := wfv1.Nodes{
		"wf":        {ID: "wf", Name: "wf", DisplayName: "wf", Type: wfv1.NodeTypeDAG, TemplateName: "main", Children: []string{"wf-1"}},
		"wf-1":      {ID: "wf-1", Name: "wf.work", DisplayName: "work", Type: wfv1.NodeTypePod, BoundaryID: "wf", TemplateName: "work"},
		"wf-exit":   {ID: "wf-exit", Name: "wf.onExit", DisplayName: "wf.onExit", Type: wfv1.NodeTypeSteps, TemplateName: "cleanup", Children: []string{"wf-exit-0"}},
		"wf-exit-0": {ID: "wf-exit-0", Name: "wf.onExit[0]", DisplayName: "[0]", Type: wfv1.NodeTypeStepGroup, BoundaryID: "wf-exit", Children: []string{"wf-exit-1"}},
		"wf-exit-1": {ID: "wf-exit-1", Name: "wf.onExit[0].notify", DisplayName: "notify", Type: wfv1.NodeTypePod, BoundaryID: "wf-exit", TemplateName: "notify"},
	}
	byID := nodesByID(mapNodes(&wfv1.Workflow{ObjectMeta: metav1.ObjectMeta{Namespace: "ns"}}, nodes, nil, nil, nil))

	if exit := byID["wf-exit"]; exit.GetParentId() != "" || exit.GetNodeType() != "Steps" {
		t.Errorf("exit handler = %+v, want a root Steps node", exit)
	}
	for _, id := range []string{"wf-exit-0", "wf-exit-1"} {
		if got := byID[id].GetParentId(); got != "wf-exit" {
			t.Errorf("%s parent = %q, want wf-exit", id, got)
		}
	}
	if got := byID["wf-1"].GetParentId(); got != "wf" {
		t.Errorf("work parent = %q, want wf", got)
	}
}

// shortStepPod is an Argo pod for node "a" of workflow "wf", created at 10:00:00.
func shortStepPod() *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:         "ns",
			Name:              "wf-a",
			Labels:            map[string]string{labelWorkflow: "wf"},
			Annotations:       map[string]string{annotationNodeID: "a"},
			CreationTimestamp: metav1.NewTime(time.Date(2026, 9, 24, 10, 0, 0, 0, time.UTC)),
		},
		Status: corev1.PodStatus{Phase: corev1.PodPending},
	}
}

// TestShortStepKeepsItsPodTimes is a step that is Pending at one report, has run
// and finished by the next, and has been deleted by podGC by the third. It never
// reads as Running, so the start has to come off the terminated state, and all
// three times have to outlive the pod.
func TestShortStepKeepsItsPodTimes(t *testing.T) {
	created := time.Date(2026, 9, 24, 10, 0, 0, 0, time.UTC)
	scheduled := created.Add(1 * time.Second)
	started := created.Add(4 * time.Second)
	nodeStart := metav1.NewTime(created.Add(-2 * time.Second))
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "wf", UID: "u"},
		Status: wfv1.WorkflowStatus{Nodes: wfv1.Nodes{
			"a": {ID: "a", Type: wfv1.NodeTypePod, Phase: wfv1.NodePending, StartedAt: nodeStart},
		}},
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	pod := shortStepPod()
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	w := &Watcher{}
	ctx := context.Background()
	report := func() *connectorv1.NodeStatus {
		t.Helper()
		_, _, pods := podResourcesForWorkflow(ctx, k8s, "ns", "wf")
		pods = w.carryPodTimes("ns/wf", pods)
		return workflowToStatusUpdate(wf, "argo", nil, pods, nil).GetNodes()[0]
	}

	// First report: the pod exists and is not placed yet.
	n := report()
	if got := n.GetPodCreatedAt(); got == nil || !got.AsTime().Equal(created) {
		t.Fatalf("pending: created = %v, want %v", got, created)
	}
	if n.GetPodScheduledAt() != nil || n.GetContainerStartedAt() != nil {
		t.Fatalf("pending: scheduled %v, started %v, want neither yet", n.GetPodScheduledAt(), n.GetContainerStartedAt())
	}

	// Between reports it was placed, ran and finished.
	pod.Status = corev1.PodStatus{
		Phase: corev1.PodSucceeded,
		Conditions: []corev1.PodCondition{
			{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(scheduled)},
		},
		StartTime: &metav1.Time{Time: scheduled},
		ContainerStatuses: []corev1.ContainerStatus{{Name: mainContainerName, State: corev1.ContainerState{
			Terminated: &corev1.ContainerStateTerminated{StartedAt: metav1.NewTime(started), FinishedAt: metav1.NewTime(started.Add(2 * time.Second))},
		}}},
	}
	if err := k8s.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	wf.Status.Nodes["a"] = wfv1.NodeStatus{ID: "a", Type: wfv1.NodeTypePod, Phase: wfv1.NodeSucceeded, StartedAt: nodeStart, FinishedAt: metav1.NewTime(started.Add(3 * time.Second))}
	check := func(when string) {
		t.Helper()
		n := report()
		if got := n.GetPodCreatedAt(); got == nil || !got.AsTime().Equal(created) {
			t.Errorf("%s: created = %v, want %v", when, got, created)
		}
		if got := n.GetPodScheduledAt(); got == nil || !got.AsTime().Equal(scheduled) {
			t.Errorf("%s: scheduled = %v, want %v", when, got, scheduled)
		}
		if got := n.GetContainerStartedAt(); got == nil || !got.AsTime().Equal(started) {
			t.Errorf("%s: started = %v, want %v", when, got, started)
		}
		if !n.GetHasPod() {
			t.Errorf("%s: has_pod = false for a pod step", when)
		}
	}
	check("succeeded")

	// podGC took the pod. The next report must not wipe what the last one sent.
	if err := k8s.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	check("after podGC")

	// A deleted workflow forgets its pods.
	w.forgetUsage("ns/wf")
	if n := report(); n.GetPodCreatedAt() != nil || n.GetContainerStartedAt() != nil {
		t.Errorf("forgotten workflow still reports pod times: %v", n)
	}
}
