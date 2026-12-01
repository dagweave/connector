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
	"errors"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/executor"
)

// fakeSink captures StatusUpdates for assertions. It satisfies channel.StatusSink.
type fakeSink struct {
	mu      sync.Mutex
	updates []*connectorv1.StatusUpdate
}

func (s *fakeSink) Send(su *connectorv1.StatusUpdate) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.updates = append(s.updates, su)
}

func (s *fakeSink) snapshot() []*connectorv1.StatusUpdate {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*connectorv1.StatusUpdate(nil), s.updates...)
}

func TestReportDispatchPendingAck(t *testing.T) {
	w := &Watcher{}
	w.init()
	sink := &fakeSink{}

	cmd := &connectorv1.Command{
		CommandId: "cmd-1",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target: &connectorv1.ResourceTarget{Namespace: "ns-a", ArgoInstanceId: "argo-a"},
			},
		},
	}
	res := executor.Result{Action: executor.ActionCreated, Namespace: "ns-a", Name: "wf-1", UID: "uid-1"}

	w.ReportDispatch(context.Background(), cmd, res, nil, sink)

	got := sink.snapshot()
	if len(got) != 1 {
		t.Fatalf("acks = %d, want 1", len(got))
	}
	su := got[0]
	if su.GetCommandId() != "cmd-1" || su.GetPhase() != connectorv1.WorkflowPhase_WORKFLOW_PHASE_PENDING {
		t.Errorf("ack = %+v", su)
	}
	if su.GetWorkflowRef().GetArgoInstanceId() != "argo-a" || su.GetWorkflowRef().GetUid() != "uid-1" {
		t.Errorf("ack workflowRef = %+v", su.GetWorkflowRef())
	}
	// The command id is remembered against the created workflow's uid so later
	// watch-driven updates correlate back to it.
	if w.commandFor("uid-1") != "cmd-1" {
		t.Errorf("commandFor(uid-1) = %q, want cmd-1", w.commandFor("uid-1"))
	}
	// The sink is captured for the watch to push onto.
	if w.currentSink() != sink {
		t.Error("ReportDispatch did not capture the sink")
	}
}

func TestReportDispatchErrorAck(t *testing.T) {
	w := &Watcher{}
	w.init()
	sink := &fakeSink{}

	cmd := &connectorv1.Command{CommandId: "cmd-err"}
	w.ReportDispatch(context.Background(), cmd, executor.Result{}, errors.New("boom"), sink)

	got := sink.snapshot()
	if len(got) != 1 {
		t.Fatalf("acks = %d, want 1", len(got))
	}
	if got[0].GetPhase() != connectorv1.WorkflowPhase_WORKFLOW_PHASE_ERROR || got[0].GetMessage() != "boom" {
		t.Errorf("error ack = %+v", got[0])
	}
}

// TestOnSessionEstablishedSwapsSink proves the channel.SessionObserver seam swaps
// the captured sink to the freshly established session's sink, so reconciles after
// a reconnect report through the live stream and not the dead previous one.
func TestOnSessionEstablishedSwapsSink(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := argo.AddToScheme(scheme); err != nil {
		t.Fatalf("build scheme: %v", err)
	}
	// A non-nil client so resync's List (fired in a goroutine) has no real work to
	// do; the empty cluster returns an empty list and the goroutine exits cleanly.
	w := &Watcher{Client: fake.NewClientBuilder().WithScheme(scheme).Build()}
	w.init()

	sinkA := &fakeSink{}
	sinkB := &fakeSink{}

	w.OnSessionEstablished(context.Background(), sinkA)
	if w.currentSink() != sinkA {
		t.Fatalf("after initial session, currentSink != sinkA")
	}

	// A reconnect hands over a fresh sink; the reporter must swap to it.
	w.OnSessionEstablished(context.Background(), sinkB)
	if w.currentSink() != sinkB {
		t.Fatalf("after reconnect, currentSink != sinkB")
	}
}

// TestStopApplyKeepsSubmitCommand: a stop is an ApplyWorkflowTemplate on the live
// workflow, and Apply returns that workflow's UID. Later reports must still carry
// the submit's command id, since that is the only one dagweave ties to the run.
func TestStopApplyKeepsSubmitCommand(t *testing.T) {
	scheme := artifactsScheme(t)
	wf := wfWithNodes()
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(connWithLogs(false, nil), wf).Build()
	w := &Watcher{Client: k8s}
	w.init()
	sink := &fakeSink{}
	target := &connectorv1.ResourceTarget{Namespace: logNS, ArgoInstanceId: "argo-a"}

	submit := &connectorv1.Command{
		CommandId: "cmd-submit",
		Payload:   &connectorv1.Command_SubmitWorkflow{SubmitWorkflow: &connectorv1.SubmitWorkflow{Target: target}},
	}
	w.ReportDispatch(context.Background(), submit,
		executor.Result{Action: executor.ActionCreated, Kind: "Workflow", Namespace: logNS, Name: logWF, UID: string(wf.UID)},
		nil, sink)

	stop := &connectorv1.Command{
		CommandId: "cmd-stop",
		Payload: &connectorv1.Command_ApplyWorkflowTemplate{
			ApplyWorkflowTemplate: &connectorv1.ApplyWorkflowTemplate{Target: target},
		},
	}
	w.ReportDispatch(context.Background(), stop,
		executor.Result{Action: executor.ActionUpdated, Kind: "Workflow", Namespace: logNS, Name: logWF, UID: string(wf.UID)},
		nil, sink)

	if _, err := w.reconcileWorkflow(context.Background(),
		reconcile.Request{NamespacedName: types.NamespacedName{Namespace: logNS, Name: logWF}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	got := sink.snapshot()
	if len(got) != 3 {
		t.Fatalf("updates = %d, want 3", len(got))
	}
	if id := got[2].GetCommandId(); id != "cmd-submit" {
		t.Errorf("status report command id = %q, want cmd-submit", id)
	}
}
