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

package channel

import (
	"context"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/executor"
)

// StatusSink accepts StatusUpdates to report back to dagweave. The Runner
// implements it over the ReportStatus stream; Send may be called from the
// dispatch loop and from asynchronous Argo watchers. Send never blocks
// past session teardown.
type StatusSink interface {
	Send(*connectorv1.StatusUpdate)
}

// StatusReporter turns dispatched Commands into status. The Runner calls
// ReportDispatch once for every Command it dispatches, handing over the command,
// the executor's Result, any dispatch error, and the sink to report on.
//
// defaultReporter synchronously reports a single StatusUpdate correlated by
// command_id. An implementation can report the immediate ack and then start an
// Argo watch (bounded by ctx) which pushes real phase transitions onto the same
// sink over time, with no change to the Runner.
type StatusReporter interface {
	ReportDispatch(ctx context.Context, cmd *connectorv1.Command, res executor.Result, dispatchErr error, sink StatusSink)
}

// SessionObserver is an optional seam a StatusReporter may implement to learn when
// a new channel session (and its sink) has come up, on the initial connect and every
// reconnect, so it can refresh its captured sink and re-report current status,
// healing any update lost while the previous stream was down. The Runner
// type-asserts for it; a reporter that does not implement it is unaffected.
type SessionObserver interface {
	OnSessionEstablished(ctx context.Context, sink StatusSink)
}

// SessionAcker is an optional seam for a reporter that wants to know which of
// its updates dagweave acknowledged. StatusSent is called for each update the
// pump wrote to the stream, and SessionClosed once the stream is closed, with
// acked true only when dagweave accepted every update the pump sent.
type SessionAcker interface {
	StatusSent(su *connectorv1.StatusUpdate)
	SessionClosed(acked bool)
}

// defaultReporter emits one StatusUpdate per command: ERROR (with the failure
// message) if dispatch failed, otherwise PENDING with a WorkflowRef pointing at
// the object the executor created/applied. It does not watch the workflow to
// completion; the status watcher does that.
type defaultReporter struct{}

func (defaultReporter) ReportDispatch(
	_ context.Context,
	cmd *connectorv1.Command,
	res executor.Result,
	dispatchErr error,
	sink StatusSink,
) {
	su := &connectorv1.StatusUpdate{CommandId: cmd.GetCommandId()}
	if dispatchErr != nil {
		su.Phase = connectorv1.WorkflowPhase_WORKFLOW_PHASE_ERROR
		su.Message = dispatchErr.Error()
		sink.Send(su)
		return
	}

	su.Phase = connectorv1.WorkflowPhase_WORKFLOW_PHASE_PENDING
	su.WorkflowRef = &connectorv1.WorkflowRef{
		Namespace:      res.Namespace,
		Name:           res.Name,
		Uid:            res.UID,
		ArgoInstanceId: argoInstanceID(cmd),
	}
	su.Message = string(res.Action)
	sink.Send(su)
}

// argoInstanceID pulls the target Argo instance id off whichever command
// payload carries it, so status reported back names the instance dagweave aimed
// the work at.
func argoInstanceID(cmd *connectorv1.Command) string {
	switch p := cmd.GetPayload().(type) {
	case *connectorv1.Command_SubmitWorkflow:
		return p.SubmitWorkflow.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_ApplyWorkflowTemplate:
		return p.ApplyWorkflowTemplate.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_ApplyCronWorkflow:
		return p.ApplyCronWorkflow.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_DeleteResource:
		return p.DeleteResource.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_RetryWorkflow:
		return p.RetryWorkflow.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_ResumeWorkflow:
		return p.ResumeWorkflow.GetTarget().GetArgoInstanceId()
	default:
		return ""
	}
}

var _ StatusReporter = defaultReporter{}
