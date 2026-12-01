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

package executor

import (
	"context"
	"errors"
	"fmt"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	wfclient "github.com/argoproj/argo-workflows/v4/pkg/client/clientset/versioned/typed/workflow/v1alpha1"
	"github.com/argoproj/argo-workflows/v4/util/logging"
	"github.com/argoproj/argo-workflows/v4/workflow/hydrator"
	"github.com/argoproj/argo-workflows/v4/workflow/util"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// Option configures an Executor beyond the client every command needs.
type Option func(*Executor)

// WithWorkflows gives the executor Argo's typed Workflow client, which Argo's own
// ResumeWorkflow takes. Without it resume is refused; retry needs only the
// controller-runtime client.
func WithWorkflows(f func(namespace string) wfclient.WorkflowInterface) Option {
	return func(e *Executor) { e.workflows = f }
}

// WithReader gives the executor an uncached reader for the whole Workflow a retry rewrites. The manager's cache
// keeps only a stub of a finished Workflow (internal/status.WorkflowCache), and updating a stub would erase the run.
func WithReader(r client.Reader) Option {
	return func(e *Executor) { e.reader = r }
}

var errOffloaded = errors.New("executor: this workflow's node status is offloaded to a database, which the connector cannot read; use Argo itself")

// argoCtx carries the logger Argo's util functions require from their context.
func argoCtx(ctx context.Context) context.Context {
	return logging.WithLogger(ctx, logging.InitLogger())
}

// Retry restarts the failed nodes of a finished Workflow in place, with Argo's own
// FormulateRetryWorkflow: it rewrites the node status and names the pods of the
// nodes it reset, which are deleted here before the Workflow is updated, as
// `argo retry` does. The update carries the read's resourceVersion, so a Workflow
// that changed in between is refused rather than overwritten.
func (e *Executor) Retry(ctx context.Context, m *connectorv1.RetryWorkflow) (Result, error) {
	ctx = argoCtx(ctx)
	key := client.ObjectKey{Namespace: m.GetTarget().GetNamespace(), Name: m.GetWorkflowName()}
	var wf wfv1.Workflow
	reader := e.reader
	if reader == nil {
		reader = e.client
	}
	if err := reader.Get(ctx, key, &wf); err != nil {
		return Result{}, fmt.Errorf("executor: read Workflow %q: %w", key.Name, err)
	}
	if wf.Status.IsOffloadNodeStatus() {
		return Result{}, errOffloaded
	}
	if err := hydrator.New(nil).Hydrate(ctx, &wf); err != nil {
		return Result{}, fmt.Errorf("executor: hydrate Workflow %q: %w", key.Name, err)
	}
	retried, podsToDelete, err := util.FormulateRetryWorkflow(ctx, &wf, m.GetRestartSuccessful(), m.GetNodeFieldSelector(), nil)
	if err != nil {
		return Result{}, fmt.Errorf("executor: retry Workflow %q: %w", key.Name, err)
	}
	for _, name := range podsToDelete {
		pod := &corev1.Pod{}
		pod.Namespace, pod.Name = key.Namespace, name
		if err := e.client.Delete(ctx, pod); err != nil && !apierrors.IsNotFound(err) {
			return Result{}, fmt.Errorf("executor: delete pod %q: %w", name, err)
		}
	}
	if err := hydrator.New(nil).Dehydrate(ctx, retried); err != nil {
		return Result{}, fmt.Errorf("executor: compress Workflow %q: %w", key.Name, err)
	}
	if err := e.client.Update(ctx, retried); err != nil {
		return Result{}, fmt.Errorf("executor: update Workflow %q: %w", key.Name, err)
	}
	return Result{Action: ActionRetried, Group: wfv1.SchemeGroupVersion.Group, Kind: kindWorkflow, Name: key.Name, Namespace: key.Namespace, UID: string(retried.UID)}, nil
}

// Resume clears spec.suspend and marks the waiting suspend nodes Succeeded with
// Argo's own ResumeWorkflow.
func (e *Executor) Resume(ctx context.Context, m *connectorv1.ResumeWorkflow) (Result, error) {
	if e.workflows == nil {
		return Result{}, errors.New("executor: resume is not wired on this connector")
	}
	ctx = argoCtx(ctx)
	ns, name := m.GetTarget().GetNamespace(), m.GetWorkflowName()
	if err := util.ResumeWorkflow(ctx, e.workflows(ns), hydrator.New(nil), name, m.GetNodeFieldSelector()); err != nil {
		return Result{}, fmt.Errorf("executor: resume Workflow %q: %w", name, err)
	}
	return Result{Action: ActionResumed, Group: wfv1.SchemeGroupVersion.Group, Kind: kindWorkflow, Name: name, Namespace: ns}, nil
}
