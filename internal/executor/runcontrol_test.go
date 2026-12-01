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
	"strings"
	"testing"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	wffake "github.com/argoproj/argo-workflows/v4/pkg/client/clientset/versioned/fake"
	wfclient "github.com/argoproj/argo-workflows/v4/pkg/client/clientset/versioned/typed/workflow/v1alpha1"
	"github.com/argoproj/argo-workflows/v4/workflow/util"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/features"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

func failedWorkflow() *wfv1.Workflow {
	return &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "hello", Namespace: "argo"},
		Status: wfv1.WorkflowStatus{
			Phase: wfv1.WorkflowFailed,
			Nodes: wfv1.Nodes{
				"hello":   {ID: "hello", Name: "hello", DisplayName: "hello", Type: wfv1.NodeTypeSteps, Phase: wfv1.NodeFailed, Children: []string{"hello-1"}},
				"hello-1": {ID: "hello-1", Name: "hello[0].step", DisplayName: "step", Type: wfv1.NodeTypePod, Phase: wfv1.NodeFailed, BoundaryID: "hello", TemplateName: "main"},
			},
		},
	}
}

func retryTarget() *connectorv1.ResourceTarget {
	return &connectorv1.ResourceTarget{Namespace: "argo", ArgoInstanceId: "argo-a"}
}

func retryCmd() *connectorv1.Command {
	return &connectorv1.Command{CommandId: "c1", Payload: &connectorv1.Command_RetryWorkflow{
		RetryWorkflow: &connectorv1.RetryWorkflow{Target: retryTarget(), WorkflowName: "hello"},
	}}
}

// controlExecutor is an executor over a fake cluster holding objs, serving argo-a with feats.
func controlExecutor(t *testing.T, feats features.Set, objs ...client.Object) (*Executor, client.Client) {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := wfv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := connectorv1alpha1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	b := fake.NewClientBuilder().WithScheme(s).WithObjects(argoConn("argo-a", "argo-a", []string{"argo"}, togglesFrom(feats)))
	for _, o := range objs {
		b = b.WithObjects(o)
	}
	c := b.Build()
	return New(c, NewClientResolver(c)), c
}

// A retry resets the failed node on the same Workflow and deletes that node's pod.
func TestRetryResetsFailedNodesAndDeletesTheirPods(t *testing.T) {
	wf := failedWorkflow()
	node := wf.Status.Nodes["hello-1"]
	podName := util.GeneratePodName(wf.Name, node.Name, node.TemplateName, node.ID, util.GetWorkflowPodNameVersion(wf))
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: "argo"}}
	e, c := controlExecutor(t, allOn(), wf, pod)

	res, err := e.DispatchCommand(context.Background(), retryCmd())
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if res.Action != ActionRetried || res.Name != "hello" || res.Namespace != "argo" {
		t.Fatalf("result = %+v, want hello retried in argo", res)
	}
	var got wfv1.Workflow
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "argo", Name: "hello"}, &got); err != nil {
		t.Fatal(err)
	}
	// Argo's own retry blanks the phase for its controller to set again.
	if got.Status.Phase != wfv1.WorkflowUnknown {
		t.Fatalf("phase = %q, want it reset for the controller", got.Status.Phase)
	}
	if n := got.Status.Nodes["hello-1"]; n.Phase == wfv1.NodeFailed {
		t.Fatalf("node hello-1 still %q after the retry", n.Phase)
	}
	err = c.Get(context.Background(), client.ObjectKey{Namespace: "argo", Name: podName}, &corev1.Pod{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("pod %s after retry: err = %v, want not found", podName, err)
	}
}

func TestRetryRefusesAWorkflowThatIsNotFinishedFailed(t *testing.T) {
	wf := failedWorkflow()
	wf.Status.Phase = wfv1.WorkflowRunning
	e, _ := controlExecutor(t, allOn(), wf)
	if _, err := e.DispatchCommand(context.Background(), retryCmd()); err == nil || !strings.Contains(err.Error(), "Cannot retry a workflow in phase Running") {
		t.Fatalf("err = %v, want Argo's own refusal", err)
	}
}

func TestRetryAndResumeNeedSubmit(t *testing.T) {
	e, _ := controlExecutor(t, features.Set{features.Status: true}, failedWorkflow())
	if _, err := e.DispatchCommand(context.Background(), retryCmd()); err == nil || !strings.Contains(err.Error(), "submit feature disabled") {
		t.Fatalf("retry err = %v, want the submit refusal", err)
	}
	resume := &connectorv1.Command{Payload: &connectorv1.Command_ResumeWorkflow{
		ResumeWorkflow: &connectorv1.ResumeWorkflow{Target: retryTarget(), WorkflowName: "hello"},
	}}
	if _, err := e.DispatchCommand(context.Background(), resume); err == nil || !strings.Contains(err.Error(), "submit feature disabled") {
		t.Fatalf("resume err = %v, want the submit refusal", err)
	}
}

// Resume clears spec.suspend and lets a waiting suspend node through, through Argo's own ResumeWorkflow.
func TestResumeLetsASuspendedWorkflowGo(t *testing.T) {
	yes := true
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "hello", Namespace: "argo"},
		Spec:       wfv1.WorkflowSpec{Suspend: &yes},
		Status: wfv1.WorkflowStatus{Phase: wfv1.WorkflowRunning, Nodes: wfv1.Nodes{
			"hello":   {ID: "hello", Name: "hello", Type: wfv1.NodeTypeSteps, Phase: wfv1.NodeRunning},
			"hello-1": {ID: "hello-1", Name: "hello[0].gate", Type: wfv1.NodeTypeSuspend, Phase: wfv1.NodeRunning},
		}},
	}
	argo := wffake.NewClientset(wf)
	e, _ := controlExecutor(t, allOn())
	e.workflows = func(ns string) wfclient.WorkflowInterface { return argo.ArgoprojV1alpha1().Workflows(ns) }

	res, err := e.DispatchCommand(context.Background(), &connectorv1.Command{CommandId: "c2", Payload: &connectorv1.Command_ResumeWorkflow{
		ResumeWorkflow: &connectorv1.ResumeWorkflow{Target: retryTarget(), WorkflowName: "hello"},
	}})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if res.Action != ActionResumed {
		t.Fatalf("action = %q, want resumed", res.Action)
	}
	got, err := argo.ArgoprojV1alpha1().Workflows("argo").Get(context.Background(), "hello", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Spec.Suspend != nil {
		t.Fatalf("spec.suspend = %v, want cleared", *got.Spec.Suspend)
	}
	if p := got.Status.Nodes["hello-1"].Phase; p != wfv1.NodeSucceeded {
		t.Fatalf("suspend node phase = %q, want Succeeded", p)
	}
}

func TestResumeWithoutAWorkflowClientIsRefused(t *testing.T) {
	e, _ := controlExecutor(t, allOn())
	_, err := e.DispatchCommand(context.Background(), &connectorv1.Command{Payload: &connectorv1.Command_ResumeWorkflow{
		ResumeWorkflow: &connectorv1.ResumeWorkflow{Target: retryTarget(), WorkflowName: "hello"},
	}})
	if err == nil || !strings.Contains(err.Error(), "not wired") {
		t.Fatalf("err = %v, want not wired", err)
	}
}

// The manager's cache holds a finished Workflow as a stub, so retry has to read the whole one past it.
func TestRetryReadsTheWholeWorkflowPastTheCache(t *testing.T) {
	stub := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Name: "hello", Namespace: "argo"},
		Status:     wfv1.WorkflowStatus{Phase: wfv1.WorkflowFailed},
	}
	e, c := controlExecutor(t, allOn(), stub)
	whole := failedWorkflow()
	whole.ResourceVersion = "999"
	e.reader = &readerOf{wf: whole}

	if _, err := e.DispatchCommand(context.Background(), retryCmd()); err != nil && !apierrors.IsConflict(err) {
		t.Fatalf("retry: %v", err)
	}
	var got wfv1.Workflow
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "argo", Name: "hello"}, &got); err != nil {
		t.Fatal(err)
	}
	// Had the stub been used, its empty node set would have been written back as the run's whole history.
	if e.reader.(*readerOf).gets != 1 {
		t.Fatalf("reader was asked %d times, want 1", e.reader.(*readerOf).gets)
	}
}

type readerOf struct {
	wf   *wfv1.Workflow
	gets int
}

func (r *readerOf) Get(_ context.Context, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	r.gets++
	r.wf.DeepCopyInto(obj.(*wfv1.Workflow))
	return nil
}

func (r *readerOf) List(context.Context, client.ObjectList, ...client.ListOption) error { return nil }
