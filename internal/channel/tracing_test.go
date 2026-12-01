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
	"testing"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
)

func tracingScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	if err := argo.AddToScheme(scheme); err != nil {
		t.Fatalf("argo scheme: %v", err)
	}
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		t.Fatalf("meta scheme: %v", err)
	}
	return scheme
}

func finishedWorkflow(namespace, name, traceID string) *wfv1.Workflow {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{completedLabel: "true"},
		},
	}
	if traceID != "" {
		wf.Annotations = map[string]string{traceIDAnnotation: traceID}
	}
	return wf
}

// TestTracingStateReadsArgosOwnTraceID proves the connector answers "is Argo
// tracing" from the trace id Argo itself stamps on a finished workflow, and
// gives no answer at all when there is nothing finished to read. Guessing here
// would be worse than silence: it decides whether dagweave offers a trace link
// or explains why it cannot.
func TestTracingStateReadsArgosOwnTraceID(t *testing.T) {
	scheme := tracingScheme(t)
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(
		finishedWorkflow("traced", "hello-abc12", "4bf92f3577b34da6a3ce929d0e0e4736"),
		finishedWorkflow("untraced", "hello-def34", ""),
	).Build()

	cases := []struct {
		name       string
		namespaces []string
		want       connectorv1.TracingState
	}{
		// A trace id proves the controller has a tracer, never that it has an
		// exporter, so it buys no verdict. Only the absence of one is evidence.
		{"trace id present says nothing", []string{"traced"}, connectorv1.TracingState_TRACING_STATE_UNSPECIFIED},
		{"finished but untraced", []string{"untraced"}, connectorv1.TracingState_TRACING_STATE_DISABLED},
		{"nothing finished", []string{"empty"}, connectorv1.TracingState_TRACING_STATE_UNSPECIFIED},
		{"one traced namespace withdraws the verdict", []string{"untraced", "traced"}, connectorv1.TracingState_TRACING_STATE_UNSPECIFIED},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tracingState(context.Background(), c, tc.namespaces); got != tc.want {
				t.Errorf("tracingState(%v) = %v, want %v", tc.namespaces, got, tc.want)
			}
		})
	}
}

// TestTracingStateIgnoresUnfinishedWorkflows covers the workflow Argo has not
// moved yet. It carries no trace id whether or not tracing is on, so reading it
// as a verdict would tell every operator with a queued run that tracing is off.
func TestTracingStateIgnoresUnfinishedWorkflows(t *testing.T) {
	running := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "hello-ghi56",
			Namespace: "argo",
			Labels:    map[string]string{completedLabel: "false"},
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(tracingScheme(t)).WithObjects(running).Build()

	got := tracingState(context.Background(), c, []string{"argo"})
	if got != connectorv1.TracingState_TRACING_STATE_UNSPECIFIED {
		t.Errorf("tracingState = %v, want no verdict from an unfinished workflow", got)
	}
}

// TestServedInstancesReportsTracingState proves the heartbeat carries the
// verdict next to the template, so dagweave can tell "no backend configured"
// apart from "configured, but Argo is not tracing" and say the right thing.
func TestServedInstancesReportsTracingState(t *testing.T) {
	scheme := tracingScheme(t)
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "prod", Namespace: "argo"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:           "inst-1",
			Namespaces:               []string{"argo"},
			TraceURLTemplate:         "https://jaeger.example.test/search?tags={nodeId}",
			WorkflowTraceURLTemplate: "https://jaeger.example.test/search?tags={name}",
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(
		conn, finishedWorkflow("argo", "hello-abc12", ""),
	).Build()
	r := &Runner{Client: c, Reader: c}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("served instances = %d, want 1", len(got))
	}
	if got[0].GetTracingState() != connectorv1.TracingState_TRACING_STATE_DISABLED {
		t.Errorf("tracing state = %v, want disabled", got[0].GetTracingState())
	}
	if got[0].GetWorkflowTraceUrlTemplate() != conn.Spec.WorkflowTraceURLTemplate {
		t.Errorf("workflow template = %q, want it carried verbatim", got[0].GetWorkflowTraceUrlTemplate())
	}
}

// TestServedInstancesWithoutReaderReportsNoVerdict covers the Runner built
// without an API reader, as every test before this one was. No reader means no
// scan, and no scan must not be reported as tracing being off.
func TestServedInstancesWithoutReaderReportsNoVerdict(t *testing.T) {
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "prod", Namespace: "argo"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "inst-1",
			Namespaces:     []string{"argo"},
		},
	}
	var reader client.Reader
	r := &Runner{
		Client: fakeclient.NewClientBuilder().WithScheme(tracingScheme(t)).WithObjects(conn).Build(),
		Reader: reader,
	}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	if got[0].GetTracingState() != connectorv1.TracingState_TRACING_STATE_UNSPECIFIED {
		t.Errorf("tracing state = %v, want no verdict", got[0].GetTracingState())
	}
}
