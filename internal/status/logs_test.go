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

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
)

// logNS and logWF are the fixed namespace/workflow name the log tests share.
const logNS, logWF = "ns", "wf-log"

// wfWithNodes is a Succeeded workflow whose two nodes exercise per-node LogRefs
// and deterministic (id-sorted) ordering.
func wfWithNodes() *wfv1.Workflow {
	return &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: logNS, Name: logWF, UID: "uid-log"},
		Status: wfv1.WorkflowStatus{
			Phase: wfv1.WorkflowSucceeded,
			Nodes: wfv1.Nodes{
				"n2": {ID: "n2", Name: logWF + ".b", Phase: wfv1.NodeSucceeded},
				"n1": {ID: "n1", Name: logWF + ".a", Phase: wfv1.NodeSucceeded},
			},
		},
	}
}

// connWithLogs builds a status-enabled connection with the given logs toggle and
// optional log sink.
func connWithLogs(logs bool, sink *connectorv1alpha1.LogSink) *connectorv1alpha1.ArgoConnection {
	return &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "conn", Namespace: logNS},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "argo-a",
			Namespaces:     []string{logNS},
			Features:       connectorv1alpha1.FeatureToggles{Status: true, Logs: logs},
			LogSink:        sink,
		},
	}
}

func reconcileOnce(t *testing.T, conn *connectorv1alpha1.ArgoConnection, wf *wfv1.Workflow) *fakeSink {
	t.Helper()
	scheme := artifactsScheme(t)
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(conn, wf).Build()

	sink := &fakeSink{}
	w := &Watcher{Client: k8s}
	w.init()
	w.setSink(sink)

	if _, err := w.reconcileWorkflow(context.Background(),
		reconcile.Request{NamespacedName: types.NamespacedName{Namespace: wf.Namespace, Name: wf.Name}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return sink
}

// TestReconcileAttachesLogRefs drives reconcileWorkflow with the logs feature on
// and an s3 logSink, asserting one LogRef per node with the deterministic
// s3:// location keyed by namespace/workflow/nodeId, in id order.
func TestReconcileAttachesLogRefs(t *testing.T) {
	sink := reconcileOnce(t,
		connWithLogs(true, &connectorv1alpha1.LogSink{
			Type: connectorv1alpha1.LogSinkS3,
			S3:   &connectorv1alpha1.S3LogSink{Bucket: "logs-bucket", KeyPrefix: "argo-workflow-logs/"},
		}),
		wfWithNodes())

	logs := sink.snapshot()[0].GetLogs()
	if len(logs) != 2 {
		t.Fatalf("logs = %d, want 2", len(logs))
	}
	if logs[0].GetNodeId() != "n1" || logs[1].GetNodeId() != "n2" {
		t.Fatalf("node ids = %q,%q, want n1,n2 (sorted)", logs[0].GetNodeId(), logs[1].GetNodeId())
	}
	want := "s3://logs-bucket/argo-workflow-logs/ns/wf-log/n1"
	if logs[0].GetLocation() != want {
		t.Errorf("location = %q, want %q", logs[0].GetLocation(), want)
	}
}

// TestReconcileLogsFeatureGate proves that with the logs feature off no LogRefs
// surface, even when a logSink is configured.
func TestReconcileLogsFeatureGate(t *testing.T) {
	sink := reconcileOnce(t,
		connWithLogs(false, &connectorv1alpha1.LogSink{
			Type: connectorv1alpha1.LogSinkS3,
			S3:   &connectorv1alpha1.S3LogSink{Bucket: "logs-bucket"},
		}),
		wfWithNodes())

	if logs := sink.snapshot()[0].GetLogs(); len(logs) != 0 {
		t.Fatalf("logs = %d, want 0 when logs feature off", len(logs))
	}
}

// TestReconcileLogsNoSink proves that with the logs feature on but no logSink
// configured no LogRefs surface (the connector cannot name a location).
func TestReconcileLogsNoSink(t *testing.T) {
	sink := reconcileOnce(t, connWithLogs(true, nil), wfWithNodes())

	if logs := sink.snapshot()[0].GetLogs(); len(logs) != 0 {
		t.Fatalf("logs = %d, want 0 when no logSink", len(logs))
	}
}

// TestReconcileLogsConsoleSink proves that a non-s3 sink still surfaces one ref
// per node (dagweave learns the logs exist) but with an empty location.
func TestReconcileLogsConsoleSink(t *testing.T) {
	sink := reconcileOnce(t,
		connWithLogs(true, &connectorv1alpha1.LogSink{Type: connectorv1alpha1.LogSinkConsole}),
		wfWithNodes())

	logs := sink.snapshot()[0].GetLogs()
	if len(logs) != 2 {
		t.Fatalf("logs = %d, want 2", len(logs))
	}
	if logs[0].GetLocation() != "" {
		t.Errorf("console sink must not carry a location, got %q", logs[0].GetLocation())
	}
}
