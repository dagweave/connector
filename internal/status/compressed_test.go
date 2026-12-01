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
	"encoding/json"
	"testing"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	"github.com/argoproj/argo-workflows/v4/util/file"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// compressedWF is a Succeeded workflow whose nodes live in Status.CompressedNodes
// with Status.Nodes empty, which is what Argo stores once a run gets large.
func compressedWF(t *testing.T) *wfv1.Workflow {
	t.Helper()
	nodes := wfv1.Nodes{
		"n1": {ID: "n1", Name: logWF + ".a", DisplayName: "a", Phase: wfv1.NodeSucceeded, Type: wfv1.NodeTypePod},
		"n2": {ID: "n2", Name: logWF + ".b", DisplayName: "b", Phase: wfv1.NodeSucceeded, Type: wfv1.NodeTypePod},
	}
	raw, err := json.Marshal(nodes)
	if err != nil {
		t.Fatalf("marshal nodes: %v", err)
	}
	return &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: logNS, Name: logWF, UID: "uid-compressed"},
		Status: wfv1.WorkflowStatus{
			Phase: wfv1.WorkflowSucceeded,
			// Encoded by upstream's own writer so the fixture cannot drift from the format.
			CompressedNodes: file.CompressEncodeString(context.Background(), string(raw)),
		},
	}
}

// s3Conn is a status-enabled connection with logs on, so one reconcile exercises
// both the mapped node overlay and the log refs derived from the same node set.
func s3Conn() *connectorv1alpha1.ArgoConnection {
	return connWithLogs(true, &connectorv1alpha1.LogSink{
		Type: connectorv1alpha1.LogSinkS3,
		S3:   &connectorv1alpha1.S3LogSink{Bucket: "logs-bucket", KeyPrefix: "argo-workflow-logs/"},
	})
}

// TestReconcileReadsCompressedNodeStatus drives the full reconcile against a
// workflow Argo has compressed. Reading Status.Nodes directly reports a run with
// no steps: no overlay, no logs, no timeline.
func TestReconcileReadsCompressedNodeStatus(t *testing.T) {
	wf := compressedWF(t)
	if len(wf.Status.Nodes) != 0 {
		t.Fatal("fixture must start with no inline nodes")
	}

	sink := reconcileOnce(t, s3Conn(), wf)
	su := sink.snapshot()[0]

	// Mapped straight off the workflow, so it is empty unless decompression ran first.
	got := su.GetNodes()
	if len(got) != 2 {
		t.Fatalf("nodes = %d, want 2 decompressed nodes", len(got))
	}
	if got[0].GetId() != "n1" || got[1].GetId() != "n2" {
		t.Fatalf("node ids = %q,%q, want n1,n2", got[0].GetId(), got[1].GetId())
	}
	if got[0].GetName() != "a" {
		t.Errorf("node name = %q, want %q", got[0].GetName(), "a")
	}

	if logs := su.GetLogs(); len(logs) != 2 {
		t.Fatalf("logs = %d, want one per decompressed node", len(logs))
	}
}

// TestReconcileLeavesUncompressedNodeStatusAlone covers the ordinary run, since
// the decompression path is on every reconcile.
func TestReconcileLeavesUncompressedNodeStatusAlone(t *testing.T) {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: logNS, Name: logWF, UID: "uid-plain"},
		Status: wfv1.WorkflowStatus{
			Phase: wfv1.WorkflowRunning,
			Nodes: wfv1.Nodes{
				"n1": {ID: "n1", Name: logWF + ".a", DisplayName: "a", Phase: wfv1.NodeRunning, Type: wfv1.NodeTypePod},
			},
		},
	}

	sink := reconcileOnce(t, s3Conn(), wf)
	su := sink.snapshot()[0]

	got := su.GetNodes()
	if len(got) != 1 {
		t.Fatalf("nodes = %d, want the single inline node", len(got))
	}
	if got[0].GetId() != "n1" || got[0].GetName() != "a" {
		t.Fatalf("inline node was altered: %+v", got[0])
	}
	if got[0].GetPhase() != connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING {
		t.Errorf("phase = %v, want RUNNING", got[0].GetPhase())
	}
}
