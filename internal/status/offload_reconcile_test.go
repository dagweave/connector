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
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
)

// offloadedWF returns the state Argo leaves an object in once it moves node
// status to the database, plus the nodes it moved out.
//
// The three assignments come from upstream's Dehydrate (workflow/hydrator,
// v4.1.0-rc1): nodes cleared, compressedNodes cleared, offloadNodeStatusVersion
// set. The version is the fnv-32 of the marshalled nodes, computed the way
// upstream's offload repo computes it, because that value is half the key the
// reader addresses the row by. The fixture is then checked with Argo's own
// IsOffloadNodeStatus so it cannot drift into a shape upstream would not call
// offloaded.
func offloadedWF(t *testing.T) (*wfv1.Workflow, wfv1.Nodes) {
	t.Helper()
	nodes := wfv1.Nodes{
		"n1": {ID: "n1", Name: logWF + ".a", DisplayName: "a", Phase: wfv1.NodeSucceeded, Type: wfv1.NodeTypePod},
		"n2": {ID: "n2", Name: logWF + ".b", DisplayName: "b", Phase: wfv1.NodeSucceeded, Type: wfv1.NodeTypePod},
	}
	raw, err := json.Marshal(nodes)
	if err != nil {
		t.Fatalf("marshal nodes: %v", err)
	}
	h := fnv.New32()
	if _, err := h.Write(raw); err != nil {
		t.Fatalf("hash nodes: %v", err)
	}

	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: logNS, Name: logWF, UID: "uid-offloaded"},
		Status: wfv1.WorkflowStatus{
			Phase:                    wfv1.WorkflowSucceeded,
			OffloadNodeStatusVersion: fmt.Sprintf("fnv:%v", h.Sum32()),
		},
	}
	if !wf.Status.IsOffloadNodeStatus() {
		t.Fatal("fixture is not what Argo calls offloaded")
	}
	return wf, nodes
}

// staticOffloadReader answers every read with the same nodes, or the same error.
type staticOffloadReader struct {
	nodes wfv1.Nodes
	err   error
}

func (r staticOffloadReader) ReadNodes(context.Context, string, string) (wfv1.Nodes, error) {
	return r.nodes, r.err
}

// offloadConn is a status-enabled connection, optionally pointing at an offload Secret.
func offloadConn(ref *corev1.SecretReference) *connectorv1alpha1.ArgoConnection {
	conn := connWithLogs(false, nil)
	conn.Spec.DatabaseOffloadRef = ref
	return conn
}

// reconcileOffload drives one reconcile with reader standing in for the offload database, so no test needs a live Postgres.
func reconcileOffload(
	t *testing.T,
	conn *connectorv1alpha1.ArgoConnection,
	wf *wfv1.Workflow,
	reader OffloadReader,
) *fakeSink {
	t.Helper()
	objs := []client.Object{conn, wf}
	if ref := conn.Spec.DatabaseOffloadRef; ref != nil {
		objs = append(objs, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: ref.Namespace, Name: ref.Name},
		})
	}
	k8s := fake.NewClientBuilder().WithScheme(artifactsScheme(t)).WithObjects(objs...).Build()

	sink := &fakeSink{}
	w := &Watcher{Client: k8s}
	w.OffloadFactory = func(context.Context, map[string][]byte) (OffloadReader, error) {
		return reader, nil
	}
	w.init()
	w.setSink(sink)

	if _, err := w.reconcileWorkflow(context.Background(),
		reconcile.Request{NamespacedName: types.NamespacedName{Namespace: wf.Namespace, Name: wf.Name}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return sink
}

// TestReconcileSaysSoWhenOffloadIsNotConfigured covers the install that never set
// a databaseOffloadRef. Nothing can read the nodes, so the run has to say why
// rather than arrive with no steps and no explanation.
func TestReconcileSaysSoWhenOffloadIsNotConfigured(t *testing.T) {
	wf, _ := offloadedWF(t)

	su := reconcileOnce(t, offloadConn(nil), wf).snapshot()[0]

	if n := len(su.GetNodes()); n != 0 {
		t.Fatalf("nodes = %d, want 0: nothing can read them without a ref", n)
	}
	msg := su.GetMessage()
	if !strings.Contains(strings.ToLower(msg), "offload") {
		t.Fatalf("message = %q, want it to say the node status is offloaded", msg)
	}
	if !strings.Contains(msg, "databaseOffloadRef") {
		t.Fatalf("message = %q, want it to name the field an operator would set", msg)
	}
}

// TestReconcileSaysSoWhenTheOffloadReadFails covers a configured ref that cannot
// answer. The connector log carries the detail; the run still has to say its
// steps are missing instead of looking like a run that had none.
func TestReconcileSaysSoWhenTheOffloadReadFails(t *testing.T) {
	wf, _ := offloadedWF(t)
	ref := &corev1.SecretReference{Namespace: logNS, Name: "offload-db"}

	su := reconcileOffload(t, offloadConn(ref), wf,
		staticOffloadReader{err: errors.New("dial tcp: connection refused")}).snapshot()[0]

	if n := len(su.GetNodes()); n != 0 {
		t.Fatalf("nodes = %d, want 0", n)
	}
	if msg := su.GetMessage(); !strings.Contains(strings.ToLower(msg), "offload") {
		t.Fatalf("message = %q, want it to say the offloaded status could not be read", msg)
	}
}

// TestReconcileSaysSoWhenTheOffloadSecretHasNoPassword is the IAM/Entra cluster
// end to end. It drives the real factory rather than a fake reader, because the
// defect is in building the reader and a fake would never see it. The run has to
// carry the reason itself: the operator reading it in dagweave is not the person
// with the connector's log open.
func TestReconcileSaysSoWhenTheOffloadSecretHasNoPassword(t *testing.T) {
	wf, _ := offloadedWF(t)
	ref := &corev1.SecretReference{Namespace: logNS, Name: "offload-db"}
	conn := offloadConn(ref)
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: ref.Namespace, Name: ref.Name},
		Data: map[string][]byte{
			"host":     []byte("argo-db.invalid"),
			"username": []byte("argo"),
			"database": []byte("argo"),
		},
	}
	k8s := fake.NewClientBuilder().WithScheme(artifactsScheme(t)).WithObjects(conn, wf, secret).Build()

	sink := &fakeSink{}
	w := &Watcher{Client: k8s} // No OffloadFactory set, so init installs the live Postgres one.
	w.init()
	w.setSink(sink)

	// Bounded: a build that still assembles a passwordless DSN gets as far as dialling.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := w.reconcileWorkflow(ctx,
		reconcile.Request{NamespacedName: types.NamespacedName{Namespace: wf.Namespace, Name: wf.Name}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	msg := sink.snapshot()[0].GetMessage()
	if !strings.Contains(msg, "password") {
		t.Fatalf("message = %q, want it to name the missing password", msg)
	}
	if !strings.Contains(msg, "databaseOffloadRef") {
		t.Fatalf("message = %q, want it to name the Secret an operator would fix", msg)
	}
}

// TestReconcileSaysSoWhenTheOffloadRowIsMissing covers the read that succeeds and
// finds nothing, which is what a version that has moved on looks like.
func TestReconcileSaysSoWhenTheOffloadRowIsMissing(t *testing.T) {
	wf, _ := offloadedWF(t)
	ref := &corev1.SecretReference{Namespace: logNS, Name: "offload-db"}

	su := reconcileOffload(t, offloadConn(ref), wf, staticOffloadReader{}).snapshot()[0]

	if n := len(su.GetNodes()); n != 0 {
		t.Fatalf("nodes = %d, want 0", n)
	}
	if msg := su.GetMessage(); !strings.Contains(strings.ToLower(msg), "offload") {
		t.Fatalf("message = %q, want it to say the offloaded status could not be read", msg)
	}
}

// TestReconcileReadsOffloadedNodeStatus is the working path against the same
// fixture: the nodes come back and nothing is appended to the message.
func TestReconcileReadsOffloadedNodeStatus(t *testing.T) {
	wf, want := offloadedWF(t)
	ref := &corev1.SecretReference{Namespace: logNS, Name: "offload-db"}

	su := reconcileOffload(t, offloadConn(ref), wf,
		staticOffloadReader{nodes: want}).snapshot()[0]

	got := su.GetNodes()
	if len(got) != 2 {
		t.Fatalf("nodes = %d, want the 2 offloaded nodes", len(got))
	}
	if got[0].GetId() != "n1" || got[1].GetId() != "n2" {
		t.Fatalf("node ids = %q,%q, want n1,n2", got[0].GetId(), got[1].GetId())
	}
	if msg := su.GetMessage(); msg != "" {
		t.Fatalf("message = %q, want none when the read worked", msg)
	}
}

// TestReconcileReadsOffloadedNodeStatusAtFanOutScale runs the read path at the
// size that makes Argo offload in the first place. Argo's inline cap is a
// megabyte, and a node serialises to a few hundred bytes, so the real cases are
// thousands of nodes rather than the two above.
func TestReconcileReadsOffloadedNodeStatusAtFanOutScale(t *testing.T) {
	const fanOut = 5000
	wf, _ := offloadedWF(t)
	nodes := wfv1.Nodes{}
	for i := range fanOut {
		id := fmt.Sprintf("n%05d", i)
		nodes[id] = wfv1.NodeStatus{
			ID:          id,
			Name:        logWF + "." + id,
			DisplayName: id,
			Phase:       wfv1.NodeSucceeded,
			Type:        wfv1.NodeTypePod,
		}
	}
	ref := &corev1.SecretReference{Namespace: logNS, Name: "offload-db"}

	su := reconcileOffload(t, offloadConn(ref), wf, staticOffloadReader{nodes: nodes}).snapshot()[0]

	if n := len(su.GetNodes()); n != fanOut {
		t.Fatalf("nodes = %d, want all %d read back", n, fanOut)
	}
	if msg := su.GetMessage(); msg != "" {
		t.Fatalf("message = %q, want none when the read worked", msg)
	}
}

// TestReconcileLeavesAnInlineRunAlone keeps the message clean for the ordinary
// run, since the offload branch is on every reconcile.
func TestReconcileLeavesAnInlineRunAlone(t *testing.T) {
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: logNS, Name: logWF, UID: "uid-inline"},
		Status: wfv1.WorkflowStatus{
			Phase:   wfv1.WorkflowFailed,
			Message: "pod deleted",
			Nodes: wfv1.Nodes{
				"n1": {ID: "n1", Name: logWF + ".a", DisplayName: "a", Phase: wfv1.NodeFailed, Type: wfv1.NodeTypePod},
			},
		},
	}

	su := reconcileOnce(t, offloadConn(nil), wf).snapshot()[0]

	if msg := su.GetMessage(); msg != "pod deleted" {
		t.Fatalf("message = %q, want Argo's own reason untouched", msg)
	}
}
