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
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/executor"
)

const reconnectWorkflowYAML = `apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  name: reconnect-wf
spec:
  entrypoint: main
  templates:
  - name: main
    container:
      image: busybox
`

// queuedDagweave is dagweave's durable command queue cut down to the one rule
// this test is about. A row leaves the queue when the connector reports the
// command arrived, and a stream that never reports one leaves the row for the
// next stream to claim. A session that does not promise receipts gets the rule
// that lost the command instead: the row goes on the Send alone.
//
// The first session's Send happens after the test has already torn its client
// away, which is the reconnect window. What that Send returns is never
// consulted: a write into a connection the peer has left returns nil, so
// nothing dagweave can check tells it apart from a delivery that worked.
type queuedDagweave struct {
	mu    sync.Mutex
	queue []*connectorv1.Command

	sessions int
	attached chan struct{} // closed once the first stream is open
	release  chan struct{} // the test closes it after that stream's client has gone
	sent     chan struct{} // closed once the first stream has written into the void
}

func newQueuedDagweave(cmds ...*connectorv1.Command) *queuedDagweave {
	return &queuedDagweave{
		queue:    cmds,
		attached: make(chan struct{}),
		release:  make(chan struct{}),
		sent:     make(chan struct{}),
	}
}

// pending copies the rows still queued.
func (d *queuedDagweave) pending() []*connectorv1.Command {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]*connectorv1.Command, len(d.queue))
	copy(out, d.queue)
	return out
}

// retire drops a row, which is what dagweave's Delivered does today.
func (d *queuedDagweave) retire(commandID string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	kept := make([]*connectorv1.Command, 0, len(d.queue))
	for _, c := range d.queue {
		if c.GetCommandId() != commandID {
			kept = append(kept, c)
		}
	}
	d.queue = kept
}

func (d *queuedDagweave) Commands(
	ctx context.Context,
	req *connect.Request[connectorv1.CommandStreamRequest],
	stream *connect.ServerStream[connectorv1.Command],
) error {
	d.mu.Lock()
	d.sessions++
	first := d.sessions == 1
	d.mu.Unlock()

	if first {
		close(d.attached)
		<-d.release
	}
	for _, cmd := range d.pending() {
		// Ignored: into a connection the connector has left, this returns nil.
		_ = stream.Send(cmd)
		if !req.Msg.GetAcksCommands() {
			d.retire(cmd.GetCommandId())
		}
	}
	if first {
		close(d.sent)
	}
	<-ctx.Done()
	return nil
}

func (d *queuedDagweave) ReportStatus(
	_ context.Context,
	stream *connect.ClientStream[connectorv1.StatusUpdate],
) (*connect.Response[connectorv1.ReportStatusAck], error) {
	var n uint32
	for stream.Receive() {
		if msg := stream.Msg(); msg.GetCommandReceipt() != nil {
			d.retire(msg.GetCommandId())
		}
		n++
	}
	return connect.NewResponse(&connectorv1.ReportStatusAck{Accepted: n}), nil
}

func (d *queuedDagweave) Heartbeat(
	_ context.Context,
	_ *connect.Request[connectorv1.HeartbeatRequest],
) (*connect.Response[connectorv1.HeartbeatResponse], error) {
	return connect.NewResponse(&connectorv1.HeartbeatResponse{ServerTime: timestamppb.Now()}), nil
}

// TestACommandSentAtAGoneStreamReachesTheNextOne drives the reconnect
// directly: dagweave writes a SubmitWorkflow at a stream whose connector has
// already gone, and the run has to reach the cluster on the session that
// follows. Without the receipt nothing stopped dagweave retiring the row on its
// own Send, so the command was deleted unread, the queue behind it was empty and
// the run sat at PENDING with nothing left to redeliver.
func TestACommandSentAtAGoneStreamReachesTheNextOne(t *testing.T) {
	dw := newQueuedDagweave(&connectorv1.Command{
		CommandId: "cmd-lost-on-reconnect",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: "target-ns", ArgoInstanceId: "argo-a"},
				ManifestYaml: []byte(reconnectWorkflowYAML),
			},
		},
	})

	mux := http.NewServeMux()
	mux.Handle(connectorv1connect.NewConnectorServiceHandler(dw))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	k8s := fake.NewClientBuilder().WithScheme(reconnectScheme(t)).WithObjects(
		&connectorv1alpha1.ArgoConnection{
			ObjectMeta: metav1.ObjectMeta{Name: "argo-a", Namespace: "connector-system"},
			Spec: connectorv1alpha1.ArgoConnectionSpec{
				ArgoInstanceID: "argo-a",
				Namespaces:     []string{"target-ns"},
				Features:       connectorv1alpha1.FeatureToggles{Submit: true},
			},
		},
	).Build()

	r := &Runner{
		Client:            k8s,
		Executor:          executor.New(k8s, executor.NewClientResolver(k8s)),
		HTTPClient:        srv.Client(),
		Reporter:          defaultReporter{},
		HeartbeatInterval: time.Hour,
	}
	s := &session{
		connectorID: "connector-1",
		conn:        connectorv1connect.NewConnectorServiceClient(srv.Client(), srv.URL),
	}

	firstCtx, cutFirst := context.WithCancel(context.Background())
	firstDone := make(chan struct{})
	go func() { defer close(firstDone); _ = r.runSession(firstCtx, s, &backoff{}) }()

	<-dw.attached
	cutFirst()
	<-firstDone

	// Only now does dagweave write, at the stream whose connector has just gone.
	close(dw.release)
	<-dw.sent

	secondCtx, cutSecond := context.WithCancel(context.Background())
	secondDone := make(chan struct{})
	go func() { defer close(secondDone); _ = r.runSession(secondCtx, s, &backoff{}) }()
	// Ahead of srv.Close, which blocks on any stream the session still holds.
	t.Cleanup(func() { cutSecond(); <-secondDone })

	waitUntil(t, "the submit dagweave sent at the gone stream to reach the cluster", func() bool {
		wf := &unstructured.Unstructured{}
		wf.SetGroupVersionKind(argo.GroupVersion.WithKind("Workflow"))
		key := types.NamespacedName{Namespace: "target-ns", Name: "reconnect-wf"}
		return k8s.Get(context.Background(), key, wf) == nil
	})
	waitUntil(t, "the receipt to retire the queued command", func() bool {
		return len(dw.pending()) == 0
	})
}

// reconnectScheme knows the Argo GVKs the executor writes and the CRD the resolver reads.
func reconnectScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := argo.AddToScheme(s); err != nil {
		t.Fatalf("register argo scheme: %v", err)
	}
	if err := connectorv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("register connector scheme: %v", err)
	}
	return s
}

// waitUntil polls cond until it holds, failing the test if it never does.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
