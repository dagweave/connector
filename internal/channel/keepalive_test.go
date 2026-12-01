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
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
	"github.com/dagweave/connector/internal/executor"
)

// keepaliveDagweave sends one keepalive down a stream that asked for them and
// records everything that comes back up.
type keepaliveDagweave struct {
	mu      sync.Mutex
	asked   bool
	updates []*connectorv1.StatusUpdate
}

func (d *keepaliveDagweave) Commands(
	ctx context.Context,
	req *connect.Request[connectorv1.CommandStreamRequest],
	stream *connect.ServerStream[connectorv1.Command],
) error {
	d.mu.Lock()
	d.asked = req.Msg.GetWantsKeepalive()
	d.mu.Unlock()
	if req.Msg.GetWantsKeepalive() {
		if err := stream.Send(&connectorv1.Command{Payload: &connectorv1.Command_Keepalive{Keepalive: &connectorv1.Keepalive{}}}); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return nil
}

func (d *keepaliveDagweave) ReportStatus(
	_ context.Context,
	stream *connect.ClientStream[connectorv1.StatusUpdate],
) (*connect.Response[connectorv1.ReportStatusAck], error) {
	for stream.Receive() {
		d.mu.Lock()
		d.updates = append(d.updates, stream.Msg())
		d.mu.Unlock()
	}
	return connect.NewResponse(&connectorv1.ReportStatusAck{}), nil
}

func (d *keepaliveDagweave) Heartbeat(
	_ context.Context,
	_ *connect.Request[connectorv1.HeartbeatRequest],
) (*connect.Response[connectorv1.HeartbeatResponse], error) {
	return connect.NewResponse(&connectorv1.HeartbeatResponse{ServerTime: timestamppb.Now()}), nil
}

func (d *keepaliveDagweave) snapshot() (bool, []*connectorv1.StatusUpdate) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.asked, append([]*connectorv1.StatusUpdate(nil), d.updates...)
}

// TestKeepalivesKeepBothStreamsBusy checks the connector asks for keepalives on
// Commands, answers one with nothing at all, and once it has seen one keeps
// ReportStatus from sitting idle.
func TestKeepalivesKeepBothStreamsBusy(t *testing.T) {
	was := statusKeepaliveInterval
	statusKeepaliveInterval = 50 * time.Millisecond
	t.Cleanup(func() { statusKeepaliveInterval = was })

	dw := &keepaliveDagweave{}
	mux := http.NewServeMux()
	mux.Handle(connectorv1connect.NewConnectorServiceHandler(dw))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	k8s := fake.NewClientBuilder().WithScheme(reconnectScheme(t)).Build()
	r := &Runner{
		Client:            k8s,
		Executor:          executor.New(k8s, executor.NewClientResolver(k8s)),
		HTTPClient:        srv.Client(),
		Reporter:          defaultReporter{},
		HeartbeatInterval: time.Hour,
	}
	s := &session{connectorID: "connector-1", conn: connectorv1connect.NewConnectorServiceClient(srv.Client(), srv.URL)}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = r.runSession(ctx, s, &backoff{}) }()
	t.Cleanup(func() { cancel(); <-done })

	waitUntil(t, "status keepalives on an idle ReportStatus stream", func() bool {
		_, got := dw.snapshot()
		n := 0
		for _, u := range got {
			if u.GetKeepalive() != nil {
				n++
			}
		}
		return n >= 2
	})
	asked, got := dw.snapshot()
	if !asked {
		t.Fatal("the Commands stream did not set wants_keepalive")
	}
	for _, u := range got {
		if u.GetKeepalive() == nil {
			t.Fatalf("the keepalive command drew a reply: %v", u)
		}
	}
}
