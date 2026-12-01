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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
	"github.com/dagweave/connector/internal/executor"
)

// rolloutDagweave cancels the first Commands stream the way a rolling app does, then accepts later ones and never answers.
type rolloutDagweave struct {
	keepaliveDagweave
	opens atomic.Int32
}

func (d *rolloutDagweave) Commands(
	ctx context.Context,
	_ *connect.Request[connectorv1.CommandStreamRequest],
	stream *connect.ServerStream[connectorv1.Command],
) error {
	if d.opens.Add(1) == 1 {
		_ = stream.Send(&connectorv1.Command{Payload: &connectorv1.Command_Keepalive{Keepalive: &connectorv1.Keepalive{}}})
		panic(http.ErrAbortHandler)
	}
	<-ctx.Done()
	return nil
}

func newRolloutRunner(t *testing.T, dw *rolloutDagweave) (*Runner, *session) {
	t.Helper()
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
	return r, &session{connectorID: "connector-1", conn: connectorv1connect.NewConnectorServiceClient(srv.Client(), srv.URL)}
}

// TestReconnectToASilentServerEndsTheSession covers a hang: the stream is cancelled, the next one is accepted and never answered.
func TestReconnectToASilentServerEndsTheSession(t *testing.T) {
	was := commandsIdleTimeout
	commandsIdleTimeout = 200 * time.Millisecond
	t.Cleanup(func() { commandsIdleTimeout = was })

	dw := &rolloutDagweave{}
	r, s := newRolloutRunner(t, dw)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	if err := r.runSession(ctx, s, &backoff{}); err == nil {
		t.Fatal("the cancelled stream ended the session cleanly")
	}

	done := make(chan error, 1)
	go func() { done <- r.runSession(ctx, s, &backoff{}) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a silent stream ended the session cleanly")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the session sat on a stream that never answered")
	}
}

func TestHealthCheckFailsAfterTheStreamGoesQuiet(t *testing.T) {
	was := streamDeadAfter
	streamDeadAfter = 50 * time.Millisecond
	t.Cleanup(func() { streamDeadAfter = was })

	r := &Runner{}
	if err := r.HealthCheck(nil); err != nil {
		t.Fatalf("a replica that never enrolled failed: %v", err)
	}
	r.heardAt.Store(time.Now().UnixNano())
	if err := r.HealthCheck(nil); err != nil {
		t.Fatalf("a stream just heard from failed: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := r.HealthCheck(nil); err == nil {
		t.Fatal("a stream silent past the limit passed")
	}
}
