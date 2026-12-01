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
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
	"github.com/dagweave/connector/internal/auth"
	"github.com/dagweave/connector/internal/executor"
)

// Only the apply/delete mutations get an apply_result ack;
// SubmitWorkflow and ListResources flow back through their own paths.
func TestIsApplyOrDeleteCommand(t *testing.T) {
	cases := []struct {
		name string
		cmd  *connectorv1.Command
		want bool
	}{
		{"apply wft", &connectorv1.Command{Payload: &connectorv1.Command_ApplyWorkflowTemplate{ApplyWorkflowTemplate: &connectorv1.ApplyWorkflowTemplate{}}}, true},
		{"apply cron", &connectorv1.Command{Payload: &connectorv1.Command_ApplyCronWorkflow{ApplyCronWorkflow: &connectorv1.ApplyCronWorkflow{}}}, true},
		{"delete", &connectorv1.Command{Payload: &connectorv1.Command_DeleteResource{DeleteResource: &connectorv1.DeleteResource{}}}, true},
		{"retry", &connectorv1.Command{Payload: &connectorv1.Command_RetryWorkflow{RetryWorkflow: &connectorv1.RetryWorkflow{}}}, true},
		{"resume", &connectorv1.Command{Payload: &connectorv1.Command_ResumeWorkflow{ResumeWorkflow: &connectorv1.ResumeWorkflow{}}}, true},
		{"submit", &connectorv1.Command{Payload: &connectorv1.Command_SubmitWorkflow{SubmitWorkflow: &connectorv1.SubmitWorkflow{}}}, false},
		{"list", &connectorv1.Command{Payload: &connectorv1.Command_ListResources{ListResources: &connectorv1.ListResources{}}}, false},
	}
	for _, tc := range cases {
		if got := isApplyOrDeleteCommand(tc.cmd); got != tc.want {
			t.Errorf("%s: isApplyOrDeleteCommand = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A retry or resume acts on a run that already reports, so only an apply ack comes back and no dispatch report.
func TestIsRunControlCommand(t *testing.T) {
	retry := &connectorv1.Command{Payload: &connectorv1.Command_RetryWorkflow{RetryWorkflow: &connectorv1.RetryWorkflow{}}}
	resume := &connectorv1.Command{Payload: &connectorv1.Command_ResumeWorkflow{ResumeWorkflow: &connectorv1.ResumeWorkflow{}}}
	apply := &connectorv1.Command{Payload: &connectorv1.Command_ApplyWorkflowTemplate{ApplyWorkflowTemplate: &connectorv1.ApplyWorkflowTemplate{}}}
	if !isRunControlCommand(retry) || !isRunControlCommand(resume) || isRunControlCommand(apply) {
		t.Fatal("isRunControlCommand must be true for retry and resume only")
	}
}

// applyResultUpdate echoes command_id and reports ok+identity on success, ok=false
// with the dispatch error on failure.
func TestApplyResultUpdate(t *testing.T) {
	cmd := &connectorv1.Command{
		CommandId: "cmd-1",
		Payload:   &connectorv1.Command_ApplyWorkflowTemplate{ApplyWorkflowTemplate: &connectorv1.ApplyWorkflowTemplate{}},
	}

	ok := applyResultUpdate(cmd, executor.Result{
		Action: executor.ActionCreated, Kind: "WorkflowTemplate", Name: "backing-v1", Namespace: "ns",
	}, nil)
	if ok.GetCommandId() != "cmd-1" {
		t.Fatalf("command id = %q, want cmd-1", ok.GetCommandId())
	}
	ar := ok.GetApplyResult()
	if ar == nil || !ar.GetOk() || ar.GetError() != "" {
		t.Fatalf("success ack = %+v, want ok with no error", ar)
	}
	if ar.GetKind() != "WorkflowTemplate" || ar.GetName() != "backing-v1" || ar.GetNamespace() != "ns" || ar.GetAction() != "created" {
		t.Fatalf("success ack identity = %+v", ar)
	}

	fail := applyResultUpdate(cmd, executor.Result{}, errors.New("submit disabled"))
	far := fail.GetApplyResult()
	if far == nil || far.GetOk() || far.GetError() != "submit disabled" {
		t.Fatalf("failure ack = %+v, want ok=false carrying the error", far)
	}
}

// Half-closing on a context the session already cancelled loses the ack, leaving the pump's count with nothing to check.
func TestStatusAckSurvivesSessionTeardown(t *testing.T) {
	proc := connectorv1connect.ConnectorServiceReportStatusProcedure
	mux := http.NewServeMux()
	mux.Handle(proc, connect.NewClientStreamHandler(proc,
		func(_ context.Context, s *connect.ClientStream[connectorv1.StatusUpdate]) (*connect.Response[connectorv1.ReportStatusAck], error) {
			var n uint32
			for s.Receive() {
				n++
			}
			if err := s.Err(); err != nil {
				return nil, connect.NewError(connect.CodeInternal, err)
			}
			return connect.NewResponse(&connectorv1.ReportStatusAck{Accepted: n}), nil
		},
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := connect.NewClient[connectorv1.StatusUpdate, connectorv1.ReportStatusAck](srv.Client(), srv.URL+proc)

	// Mirrors runSession: the stream's context outlives the pump's.
	rctx, closeReport := context.WithCancel(context.Background())
	defer closeReport()
	stream := client.CallClientStream(rctx)

	statusCh := make(chan *connectorv1.StatusUpdate, 3)
	for _, id := range []string{"cmd-1", "cmd-2", "cmd-3"} {
		statusCh <- &connectorv1.StatusUpdate{CommandId: id}
	}

	pctx, cancelPump := context.WithCancel(context.Background())
	r := &Runner{}
	pumped := make(chan uint32, 1)
	go func() { pumped <- r.pumpStatus(pctx, cancelPump, stream, statusCh, &atomic.Bool{}) }()

	deadline := time.Now().Add(10 * time.Second)
	for len(statusCh) > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancelPump()

	sent := <-pumped
	if sent != 3 {
		t.Fatalf("pumpStatus reported %d sent, want 3", sent)
	}

	accepted, err := r.closeStatusStream(context.Background(), stream, closeReport, sent)
	if err != nil {
		t.Fatalf("half-close returned no ack, so nothing could be compared: %v", err)
	}
	if accepted != sent {
		t.Fatalf("dagweave acked %d updates, want %d", accepted, sent)
	}
}

// An idle session must still hold an authenticated status stream.
//
// connect-go does not put a client stream's HTTP request on the wire until the
// first message, so the assertion the interceptor stamps at construction travels
// with whatever message goes first. If that is a command receipt twenty-two
// minutes into the session, against a five-minute TTL, dagweave refuses the
// stream at open with "token has invalid claims: token is expired". Every
// update the connector then writes is discarded and the run row stays PENDING
// for good.
//
// The timings here are the same shape a thousand times faster: a one-second TTL
// and a two-second idle gap. Verification runs with no leeway so the gap is the
// only thing under test.
func TestStatusStreamAuthenticatesWhileTheSessionIsIdle(t *testing.T) {
	const (
		tokenTTL = 1 * time.Second
		idleGap  = 2 * time.Second
	)

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate connector keypair: %v", err)
	}
	const connectorID = "ff6a587027fef8d1"
	lookup := func(id string) (ed25519.PublicKey, bool) {
		return pub, id == connectorID
	}

	proc := connectorv1connect.ConnectorServiceReportStatusProcedure
	mux := http.NewServeMux()
	mux.Handle(proc, connect.NewClientStreamHandler(proc,
		func(_ context.Context, s *connect.ClientStream[connectorv1.StatusUpdate]) (*connect.Response[connectorv1.ReportStatusAck], error) {
			var n uint32
			for s.Receive() {
				n++
			}
			if err := s.Err(); err != nil {
				return nil, connect.NewError(connect.CodeInternal, err)
			}
			return connect.NewResponse(&connectorv1.ReportStatusAck{Accepted: n}), nil
		},
		connect.WithInterceptors(&testBearerVerifier{lookup: lookup}),
	))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	ts := auth.NewTokenSource(connectorID, priv, auth.WithTTL(tokenTTL))
	s := &session{
		connectorID: connectorID,
		conn: connectorv1connect.NewConnectorServiceClient(srv.Client(), srv.URL,
			connect.WithInterceptors(auth.NewClientInterceptor(ts))),
	}

	r := &Runner{}
	rctx, closeReport := context.WithCancel(context.Background())
	defer closeReport()
	stream := r.openStatusStream(rctx, s)

	// The session has nothing to report yet.
	time.Sleep(idleGap)

	if err := stream.Send(&connectorv1.StatusUpdate{CommandId: "504f4166ab1ff58093e2a2b795d1cdee"}); err != nil {
		t.Fatalf("first status update on an idle session was refused: %v", err)
	}

	accepted, err := r.closeStatusStream(context.Background(), stream, closeReport, 1)
	if err != nil {
		if strings.Contains(err.Error(), "token is expired") {
			t.Fatalf("dagweave refused the whole status stream as expired, so the run stays PENDING: %v", err)
		}
		t.Fatalf("half-close returned no ack: %v", err)
	}
	if accepted != 1 {
		t.Fatalf("dagweave accepted %d updates, want 1", accepted)
	}
}

// testBearerVerifier is dagweave's stream-open check with the clock-skew
// allowance removed, so the idle gap above is what decides the outcome.
type testBearerVerifier struct {
	lookup func(connectorID string) (ed25519.PublicKey, bool)
}

func (v *testBearerVerifier) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc { return next }

func (v *testBearerVerifier) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (v *testBearerVerifier) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		token := strings.TrimPrefix(conn.RequestHeader().Get("Authorization"), "Bearer ")
		if _, err := auth.VerifyAssertion(token, v.lookup, auth.WithLeeway(0)); err != nil {
			return connect.NewError(connect.CodeUnauthenticated, err)
		}
		return next(ctx, conn)
	}
}
