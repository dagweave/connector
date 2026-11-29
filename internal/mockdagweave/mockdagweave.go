// Package mockdagweave is a stand-in for the dagweave-core backend that the
// connector talks to. The real backend does not exist yet, so tests and local
// runs point the connector at this server instead.
//
// It serves GET /healthz -> 200 alongside in-memory stub implementations of the
// connector<->dagweave Connect contract (EnrollmentService and
// ConnectorService). The stubs record every call and return canned responses,
// and expose hooks (EnqueueCommand plus the recorded-call accessors) so tests
// can drive the contract end-to-end. This keeps the mock in lockstep with the
// real dagweave contract defined in proto/dagweave/connector/v1.
package mockdagweave

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"net/http"
	"sync"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/timestamppb"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
)

// Service is the in-memory stub backend. It implements the EnrollmentService
// and ConnectorService Connect handlers, records what it receives, and streams
// back queued commands. It is safe for concurrent use.
type Service struct {
	mu           sync.Mutex
	connectorSeq int
	enrollments  []*connectorv1.EnrollRequest
	heartbeats   []*connectorv1.HeartbeatRequest
	statuses     []*connectorv1.StatusUpdate
	// One per opened Commands stream. The capability flags a connector promises
	// ride this message, so what it claims is only observable here.
	commandStreams []*connectorv1.CommandStreamRequest

	// pubKeys is the in-memory registry of enrolled connector public keys,
	// keyed by the connector id minted at Enroll. The verifier interceptor
	// checks assertions against it.
	pubKeys map[string]ed25519.PublicKey

	// commands buffers commands to stream down to a connector that has an open
	// Commands stream. Buffered so tests can enqueue before the stream opens.
	commands chan *connectorv1.Command

	// rejectEnroll, when set, is what Enroll returns instead of an id.
	rejectEnroll error
}

// RejectEnrollments makes Enroll return err until it is called again with nil,
// the way dagweave refuses an expired or spent token.
func (s *Service) RejectEnrollments(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rejectEnroll = err
}

// ForgetConnectors drops every enrolled key, as a dagweave database that lost
// its connector records would.
func (s *Service) ForgetConnectors() {
	s.mu.Lock()
	defer s.mu.Unlock()
	clear(s.pubKeys)
}

// NewService returns a ready-to-use stub backend.
func NewService() *Service {
	return &Service{
		commands: make(chan *connectorv1.Command, 16),
		pubKeys:  make(map[string]ed25519.PublicKey),
	}
}

// EnqueueCommand queues a command to be streamed down the next/open Commands
// stream. Non-blocking up to the channel's buffer.
func (s *Service) EnqueueCommand(cmd *connectorv1.Command) {
	s.commands <- cmd
}

// Enrollments returns a copy of the EnrollRequests received so far.
func (s *Service) Enrollments() []*connectorv1.EnrollRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*connectorv1.EnrollRequest, len(s.enrollments))
	copy(out, s.enrollments)
	return out
}

// CommandStreams returns a copy of the CommandStreamRequests received so far.
func (s *Service) CommandStreams() []*connectorv1.CommandStreamRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*connectorv1.CommandStreamRequest, len(s.commandStreams))
	copy(out, s.commandStreams)
	return out
}

// Heartbeats returns a copy of the HeartbeatRequests received so far.
func (s *Service) Heartbeats() []*connectorv1.HeartbeatRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*connectorv1.HeartbeatRequest, len(s.heartbeats))
	copy(out, s.heartbeats)
	return out
}

// StatusUpdates returns a copy of the StatusUpdates received so far.
func (s *Service) StatusUpdates() []*connectorv1.StatusUpdate {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*connectorv1.StatusUpdate, len(s.statuses))
	copy(out, s.statuses)
	return out
}

// Enroll records the request and hands back a freshly minted connector id.
//
// SECURITY (reference implementation; the real backend must enforce these, see
// docs/security.md): this mock accepts any enrollment token and trusts the
// connector_id supplied in later request bodies. The real backend must (1) validate
// the enrollment token as a single-use, expiring secret bound to its account, and
// (2) derive the caller's identity from the verified assertion subject (see
// Verifier) and reject any request whose body connector_id differs. Otherwise one
// connector can act as another.
func (s *Service) Enroll(
	_ context.Context,
	req *connect.Request[connectorv1.EnrollRequest],
) (*connect.Response[connectorv1.EnrollResponse], error) {
	s.mu.Lock()
	s.enrollments = append(s.enrollments, req.Msg)
	if s.rejectEnroll != nil {
		err := s.rejectEnroll
		s.mu.Unlock()
		return nil, err
	}
	s.connectorSeq++
	id := fmt.Sprintf("connector-%d", s.connectorSeq)
	// Register the presented public key so later authenticated calls from this
	// connector id can be verified.
	s.pubKeys[id] = ed25519.PublicKey(req.Msg.GetConnectorPublicKey())
	s.mu.Unlock()

	return connect.NewResponse(&connectorv1.EnrollResponse{
		ConnectorId: id,
		Accepted:    true,
		Message:     "enrolled",
	}), nil
}

// Commands streams queued commands down to the connector, then holds the stream
// open until the client disconnects.
func (s *Service) Commands(
	ctx context.Context,
	req *connect.Request[connectorv1.CommandStreamRequest],
	stream *connect.ServerStream[connectorv1.Command],
) error {
	s.mu.Lock()
	s.commandStreams = append(s.commandStreams, req.Msg)
	s.mu.Unlock()
	for {
		select {
		case <-ctx.Done():
			return nil
		case cmd := <-s.commands:
			if err := stream.Send(cmd); err != nil {
				return err
			}
		}
	}
}

// ReportStatus drains the client stream, recording every update, and acks with
// the count it accepted.
func (s *Service) ReportStatus(
	_ context.Context,
	stream *connect.ClientStream[connectorv1.StatusUpdate],
) (*connect.Response[connectorv1.ReportStatusAck], error) {
	var n uint32
	for stream.Receive() {
		s.mu.Lock()
		s.statuses = append(s.statuses, stream.Msg())
		s.mu.Unlock()
		n++
	}
	if err := stream.Err(); err != nil {
		return nil, connect.NewError(connect.CodeInternal, err)
	}
	return connect.NewResponse(&connectorv1.ReportStatusAck{Accepted: n}), nil
}

// Heartbeat records the heartbeat and echoes the current server time.
func (s *Service) Heartbeat(
	_ context.Context,
	req *connect.Request[connectorv1.HeartbeatRequest],
) (*connect.Response[connectorv1.HeartbeatResponse], error) {
	s.mu.Lock()
	s.heartbeats = append(s.heartbeats, req.Msg)
	s.mu.Unlock()

	return connect.NewResponse(&connectorv1.HeartbeatResponse{
		ServerTime: timestamppb.Now(),
	}), nil
}

// Handler builds the HTTP handler for the mock backend: /healthz plus the
// EnrollmentService and ConnectorService Connect endpoints backed by s.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// Enroll is the unauthenticated bootstrap: no verifier interceptor.
	enrollPath, enrollHandler := connectorv1connect.NewEnrollmentServiceHandler(s)
	mux.Handle(enrollPath, enrollHandler)

	// Every ConnectorService call must carry a valid signed assertion.
	connPath, connHandler := connectorv1connect.NewConnectorServiceHandler(
		s,
		connect.WithInterceptors(s.Verifier()),
	)
	mux.Handle(connPath, connHandler)

	return mux
}

// Server is the mock dagweave backend wrapped in an http.Server.
type Server struct {
	// Service is the stub backend; exposed so callers/tests can enqueue commands
	// and inspect recorded calls.
	Service *Service
	mux     *http.Server
}

// New returns a Server that listens on addr (e.g. ":8080").
func New(addr string) *Server {
	svc := NewService()
	return &Server{
		Service: svc,
		mux: &http.Server{
			Addr:              addr,
			Handler:           svc.Handler(),
			ReadHeaderTimeout: 10 * time.Second,
		},
	}
}

// ListenAndServe starts the server and blocks until it stops.
func (s *Server) ListenAndServe() error {
	return s.mux.ListenAndServe()
}
