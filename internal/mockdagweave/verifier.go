package mockdagweave

import (
	"context"
	"crypto/ed25519"
	"errors"
	"net/http"
	"strings"

	"connectrpc.com/connect"

	"github.com/dagweave/connector/internal/auth"
)

// Verifier returns the reference server-side interceptor that authenticates
// ConnectorService calls. It extracts the `Authorization: Bearer <assertion>`
// header, verifies the assertion against the public key registered for the
// asserting connector id at Enroll, and rejects missing/expired/bad-signature
// tokens with connect.CodeUnauthenticated.
func (s *Service) Verifier() connect.Interceptor {
	return &verifier{lookup: s.publicKeyFor}
}

// publicKeyFor resolves the registered public key for a connector id.
func (s *Service) publicKeyFor(connectorID string) (ed25519.PublicKey, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pub, ok := s.pubKeys[connectorID]
	return pub, ok
}

type verifier struct {
	lookup func(connectorID string) (ed25519.PublicKey, bool)
}

func (v *verifier) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if req.Spec().IsClient {
			return next(ctx, req)
		}
		if err := v.check(req.Header()); err != nil {
			return nil, err
		}
		return next(ctx, req)
	}
}

func (v *verifier) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	// Server-side interceptor: nothing to do on the client side.
	return next
}

func (v *verifier) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		if err := v.check(conn.RequestHeader()); err != nil {
			return err
		}
		return next(ctx, conn)
	}
}

// check verifies the bearer assertion on an incoming request's headers.
func (v *verifier) check(h http.Header) error {
	authz := h.Get("Authorization")
	if !strings.HasPrefix(authz, "Bearer ") {
		return connect.NewError(connect.CodeUnauthenticated, errors.New("missing bearer assertion"))
	}
	token := strings.TrimPrefix(authz, "Bearer ")
	if _, err := auth.VerifyAssertion(token, v.lookup); err != nil {
		return connect.NewError(connect.CodeUnauthenticated, err)
	}
	return nil
}
