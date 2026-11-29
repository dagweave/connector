package auth

import (
	"context"

	"connectrpc.com/connect"
)

// authHeader is the HTTP header carrying the bearer assertion.
const authHeader = "Authorization"

// bearerPrefix precedes the assertion in the Authorization header value.
const bearerPrefix = "Bearer "

// NewClientInterceptor returns a connect.Interceptor that attaches a freshly
// minted `Authorization: Bearer <assertion>` header to every outbound RPC
// (unary and streaming). It only acts on client-side calls.
func NewClientInterceptor(ts *TokenSource) connect.Interceptor {
	return &clientInterceptor{ts: ts}
}

type clientInterceptor struct {
	ts *TokenSource
}

func (i *clientInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if req.Spec().IsClient {
			tok, err := i.ts.Token()
			if err != nil {
				return nil, connect.NewError(connect.CodeUnauthenticated, err)
			}
			req.Header().Set(authHeader, bearerPrefix+tok)
		}
		return next(ctx, req)
	}
}

func (i *clientInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		// Minting an EdDSA JWT does not fail in practice; on the off chance it
		// does, leave the header unset and let the server reject the call.
		if tok, err := i.ts.Token(); err == nil {
			conn.RequestHeader().Set(authHeader, bearerPrefix+tok)
		}
		return conn
	}
}

func (i *clientInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	// Client interceptor: nothing to do on the handler side.
	return next
}
