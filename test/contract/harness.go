// Package contract runs the real connector Runner against the real dagweave
// ConnectorService handler. Each repo otherwise tests against its own fake of the
// other, so two fakes can drift the same way and neither suite notices.
//
// It is a separate Go module because neither repo may depend on the other, which
// also keeps it invisible to `go build ./...`. dagweave is reached through a
// go.work that `make contract-test` writes from DAGWEAVE_DIR, so the tree under
// test is one somebody named and not whatever sits beside this checkout.
package contract

import (
	"net/http"
	"sync"

	dwapi "github.com/dagweave/dagweave/api"
	dwauth "github.com/dagweave/dagweave/auth"
	dwstore "github.com/dagweave/dagweave/store"
)

// One dagweave process; restarting it means building a second one over the same store.
type dagweave struct {
	dispatcher *dwapi.Dispatcher
	handler    http.Handler
}

// Mounts the contract through OuterHandler so the bearer interceptor is the real one.
func newDagweave(st *dwstore.Memory) *dagweave {
	dispatcher := dwapi.NewDispatcher()
	// The durable queue a restart restores undelivered mutations from.
	dispatcher.Store = st

	sessions := dwauth.NewMemoryStore()
	srv := &dwapi.Server{
		Store:      st,
		Connectors: st,
		Runs:       st,
		Dispatcher: dispatcher,
		Auth: &dwapi.Auth{
			Sessions: dwauth.NewSessions(sessions, 0),
			Store:    sessions,
		},
	}
	svc := dwapi.NewConnectorService(st, st, dispatcher, nil)
	return &dagweave{dispatcher: dispatcher, handler: srv.OuterHandler(svc)}
}

// Lets the test replace dagweave without moving the endpoint the connector dialled once.
type swappableHandler struct {
	mu      sync.Mutex
	current http.Handler
}

func (s *swappableHandler) serve(h http.Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.current = h
}

func (s *swappableHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	h := s.current
	s.mu.Unlock()
	h.ServeHTTP(w, r)
}

// A dagweave that is down, so the reconnect loop has something to fail against.
var unavailableHandler = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusServiceUnavailable)
})
