package engine

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const testLeases = "/apis/coordination.k8s.io/v1/namespaces/default/leases"

// leaseAPIServer serves one Lease and can hold every request until a deadline, the way k3s does while the disk stalls.
type leaseAPIServer struct {
	mu          sync.Mutex
	lease       *coordinationv1.Lease
	version     int
	stallUntil  time.Time
	renewedLate chan struct{}
	lateOnce    sync.Once
}

func (s *leaseAPIServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, testLeases) {
		http.NotFound(w, r)
		return
	}
	s.mu.Lock()
	until := s.stallUntil
	s.mu.Unlock()
	select {
	case <-time.After(time.Until(until)):
	case <-r.Context().Done():
	}
	if r.Context().Err() != nil {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.Method == http.MethodGet {
		if s.lease == nil {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(s.lease)
		return
	}
	// client-go sends built-in types like Lease as protobuf, not JSON.
	body, _ := io.ReadAll(r.Body)
	obj, _, err := clientgoscheme.Codecs.UniversalDeserializer().Decode(body, nil, nil)
	lease, ok := obj.(*coordinationv1.Lease)
	if err != nil || !ok {
		http.Error(w, "not a Lease", http.StatusBadRequest)
		return
	}
	s.version++
	lease.APIVersion, lease.Kind, lease.ResourceVersion = "coordination.k8s.io/v1", "Lease", strconv.Itoa(s.version)
	s.lease = lease
	if r.Method == http.MethodPut && !until.IsZero() {
		s.lateOnce.Do(func() { close(s.renewedLate) })
	}
	if r.Method == http.MethodPost {
		w.WriteHeader(http.StatusCreated)
	}
	_ = json.NewEncoder(w).Encode(lease)
}

// With controller-runtime's own timings a 15s stall costs the lease at 10s and Start returns "leader election lost".
func TestAStalledApiserverDoesNotCostTheLease(t *testing.T) {
	srv := &leaseAPIServer{renewedLate: make(chan struct{})}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	mgr, err := ctrl.NewManager(&rest.Config{Host: ts.URL}, withLeaseTimings(ctrl.Options{
		Metrics:                 metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress:  "0",
		LeaderElection:          true,
		LeaderElectionID:        "stall-test",
		LeaderElectionNamespace: "default",
	}))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	stopped := make(chan error, 1)
	go func() { stopped <- mgr.Start(ctx) }()

	select {
	case <-mgr.Elected():
	case err := <-stopped:
		t.Fatalf("the manager stopped before it was elected: %v", err)
	case <-time.After(30 * time.Second):
		t.Fatal("the manager was never elected")
	}

	srv.mu.Lock()
	srv.stallUntil = time.Now().Add(15 * time.Second)
	srv.mu.Unlock()
	select {
	case <-srv.renewedLate:
	case err := <-stopped:
		t.Fatalf("a 15s apiserver stall ended the manager: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("no lease renewal landed after the stall")
	}
}

// A leader that cannot renew stops within RetryPeriod+RenewDeadline of its last renewal, and a standby may
// take the lease LeaseDuration after it saw that renewal. The leader has to be gone first.
func TestALeaderGivesUpBeforeAStandbyMayTakeOver(t *testing.T) {
	o := withLeaseTimings(ctrl.Options{})
	if *o.LeaseDuration <= *o.RetryPeriod+*o.RenewDeadline {
		t.Errorf("lease duration %s is not longer than retry period %s plus renew deadline %s",
			*o.LeaseDuration, *o.RetryPeriod, *o.RenewDeadline)
	}
}
