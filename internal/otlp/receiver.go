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

package otlp

import (
	"context"
	"fmt"
	"net"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Limits on what one caller may do. The endpoint takes no credentials, so any
// pod that can route to the Service can reach it, and these are what keep a
// noisy or hostile neighbour from turning that into a memory problem.
const (
	// maxExportBytes matches the OTLP default receive limit. An Argo batch of
	// 512 spans is far under it.
	maxExportBytes = 4 << 20
	// maxStreams bounds concurrent in-flight exports on one connection.
	maxStreams = 32
	// minKeepalive refuses clients that ping harder than this.
	minKeepalive = 30 * time.Second
	// maxConnectionIdle drops a connection nobody is exporting on.
	maxConnectionIdle = 10 * time.Minute
)

var (
	spansReceived = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "connector_otlp_spans_received_total",
		Help: "Trace spans accepted by the in-cluster OTLP receiver.",
	})
	spansDropped = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "connector_otlp_spans_dropped_total",
		Help: "Trace spans the OTLP receiver could not turn into a node segment.",
	}, []string{"reason"})
)

func init() {
	metrics.Registry.MustRegister(spansReceived, spansDropped)
}

// Receiver serves the OTLP trace service so Argo can export straight to the
// connector, with no tracing backend in the cluster at all. It listens, which
// nothing else in the connector does; the chart keeps that reachable from inside
// the cluster only, with a ClusterIP Service and no Ingress, so the cluster's
// firewall rules do not move.
type Receiver struct {
	// Addr is the listen address, e.g. ":4317". Required.
	Addr string

	// Aggregator receives every span. Required.
	Aggregator *Aggregator

	coltracepb.UnimplementedTraceServiceServer
}

// NeedLeaderElection keeps the listener on the elected replica only. The status
// watcher that reads the totals is leader-only too, so a standby that accepted
// spans would bank them where nothing reads them. A client that reaches a
// standby gets a refused connection and re-dials the Service, which lands it on
// the leader.
func (r *Receiver) NeedLeaderElection() bool { return true }

// Start runs the gRPC server until ctx is cancelled, satisfying
// manager.Runnable. Only the trace service is registered: no reflection and no
// health service, so an unwelcome caller cannot ask what else is here.
func (r *Receiver) Start(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("otlp")

	agg := r.Aggregator
	agg.mu.Lock()
	agg.onEvicted = func() { spansDropped.WithLabelValues("capacity").Inc() }
	agg.onUnowned = func() { spansDropped.WithLabelValues("unattributed").Inc() }
	agg.mu.Unlock()

	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", r.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", r.Addr, err)
	}

	srv := grpc.NewServer(
		grpc.MaxRecvMsgSize(maxExportBytes),
		grpc.MaxConcurrentStreams(maxStreams),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: minKeepalive}),
		grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionIdle: maxConnectionIdle}),
	)
	coltracepb.RegisterTraceServiceServer(srv, r)

	log.Info("OTLP trace receiver listening", "addr", r.Addr,
		"reachable", "in-cluster only, no inbound path from outside the cluster")

	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		srv.GracefulStop()
		close(done)
	}()
	if err := srv.Serve(ln); err != nil {
		return fmt.Errorf("serve OTLP: %w", err)
	}
	<-done
	return nil
}

// Export takes a batch of spans and says nothing about them. The reply is
// empty: a caller learns whether the connector is up, never what it knows about
// any workflow.
func (r *Receiver) Export(
	_ context.Context,
	req *coltracepb.ExportTraceServiceRequest,
) (*coltracepb.ExportTraceServiceResponse, error) {
	before, _, _, _ := r.Aggregator.Stats()
	r.Aggregator.Consume(req.GetResourceSpans())
	after, _, _, _ := r.Aggregator.Stats()
	spansReceived.Add(float64(after - before))
	return &coltracepb.ExportTraceServiceResponse{}, nil
}
