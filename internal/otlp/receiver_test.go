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
	"net"
	"testing"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// freePort borrows a port from the kernel and hands it back, which is close
// enough for a loopback test and keeps Start's signature unchanged.
func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("release port: %v", err)
	}
	return addr
}

// grpc.NewClient is lazy, so without this the first Export is what meets the unbound port.
func waitListening(t *testing.T, addr string, errCh <-chan error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case err := <-errCh:
			t.Fatalf("receiver stopped before it accepted anything: %v", err)
		default:
		}
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("receiver never accepted on %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// serve starts a Receiver and returns a connection to it.
func serve(t *testing.T, agg *Aggregator) *grpc.ClientConn {
	t.Helper()
	addr := freePort(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	errCh := make(chan error, 1)
	go func() { errCh <- (&Receiver{Addr: addr, Aggregator: agg}).Start(ctx) }()
	waitListening(t, addr, errCh)

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		cancel()
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("receiver stopped with: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("receiver did not stop when its context was cancelled")
		}
	})
	return conn
}

// TestExportOverGRPCReachesTheAggregator walks the real path: an OTLP client
// posting to the real service name Argo's exporter uses, and a node breakdown
// coming out the other side.
func TestExportOverGRPCReachesTheAggregator(t *testing.T) {
	agg := NewAggregator()
	client := coltracepb.NewTraceServiceClient(serve(t, agg))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := client.Export(ctx, &coltracepb.ExportTraceServiceRequest{
		ResourceSpans: export(span(spanCreateWorkflowPod, "s1", "n", "wf-1", 400*time.Millisecond)),
	})
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	if d := agg.Segments("wf-1").GetPodCreation().AsDuration(); d != 400*time.Millisecond {
		t.Errorf("pod creation = %v, want 400ms", d)
	}
}

// TestOnlyTheTraceServiceIsServed is a security assertion. The endpoint takes no
// credentials, so the smaller its surface the better: a caller asking for the
// metrics or logs service, or for reflection, gets told the method is unknown.
func TestOnlyTheTraceServiceIsServed(t *testing.T) {
	conn := serve(t, NewAggregator())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := coltracepb.NewTraceServiceClient(conn).Export(ctx, &coltracepb.ExportTraceServiceRequest{}); err != nil {
		t.Fatalf("trace export should be served: %v", err)
	}

	unwanted := []string{
		"/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
		"/opentelemetry.proto.collector.logs.v1.LogsService/Export",
		"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
		"/grpc.health.v1.Health/Check",
	}
	for _, method := range unwanted {
		err := conn.Invoke(ctx, method, &coltracepb.ExportTraceServiceRequest{}, &coltracepb.ExportTraceServiceResponse{})
		if status.Code(err) != codes.Unimplemented {
			t.Errorf("%s answered with %v, want Unimplemented", method, err)
		}
	}
}

// TestExportRevealsNothing proves the reply is empty. A pod that can reach this
// port learns only that the connector is alive, never what it knows about any
// workflow in the cluster.
func TestExportRevealsNothing(t *testing.T) {
	agg := NewAggregator()
	client := coltracepb.NewTraceServiceClient(serve(t, agg))
	agg.Consume(export(span(spanCreateWorkflowPod, "s1", "n", "secret-wf-1", time.Second)))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := client.Export(ctx, &coltracepb.ExportTraceServiceRequest{})
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	if resp.GetPartialSuccess().GetRejectedSpans() != 0 || resp.GetPartialSuccess().GetErrorMessage() != "" {
		t.Errorf("reply carried %v, want an empty acknowledgement", resp)
	}
	if got := len(resp.String()); got != 0 {
		t.Errorf("reply serialised to %q, want empty", resp.String())
	}
}

// TestReceiverRunsOnTheLeaderOnly pins the invariant that keeps spans and the
// watcher that reads them in the same process. A standby accepting spans would
// bank them where nothing reports them.
func TestReceiverRunsOnTheLeaderOnly(t *testing.T) {
	if !(&Receiver{}).NeedLeaderElection() {
		t.Error("receiver would run on standby replicas, stranding their spans")
	}
}

// TestBadAddressFailsLoudly keeps a typo in the chart from starting a connector
// that looks healthy and receives nothing.
func TestBadAddressFailsLoudly(t *testing.T) {
	err := (&Receiver{Addr: "not-an-address", Aggregator: NewAggregator()}).Start(context.Background())
	if err == nil {
		t.Fatal("started on an address that cannot be parsed")
	}
	if s, ok := status.FromError(err); ok && s.Code() == codes.OK {
		t.Errorf("error carried an OK status: %v", err)
	}
}
