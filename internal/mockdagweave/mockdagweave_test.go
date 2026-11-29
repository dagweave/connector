package mockdagweave_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
	"github.com/dagweave/connector/internal/auth"
	"github.com/dagweave/connector/internal/mockdagweave"
)

// TestContractRoundTrip proves the connector<->dagweave contract compiles and
// works end-to-end in-process: a connect-go client drives every RPC against the
// mock backend over a real HTTP server.
func TestContractRoundTrip(t *testing.T) {
	svc := mockdagweave.NewService()
	server := httptest.NewServer(svc.Handler())
	defer server.Close()

	httpClient := server.Client()
	enrollClient := connectorv1connect.NewEnrollmentServiceClient(httpClient, server.URL)

	ctx := context.Background()

	// Enroll -> accepted with a connector id. Enrollment registers the
	// connector's real Ed25519 public key so later calls can be verified.
	kp, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	enrollResp, err := enrollClient.Enroll(ctx, connect.NewRequest(&connectorv1.EnrollRequest{
		EnrollmentToken:    "one-time-token",
		ConnectorPublicKey: kp.Public,
		ClusterId:          "cluster-abc",
		ConnectorVersion:   "v0.1.0",
	}))
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}
	if !enrollResp.Msg.Accepted {
		t.Fatalf("Enroll: accepted = false, message = %q", enrollResp.Msg.Message)
	}
	connectorID := enrollResp.Msg.ConnectorId
	if connectorID == "" {
		t.Fatal("Enroll: empty connector_id on accepted enrollment")
	}
	if got := svc.Enrollments(); len(got) != 1 || got[0].EnrollmentToken != "one-time-token" {
		t.Fatalf("Enroll: recorded = %+v", got)
	}

	// ConnectorService now requires signed assertions; build a client that
	// attaches them.
	tokens := auth.NewTokenSource(connectorID, kp.Private)
	connClient := connectorv1connect.NewConnectorServiceClient(
		httpClient, server.URL,
		connect.WithInterceptors(auth.NewClientInterceptor(tokens)),
	)

	// Heartbeat -> round-trips, server echoes a server_time.
	hbResp, err := connClient.Heartbeat(ctx, connect.NewRequest(&connectorv1.HeartbeatRequest{
		ConnectorId:      connectorID,
		ConnectorVersion: "v0.1.0",
		ServedInstances: []*connectorv1.ServedInstance{
			{ArgoInstanceId: "argo-1", Namespace: "argo", Healthy: true},
		},
	}))
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if hbResp.Msg.ServerTime == nil {
		t.Fatal("Heartbeat: nil server_time")
	}
	if got := svc.Heartbeats(); len(got) != 1 || got[0].ConnectorId != connectorID {
		t.Fatalf("Heartbeat: recorded = %+v", got)
	}

	// Commands -> the connector receives an enqueued command off the stream.
	svc.EnqueueCommand(&connectorv1.Command{
		CommandId: "cmd-1",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: "argo", ArgoInstanceId: "argo-1"},
				ManifestYaml: []byte("apiVersion: argoproj.io/v1alpha1\nkind: Workflow\n"),
			},
		},
	})

	streamCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmdStream, err := connClient.Commands(streamCtx, connect.NewRequest(&connectorv1.CommandStreamRequest{
		ConnectorId: connectorID,
	}))
	if err != nil {
		t.Fatalf("Commands open: %v", err)
	}
	if !cmdStream.Receive() {
		t.Fatalf("Commands receive: %v", cmdStream.Err())
	}
	cmd := cmdStream.Msg()
	if cmd.CommandId != "cmd-1" {
		t.Fatalf("Commands: command_id = %q, want cmd-1", cmd.CommandId)
	}
	if cmd.GetSubmitWorkflow() == nil {
		t.Fatalf("Commands: payload = %T, want SubmitWorkflow", cmd.Payload)
	}
	if ns := cmd.GetSubmitWorkflow().GetTarget().GetNamespace(); ns != "argo" {
		t.Fatalf("Commands: target namespace = %q, want argo", ns)
	}
	cancel() // done reading; drop the held-open stream

	// ReportStatus -> stream an update up, get an ack counting it.
	statusStream := connClient.ReportStatus(ctx)
	if err := statusStream.Send(&connectorv1.StatusUpdate{
		CommandId: "cmd-1",
		WorkflowRef: &connectorv1.WorkflowRef{
			Namespace:      "argo",
			Name:           "hello-abc",
			Uid:            "uid-1",
			ArgoInstanceId: "argo-1",
		},
		Phase:    connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED,
		Message:  "done",
		Progress: "1/1",
		Nodes: []*connectorv1.NodeStatus{
			{Id: "n1", Name: "main", Phase: connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED},
		},
	}); err != nil {
		t.Fatalf("ReportStatus send: %v", err)
	}
	ack, err := statusStream.CloseAndReceive()
	if err != nil {
		t.Fatalf("ReportStatus close: %v", err)
	}
	if ack.Msg.Accepted != 1 {
		t.Fatalf("ReportStatus: accepted = %d, want 1", ack.Msg.Accepted)
	}
	if got := svc.StatusUpdates(); len(got) != 1 || got[0].Phase != connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED {
		t.Fatalf("ReportStatus: recorded = %+v", got)
	}
}
