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

// enrolls generates a keypair, enrolls it, and returns the connector id and
// keypair.
func enrolls(t *testing.T, enrollClient connectorv1connect.EnrollmentServiceClient) (string, auth.KeyPair) {
	t.Helper()
	kp, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	resp, err := enrollClient.Enroll(context.Background(), connect.NewRequest(&connectorv1.EnrollRequest{
		EnrollmentToken:    "one-time-token",
		ConnectorPublicKey: kp.Public,
		ClusterId:          "cluster-abc",
		ConnectorVersion:   "v0.1.0",
	}))
	if err != nil {
		t.Fatalf("Enroll: %v", err)
	}
	if !resp.Msg.Accepted || resp.Msg.ConnectorId == "" {
		t.Fatalf("Enroll: accepted=%v id=%q", resp.Msg.Accepted, resp.Msg.ConnectorId)
	}
	return resp.Msg.ConnectorId, kp
}

func heartbeat(client connectorv1connect.ConnectorServiceClient, id string) error {
	_, err := client.Heartbeat(context.Background(), connect.NewRequest(&connectorv1.HeartbeatRequest{
		ConnectorId:      id,
		ConnectorVersion: "v0.1.0",
	}))
	return err
}

func TestVerifierAcceptsValidAssertion(t *testing.T) {
	svc := mockdagweave.NewService()
	server := httptest.NewServer(svc.Handler())
	defer server.Close()

	enrollClient := connectorv1connect.NewEnrollmentServiceClient(server.Client(), server.URL)
	id, kp := enrolls(t, enrollClient)

	client := connectorv1connect.NewConnectorServiceClient(
		server.Client(), server.URL,
		connect.WithInterceptors(auth.NewClientInterceptor(auth.NewTokenSource(id, kp.Private))),
	)
	if err := heartbeat(client, id); err != nil {
		t.Fatalf("Heartbeat with valid assertion: %v", err)
	}
}

func TestVerifierRejectsMissingToken(t *testing.T) {
	svc := mockdagweave.NewService()
	server := httptest.NewServer(svc.Handler())
	defer server.Close()

	enrollClient := connectorv1connect.NewEnrollmentServiceClient(server.Client(), server.URL)
	id, _ := enrolls(t, enrollClient)

	// No interceptor -> no Authorization header.
	client := connectorv1connect.NewConnectorServiceClient(server.Client(), server.URL)
	err := heartbeat(client, id)
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("Heartbeat without token: code = %v, want Unauthenticated (err=%v)", connect.CodeOf(err), err)
	}
}

func TestVerifierRejectsExpiredToken(t *testing.T) {
	svc := mockdagweave.NewService()
	server := httptest.NewServer(svc.Handler())
	defer server.Close()

	enrollClient := connectorv1connect.NewEnrollmentServiceClient(server.Client(), server.URL)
	id, kp := enrolls(t, enrollClient)

	// A TokenSource whose tokens already expired (minted 10 minutes in the past
	// with the default 5-minute TTL).
	past := func() time.Time { return time.Now().Add(-10 * time.Minute) }
	expired := auth.NewClientInterceptor(auth.NewTokenSource(id, kp.Private, auth.WithClock(past)))
	client := connectorv1connect.NewConnectorServiceClient(
		server.Client(), server.URL,
		connect.WithInterceptors(expired),
	)
	err := heartbeat(client, id)
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("Heartbeat with expired token: code = %v, want Unauthenticated (err=%v)", connect.CodeOf(err), err)
	}
}
