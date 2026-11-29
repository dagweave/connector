package auth

import (
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"

	"connectrpc.com/connect"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
)

// Enroller performs the one-time enrollment handshake against dagweave's
// EnrollmentService, trading a one-time token plus the connector's public key
// for a durable connector id.
type Enroller struct {
	// Client talks to dagweave's EnrollmentService. This RPC is unauthenticated
	// (it is the bootstrap), so it needs no assertion interceptor.
	Client connectorv1connect.EnrollmentServiceClient
	// ClusterID is the operator-chosen stable id for this cluster.
	ClusterID string
	// Version is the connector build version reported to dagweave.
	Version string
}

// Enroll sends the enrollment request and returns the assigned connector id.
// It errors if the RPC fails, dagweave rejects the enrollment, or the accepted
// response carries no connector id.
func (e Enroller) Enroll(ctx context.Context, token string, pub ed25519.PublicKey) (string, error) {
	resp, err := e.Client.Enroll(ctx, connect.NewRequest(&connectorv1.EnrollRequest{
		EnrollmentToken:    token,
		ConnectorPublicKey: pub,
		ClusterId:          e.ClusterID,
		ConnectorVersion:   e.Version,
	}))
	if err != nil {
		return "", fmt.Errorf("enrol rpc: %w", err)
	}
	if !resp.Msg.Accepted {
		return "", fmt.Errorf("enrolment rejected: %s", resp.Msg.Message)
	}
	if resp.Msg.ConnectorId == "" {
		return "", errors.New("enrolment accepted but connector_id is empty")
	}
	return resp.Msg.ConnectorId, nil
}
