package auth_test

import (
	"strings"
	"testing"

	"github.com/dagweave/connector/internal/auth"
)

// Two things now send a credential to this endpoint, and the ingest assertion is
// the weaker of them: dagweave never spends its jti, so a captured copy works
// until it expires. Plaintext is where it gets captured.
func TestValidateEndpointRefusesPlaintextOffTheLoopback(t *testing.T) {
	for _, tc := range []struct {
		endpoint string
		wantOK   bool
	}{
		{"https://api.dagweave.com", true},
		{"https://api.dagweave.com/", true},
		{"http://127.0.0.1:8080", true},
		{"http://localhost:8080", true},
		{"http://[::1]:8080", true},
		{"http://api.dagweave.com", false},
		{"http://10.0.0.5:8080", false},
		{"ftp://api.dagweave.com", false},
		{"://nonsense", false},
	} {
		t.Run(tc.endpoint, func(t *testing.T) {
			err := auth.ValidateEndpoint(tc.endpoint)
			if tc.wantOK && err != nil {
				t.Fatalf("%s was refused (%v), want accepted", tc.endpoint, err)
			}
			if !tc.wantOK && err == nil {
				t.Fatalf("%s was accepted; the enrollment token and every assertion would go over the wire in clear", tc.endpoint)
			}
			if !tc.wantOK && !strings.Contains(err.Error(), tc.endpoint) {
				t.Errorf("refusal %q does not name the endpoint, so an operator cannot tell which value is wrong", err)
			}
		})
	}
}
