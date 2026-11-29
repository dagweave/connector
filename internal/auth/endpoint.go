package auth

import (
	"fmt"
	"net/url"
)

// ValidateEndpoint refuses a plaintext dagweave endpoint so the one-time
// enrollment token and every bearer assertion are never sent in cleartext.
// Loopback hosts are exempt so httptest-based tests and local development can
// use plain http. See docs/security.md (M1).
//
// Both surfaces that carry a credential to dagweave call this: the channel
// before it enrolls, and the log forwarder before it mints an ingest assertion.
// An ingest assertion is the one dagweave does not spend by jti, so a captured
// copy works until it expires, which is why the forwarder cannot skip the check
// on the grounds that the channel already made it.
func ValidateEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil {
		return fmt.Errorf("invalid dagweaveEndpoint %q: %w", endpoint, err)
	}
	if u.Scheme == "https" {
		return nil
	}
	switch u.Hostname() {
	case "127.0.0.1", "localhost", "::1":
		return nil
	}
	return fmt.Errorf("dagweaveEndpoint must use https (got %q); refusing to send enrolment token and assertions in cleartext", endpoint)
}
