package auth

import (
	"crypto/ed25519"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// lookupFor returns a lookup func that resolves connector "connector-1" (the id
// every token in these tests is minted for) to pub.
func lookupFor(pub ed25519.PublicKey) func(string) (ed25519.PublicKey, bool) {
	return func(id string) (ed25519.PublicKey, bool) {
		if id == "connector-1" {
			return pub, true
		}
		return nil, false
	}
}

func TestTokenMintVerifyOK(t *testing.T) {
	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	ts := NewTokenSource("connector-1", kp.Private)

	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}

	sub, err := VerifyAssertion(tok, lookupFor(kp.Public))
	if err != nil {
		t.Fatalf("VerifyAssertion: %v", err)
	}
	if sub != "connector-1" {
		t.Fatalf("subject = %q, want connector-1", sub)
	}
}

func TestTokenCarriesUniqueJTI(t *testing.T) {
	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	ts := NewTokenSource("connector-1", kp.Private)
	// The standby replica: after a leader handover it must not re-mint the outgoing leader's jti.
	standby := NewTokenSource("connector-1", kp.Private)

	seen := map[string]bool{}
	for i := range 100 {
		for _, src := range []*TokenSource{ts, standby} {
			tok, err := src.Token()
			if err != nil {
				t.Fatalf("Token %d: %v", i, err)
			}
			jti := jtiOf(t, tok, kp.Public)
			if jti == "" {
				t.Fatal("minted assertion carries no jti")
			}
			if seen[jti] {
				t.Fatalf("jti %q minted twice", jti)
			}
			seen[jti] = true
		}
	}
}

// jtiOf verifies tok and returns its jti claim.
func jtiOf(t *testing.T, tok string, pub ed25519.PublicKey) string {
	t.Helper()
	claims := &jwt.RegisteredClaims{}
	if _, err := jwt.ParseWithClaims(tok, claims, func(*jwt.Token) (any, error) { return pub, nil },
		jwt.WithValidMethods([]string{"EdDSA"})); err != nil {
		t.Fatalf("parse minted assertion: %v", err)
	}
	return claims.ID
}

func TestTokenExpiredRejected(t *testing.T) {
	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	// Mint a token whose 5-minute TTL already elapsed 10 minutes ago.
	past := func() time.Time { return time.Now().Add(-10 * time.Minute) }
	ts := NewTokenSource("connector-1", kp.Private, WithClock(past))

	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}

	if _, err := VerifyAssertion(tok, lookupFor(kp.Public)); err == nil {
		t.Fatal("VerifyAssertion: want error for expired token, got nil")
	}
}

func TestVerifyLeewayToleratesClockSkew(t *testing.T) {
	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}

	// expiredBy mints a token whose TTL elapsed d ago, simulating a connector
	// clock running d ahead of the verifier's.
	expiredBy := func(d time.Duration) string {
		clock := func() time.Time { return time.Now().Add(-DefaultTTL - d) }
		ts := NewTokenSource("connector-1", kp.Private, WithClock(clock))
		tok, err := ts.Token()
		if err != nil {
			t.Fatalf("Token: %v", err)
		}
		return tok
	}

	// Expired 10s ago: inside the 30s default leeway, so still accepted.
	withinLeeway := expiredBy(10 * time.Second)
	if _, err := VerifyAssertion(withinLeeway, lookupFor(kp.Public)); err != nil {
		t.Fatalf("VerifyAssertion within default leeway: unexpected error: %v", err)
	}

	// Same token with leeway disabled: now rejected, proving leeway is what let
	// it through.
	if _, err := VerifyAssertion(withinLeeway, lookupFor(kp.Public), WithLeeway(0)); err == nil {
		t.Fatal("VerifyAssertion with zero leeway: want error for expired token, got nil")
	}

	// Expired 45s ago: outside the 30s default leeway, so rejected.
	beyondLeeway := expiredBy(45 * time.Second)
	if _, err := VerifyAssertion(beyondLeeway, lookupFor(kp.Public)); err == nil {
		t.Fatal("VerifyAssertion beyond default leeway: want error for expired token, got nil")
	}
}

func TestTokenWrongKeyRejected(t *testing.T) {
	signing, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair (signing): %v", err)
	}
	other, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair (other): %v", err)
	}
	ts := NewTokenSource("connector-1", signing.Private)

	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}

	// Verify against a different connector's public key.
	if _, err := VerifyAssertion(tok, lookupFor(other.Public)); err == nil {
		t.Fatal("VerifyAssertion: want error for wrong key, got nil")
	}
}

func TestVerifyUnknownConnectorRejected(t *testing.T) {
	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	ts := NewTokenSource("connector-1", kp.Private)
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("Token: %v", err)
	}

	// Lookup knows nothing about connector-1.
	if _, err := VerifyAssertion(tok, func(string) (ed25519.PublicKey, bool) { return nil, false }); err == nil {
		t.Fatal("VerifyAssertion: want error for unknown connector, got nil")
	}
}
