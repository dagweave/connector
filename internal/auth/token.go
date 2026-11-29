package auth

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Audience is the JWT `aud` claim required on every connector assertion.
const Audience = "dagweave-connector"

// LogIngestAudience is the `aud` on an assertion minted for pushing log batches
// at POST /api/logs/push. It is distinct from Audience: an ingest assertion
// sits in a push loop and dagweave does not spend its jti, so one must never be
// presentable to the channel that dispatches work, and a channel assertion must
// not be usable to write logs. dagweave refuses each at the other's surface.
const LogIngestAudience = "dagweave-log-ingest"

// DefaultTTL is how long a minted assertion stays valid. Kept short so a leaked
// token is useless within minutes; the connector re-mints on demand.
const DefaultTTL = 5 * time.Minute

// DefaultLeeway is the clock-skew tolerance applied when validating a token's
// iat/exp. Without it, a connector whose clock runs slightly ahead of dagweave's
// can have its short-TTL assertions rejected as not-yet-valid or already-expired
// purely from sub-second-to-seconds skew. 30s covers ordinary NTP drift.
const DefaultLeeway = 30 * time.Second

// jtiBytes is the entropy behind each assertion's `jti`. 128 bits puts an
// accidental collision between two honestly minted assertions out of reach, so a
// jti dagweave has already seen is always a replay.
const jtiBytes = 16

// TokenSource mints short-lived signed assertions for one connector identity.
// Tokens are JWTs signed with EdDSA (Ed25519) carrying sub=connector_id, iat,
// exp, aud and a per-assertion jti. A TokenSource is safe for concurrent use.
type TokenSource struct {
	connectorID string
	signer      ed25519.PrivateKey
	audience    string
	ttl         time.Duration
	now         func() time.Time
}

// TokenSourceOption customises a TokenSource.
type TokenSourceOption func(*TokenSource)

// WithTTL overrides the default assertion lifetime.
func WithTTL(d time.Duration) TokenSourceOption {
	return func(ts *TokenSource) {
		if d > 0 {
			ts.ttl = d
		}
	}
}

// WithAudience mints for a surface other than the command channel. An empty
// string is ignored, keeping Audience.
func WithAudience(aud string) TokenSourceOption {
	return func(ts *TokenSource) {
		if aud != "" {
			ts.audience = aud
		}
	}
}

// WithClock overrides the clock used to stamp iat/exp. It is a testability
// seam (e.g. to mint already-expired tokens); production code uses the default
// time.Now.
func WithClock(now func() time.Time) TokenSourceOption {
	return func(ts *TokenSource) { ts.now = now }
}

// NewTokenSource returns a TokenSource that signs assertions for connectorID
// with the given Ed25519 private key.
func NewTokenSource(connectorID string, signer ed25519.PrivateKey, opts ...TokenSourceOption) *TokenSource {
	ts := &TokenSource{
		connectorID: connectorID,
		signer:      signer,
		audience:    Audience,
		ttl:         DefaultTTL,
		now:         time.Now,
	}
	for _, o := range opts {
		o(ts)
	}
	return ts
}

// Token mints a fresh signed assertion valid for the source's TTL. Every call
// stamps a new jti, so dagweave can spend each assertion once and a captured one
// buys an attacker nothing even inside the TTL.
func (ts *TokenSource) Token() (string, error) {
	jti, err := newJTI()
	if err != nil {
		return "", err
	}
	now := ts.now()
	claims := jwt.RegisteredClaims{
		ID:        jti,
		Subject:   ts.connectorID,
		Audience:  jwt.ClaimStrings{ts.audience},
		IssuedAt:  jwt.NewNumericDate(now),
		ExpiresAt: jwt.NewNumericDate(now.Add(ts.ttl)),
	}
	signed, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims).SignedString(ts.signer)
	if err != nil {
		return "", fmt.Errorf("sign assertion: %w", err)
	}
	return signed, nil
}

// newJTI returns the unique id for one assertion.
func newJTI() (string, error) {
	b := make([]byte, jtiBytes)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate jti: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// VerifyOption customises assertion verification.
type VerifyOption func(*verifyConfig)

type verifyConfig struct {
	leeway time.Duration
}

// WithLeeway overrides the clock-skew tolerance applied to iat/exp validation.
// Negative values are ignored, keeping DefaultLeeway; pass 0 to disable leeway.
func WithLeeway(d time.Duration) VerifyOption {
	return func(c *verifyConfig) {
		if d >= 0 {
			c.leeway = d
		}
	}
}

// VerifyAssertion parses and verifies a signed assertion. The subject names the
// connector, so verification is two-phase: the subject is read from the token,
// lookup resolves that connector's registered public key, and the signature,
// expiry and audience are then verified against it. iat/exp are checked with a
// clock-skew leeway (DefaultLeeway, overridable via WithLeeway). It returns the
// verified connector id.
//
// It does not spend the token's jti: single-use enforcement needs state shared by
// every dagweave replica, so it lives in dagweave's store.
func VerifyAssertion(tokenString string, lookup func(connectorID string) (ed25519.PublicKey, bool), opts ...VerifyOption) (string, error) {
	cfg := verifyConfig{leeway: DefaultLeeway}
	for _, o := range opts {
		o(&cfg)
	}
	claims := &jwt.RegisteredClaims{}
	_, err := jwt.ParseWithClaims(tokenString, claims, func(t *jwt.Token) (any, error) {
		sub, err := claims.GetSubject()
		if err != nil {
			return nil, fmt.Errorf("read subject: %w", err)
		}
		pub, ok := lookup(sub)
		if !ok {
			return nil, fmt.Errorf("unknown connector %q: not found", sub)
		}
		return pub, nil
	},
		jwt.WithValidMethods([]string{"EdDSA"}),
		jwt.WithAudience(Audience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(cfg.leeway),
	)
	if err != nil {
		return "", err
	}
	return claims.Subject, nil
}
