// Package auth implements the connector's identity: a one-time enrollment that
// registers an Ed25519 public key with dagweave, and ongoing authentication via
// short-lived signed assertions (JWT/EdDSA) attached to every outbound RPC.
//
// The crypto is kept free of Kubernetes: keypair generation and token
// minting/verification live here as pure functions, while secret.go holds the
// (separately testable) controller-runtime Secret I/O.
package auth

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
)

// KeyPair is the connector's Ed25519 identity keypair. The private key signs
// assertions; the public key is registered with dagweave during enrollment.
type KeyPair struct {
	Public  ed25519.PublicKey
	Private ed25519.PrivateKey
}

// GenerateKeyPair mints a fresh Ed25519 keypair from crypto/rand.
func GenerateKeyPair() (KeyPair, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return KeyPair{}, fmt.Errorf("generate ed25519 key: %w", err)
	}
	return KeyPair{Public: pub, Private: priv}, nil
}

// KeyPairFromPrivate reconstructs a KeyPair from raw private-key bytes (the form
// persisted in the Secret), deriving the matching public key.
func KeyPairFromPrivate(priv []byte) (KeyPair, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return KeyPair{}, fmt.Errorf("invalid ed25519 private key length %d, want %d", len(priv), ed25519.PrivateKeySize)
	}
	p := ed25519.PrivateKey(priv)
	return KeyPair{Private: p, Public: p.Public().(ed25519.PublicKey)}, nil
}
