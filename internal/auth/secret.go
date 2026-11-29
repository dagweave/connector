package auth

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Secret data keys. The enrolment Secret holds only the token and the connector
// never writes to it, so a secret tool that resets it to its template cannot
// take the connector's identity with it. The identity lives in a Secret the
// connector creates and owns.
const (
	// EnrollmentTokenKey holds the one-time enrollment token pasted in by the
	// operator.
	EnrollmentTokenKey = "enrollment-token"
	// PrivateKeyKey holds the raw 64-byte Ed25519 private key.
	PrivateKeyKey = "private-key"
	// PublicKeyKey holds the raw 32-byte Ed25519 public key.
	PublicKeyKey = "public-key"
	// ConnectorIDKey holds the id Dagweave bound the public key to.
	ConnectorIDKey = "connector-id"
)

// DefaultIdentitySecret is the identity Secret's name when nothing names one,
// which matches the chart for a release called connector.
const DefaultIdentitySecret = "connector-identity"

// Identity is the connector's keypair and, once enrolled, the id Dagweave bound
// its public key to. An empty ConnectorID means the key has not enrolled yet.
type Identity struct {
	KeyPair     KeyPair
	ConnectorID string
}

// LoadIdentity reads the identity Secret. found is false when the Secret is
// missing or holds no private key, which is the only state that means "no
// identity here" and not an error.
func LoadIdentity(ctx context.Context, c client.Client, key types.NamespacedName) (Identity, bool, error) {
	var sec corev1.Secret
	if err := c.Get(ctx, key, &sec); err != nil {
		if apierrors.IsNotFound(err) {
			return Identity{}, false, nil
		}
		return Identity{}, false, fmt.Errorf("get identity secret %s: %w", key, err)
	}
	priv := sec.Data[PrivateKeyKey]
	if len(priv) == 0 {
		return Identity{}, false, nil
	}
	kp, err := KeyPairFromPrivate(priv)
	if err != nil {
		return Identity{}, false, fmt.Errorf("identity secret %s: %w", key, err)
	}
	return Identity{KeyPair: kp, ConnectorID: string(sec.Data[ConnectorIDKey])}, true, nil
}

// SaveIdentity writes the identity Secret, creating it the first time.
func SaveIdentity(ctx context.Context, c client.Client, key types.NamespacedName, id Identity) error {
	data := map[string][]byte{
		PrivateKeyKey: id.KeyPair.Private,
		PublicKeyKey:  id.KeyPair.Public,
	}
	if id.ConnectorID != "" {
		data[ConnectorIDKey] = []byte(id.ConnectorID)
	}

	var sec corev1.Secret
	err := c.Get(ctx, key, &sec)
	if apierrors.IsNotFound(err) {
		sec = corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      key.Name,
				Namespace: key.Namespace,
				Labels:    map[string]string{"app.kubernetes.io/part-of": "connector"},
			},
			Type: corev1.SecretTypeOpaque,
			Data: data,
		}
		if err := c.Create(ctx, &sec); err != nil {
			return fmt.Errorf("create identity secret %s: %w", key, err)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("get identity secret %s: %w", key, err)
	}
	sec.Data = data
	if err := c.Update(ctx, &sec); err != nil {
		return fmt.Errorf("update identity secret %s: %w", key, err)
	}
	return nil
}

// LegacyKeyPair reads the keypair a connector before 0.9.0 wrote into the
// enrolment Secret. found is false when the Secret is missing or holds none.
func LegacyKeyPair(ctx context.Context, c client.Client, ref corev1.SecretReference) (KeyPair, bool, error) {
	key := types.NamespacedName{Name: ref.Name, Namespace: ref.Namespace}
	var sec corev1.Secret
	if err := c.Get(ctx, key, &sec); err != nil {
		if apierrors.IsNotFound(err) {
			return KeyPair{}, false, nil
		}
		return KeyPair{}, false, fmt.Errorf("get enrolment secret %s: %w", key, err)
	}
	priv := sec.Data[PrivateKeyKey]
	if len(priv) == 0 {
		return KeyPair{}, false, nil
	}
	kp, err := KeyPairFromPrivate(priv)
	return kp, err == nil, err
}

// ReadEnrollmentToken returns the one-time enrollment token stored in the
// referenced Secret.
func ReadEnrollmentToken(ctx context.Context, c client.Client, ref corev1.SecretReference) (string, error) {
	key := types.NamespacedName{Name: ref.Name, Namespace: ref.Namespace}

	var sec corev1.Secret
	if err := c.Get(ctx, key, &sec); err != nil {
		return "", fmt.Errorf("get enrolment secret %s: %w", key, err)
	}

	tok := sec.Data[EnrollmentTokenKey]
	if len(tok) == 0 {
		return "", fmt.Errorf("enrolment secret %s missing key %q", key, EnrollmentTokenKey)
	}
	return string(tok), nil
}
