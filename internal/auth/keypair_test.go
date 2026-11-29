package auth

import (
	"context"
	"crypto/ed25519"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func newSecretScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	return s
}

func TestGenerateKeyPair(t *testing.T) {
	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	if len(kp.Public) != ed25519.PublicKeySize {
		t.Fatalf("public key length = %d, want %d", len(kp.Public), ed25519.PublicKeySize)
	}
	if len(kp.Private) != ed25519.PrivateKeySize {
		t.Fatalf("private key length = %d, want %d", len(kp.Private), ed25519.PrivateKeySize)
	}

	// A round-trip through KeyPairFromPrivate derives the same public key.
	got, err := KeyPairFromPrivate(kp.Private)
	if err != nil {
		t.Fatalf("KeyPairFromPrivate: %v", err)
	}
	if !got.Public.Equal(kp.Public) {
		t.Fatal("KeyPairFromPrivate: derived public key mismatch")
	}
}

func TestKeyPairFromPrivateRejectsBadLength(t *testing.T) {
	if _, err := KeyPairFromPrivate([]byte("too short")); err == nil {
		t.Fatal("KeyPairFromPrivate: want error for bad length, got nil")
	}
}

func TestIdentitySecretRoundTrip(t *testing.T) {
	key := types.NamespacedName{Name: "connector-identity", Namespace: "connector-system"}
	cl := fake.NewClientBuilder().WithScheme(newSecretScheme(t)).Build()
	ctx := context.Background()

	if _, found, err := LoadIdentity(ctx, cl, key); err != nil || found {
		t.Fatalf("LoadIdentity on no Secret = found %v, err %v; want not found and no error", found, err)
	}

	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	if err := SaveIdentity(ctx, cl, key, Identity{KeyPair: kp}); err != nil {
		t.Fatalf("SaveIdentity (create): %v", err)
	}
	if err := SaveIdentity(ctx, cl, key, Identity{KeyPair: kp, ConnectorID: "conn-1"}); err != nil {
		t.Fatalf("SaveIdentity (update): %v", err)
	}

	got, found, err := LoadIdentity(ctx, cl, key)
	if err != nil || !found {
		t.Fatalf("LoadIdentity = found %v, err %v", found, err)
	}
	if !got.KeyPair.Private.Equal(kp.Private) || got.ConnectorID != "conn-1" {
		t.Fatalf("loaded %q with a different key or id, want conn-1 and the saved key", got.ConnectorID)
	}
}

func TestLegacyKeyPairReadsWhatAnOldConnectorWrote(t *testing.T) {
	ref := corev1.SecretReference{Name: "enroll", Namespace: "connector-system"}
	kp, err := GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Namespace: ref.Namespace},
		Data: map[string][]byte{
			EnrollmentTokenKey: []byte("one-time-token"),
			PrivateKeyKey:      kp.Private,
			PublicKeyKey:       kp.Public,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(newSecretScheme(t)).WithObjects(sec).Build()

	got, found, err := LegacyKeyPair(context.Background(), cl, ref)
	if err != nil || !found || !got.Private.Equal(kp.Private) {
		t.Fatalf("LegacyKeyPair = found %v, err %v, same key %v", found, err, got.Private.Equal(kp.Private))
	}

	missing := corev1.SecretReference{Name: "absent", Namespace: "connector-system"}
	if _, found, err := LegacyKeyPair(context.Background(), cl, missing); err != nil || found {
		t.Fatalf("LegacyKeyPair on a missing Secret = found %v, err %v", found, err)
	}
}

func TestReadEnrollmentToken(t *testing.T) {
	ref := corev1.SecretReference{Name: "enroll", Namespace: "connector-system"}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Namespace: ref.Namespace},
		Data:       map[string][]byte{EnrollmentTokenKey: []byte("tok-123")},
	}
	cl := fake.NewClientBuilder().WithScheme(newSecretScheme(t)).WithObjects(sec).Build()

	got, err := ReadEnrollmentToken(context.Background(), cl, ref)
	if err != nil {
		t.Fatalf("ReadEnrollmentToken: %v", err)
	}
	if got != "tok-123" {
		t.Fatalf("token = %q, want tok-123", got)
	}
}

func TestReadEnrollmentTokenMissing(t *testing.T) {
	ref := corev1.SecretReference{Name: "enroll", Namespace: "connector-system"}
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: ref.Name, Namespace: ref.Namespace},
	}
	cl := fake.NewClientBuilder().WithScheme(newSecretScheme(t)).WithObjects(sec).Build()

	if _, err := ReadEnrollmentToken(context.Background(), cl, ref); err == nil {
		t.Fatal("ReadEnrollmentToken: want error for missing token key, got nil")
	}
}
