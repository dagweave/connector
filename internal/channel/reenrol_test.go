package channel

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/auth"
	"github.com/dagweave/connector/internal/executor"
	"github.com/dagweave/connector/internal/mockdagweave"
)

// TestAConnectorDagweaveForgotEnrolsAgain covers a self-hosted dagweave whose
// database was rebuilt: the connector id it holds is refused as unknown, and it
// has to enrol again with the token rather than crash loop on the dead id.
func TestAConnectorDagweaveForgotEnrolsAgain(t *testing.T) {
	scheme := reconnectScheme(t)
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	svc := mockdagweave.NewService()
	srv := httptest.NewServer(svc.Handler())
	t.Cleanup(srv.Close)

	cfg := &connectorv1alpha1.ConnectorConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: connectorv1alpha1.ConnectorConfigSpec{
			DagweaveEndpoint:    srv.URL,
			EnrollmentSecretRef: corev1.SecretReference{Name: "enrollment", Namespace: "connector-system"},
			ClusterID:           "cluster-xyz",
		},
	}
	enrolment := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "enrollment", Namespace: "connector-system"},
		Data:       map[string][]byte{"enrollment-token": []byte("one-time-token")},
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(cfg, enrolment).WithStatusSubresource(cfg).Build()
	r := &Runner{
		Client:            k8s,
		Executor:          executor.New(k8s, executor.NewClientResolver(k8s)),
		HTTPClient:        srv.Client(),
		HeartbeatInterval: 50 * time.Millisecond,
		BackoffBase:       10 * time.Millisecond,
		BackoffMax:        50 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	idKey := types.NamespacedName{Namespace: "connector-system", Name: auth.DefaultIdentitySecret}
	heldID := func() string {
		id, _, _ := auth.LoadIdentity(context.Background(), k8s, idKey)
		return id.ConnectorID
	}
	waitUntil(t, "the first enrolment", func() bool { return heldID() == "connector-1" })

	svc.ForgetConnectors()
	waitUntil(t, "a second enrolment under a new id", func() bool { return heldID() == "connector-2" })
	if got := len(svc.Enrollments()); got != 2 {
		t.Fatalf("enrolled %d times, want 2", got)
	}
}

func TestOnlyAnUnknownConnectorDropsTheID(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{connect.NewError(connect.CodeUnauthenticated, errors.New(`token is unverifiable: error while executing keyfunc: unknown connector "c1": workflow not found`)), true},
		{connect.NewError(connect.CodeUnauthenticated, errors.New(`unknown connector "c1": connection refused`)), false},
		{connect.NewError(connect.CodeUnauthenticated, errors.New("assertion already used")), false},
		{connect.NewError(connect.CodeUnavailable, errors.New(`unknown connector "c1": not found`)), false},
	} {
		if got := unknownConnector(tc.err); got != tc.want {
			t.Errorf("unknownConnector(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
