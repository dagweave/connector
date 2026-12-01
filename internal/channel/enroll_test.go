/*
Copyright 2026 dagweave.

This program is free software: you can redistribute it and/or modify it
under the terms of the GNU Affero General Public License, version 3, as
published by the Free Software Foundation.

This program is distributed in the hope that it will be useful, but
WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero
General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.
*/

package channel_test

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/auth"
	"github.com/dagweave/connector/internal/channel"
	"github.com/dagweave/connector/internal/mockdagweave"
)

// enrollWorld is the minimal cluster the enrollment path reads: the enrollment
// Secret and the singleton ConnectorConfig, plus the mock backend it points at.
type enrollWorld struct {
	k8s    client.Client
	svc    *mockdagweave.Service
	server *httptest.Server
}

// newEnrollWorld seeds a fake cluster. A nil secretData omits the Secret, a
// false withConfig omits the ConnectorConfig, and status stages the state a
// restarting connector would find.
func newEnrollWorld(
	t *testing.T,
	withConfig bool,
	secretData map[string][]byte,
	status connectorv1alpha1.ConnectorConfigStatus,
) *enrollWorld {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}

	svc := mockdagweave.NewService()
	server := httptest.NewServer(svc.Handler())
	t.Cleanup(server.Close)

	var objs []client.Object
	if secretData != nil {
		objs = append(objs, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "enrollment", Namespace: systemNS},
			Data:       secretData,
		})
	}
	if withConfig {
		objs = append(objs, &connectorv1alpha1.ConnectorConfig{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
			Spec: connectorv1alpha1.ConnectorConfigSpec{
				DagweaveEndpoint:    server.URL,
				EnrollmentSecretRef: corev1.SecretReference{Name: "enrollment", Namespace: systemNS},
				ClusterID:           clusterID,
			},
			Status: status,
		})
	}

	k8s := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(&connectorv1alpha1.ConnectorConfig{}).
		Build()

	return &enrollWorld{k8s: k8s, svc: svc, server: server}
}

// runProcess starts one connector process and returns a stop func. Each call
// builds a fresh Runner, which is what both a pod restart and a leader failover
// do: the Runner is not a LeaderElectionRunnable, so a new leader constructs a
// new one and re-enters Start against the same cluster state.
func (w *enrollWorld) runProcess(t *testing.T) func() {
	t.Helper()

	runner := &channel.Runner{
		Client:            w.k8s,
		HTTPClient:        w.server.Client(),
		Version:           testVersion,
		HeartbeatInterval: 50 * time.Millisecond,
		BackoffBase:       10 * time.Millisecond,
		BackoffMax:        50 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Start(ctx) }()

	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("Runner.Start returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Runner.Start did not return after ctx cancel")
		}
	}
	t.Cleanup(stop)
	return stop
}

// connectorID reads the id the Runner recorded on the ConnectorConfig status.
func (w *enrollWorld) connectorID(t *testing.T) string {
	t.Helper()
	var got connectorv1alpha1.ConnectorConfig
	if err := w.k8s.Get(context.Background(), types.NamespacedName{Name: "cluster"}, &got); err != nil {
		t.Fatalf("get ConnectorConfig: %v", err)
	}
	return got.Status.ConnectorID
}

func tokenOnly() map[string][]byte {
	return map[string][]byte{auth.EnrollmentTokenKey: []byte("one-time-token")}
}

// TestEnrollmentSurvivesProcessRestart is the regression test: an already
// enrolled connector must not spend its enrollment token again on the next
// process start. Against single-use tokens a second Enroll comes back
// Unauthenticated and the pod idles Running and Ready, doing no work.
func TestEnrollmentSurvivesProcessRestart(t *testing.T) {
	w := newEnrollWorld(t, true, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{})

	stop := w.runProcess(t)
	waitFor(t, "first process enrolls", func() bool { return len(w.svc.Enrollments()) == 1 })
	waitFor(t, "identity persisted to status", func() bool { return w.connectorID(t) != "" })
	waitFor(t, "first process reaches a working session", func() bool { return len(w.svc.Heartbeats()) >= 1 })
	firstID := w.connectorID(t)
	stop()

	// Same identity Secret, same status.
	beats := len(w.svc.Heartbeats())
	w.runProcess(t)
	waitFor(t, "second process reaches a working session", func() bool {
		return len(w.svc.Heartbeats()) > beats
	})

	if got := len(w.svc.Enrollments()); got != 1 {
		t.Fatalf("restart spent %d enrollment tokens, want 1: enrollment must run once per install, not once per process", got)
	}
	if got := w.connectorID(t); got != firstID {
		t.Fatalf("connector id after restart = %q, want the persisted %q", got, firstID)
	}
}

// TestEnrollmentReEnrolsWhenKeypairIsMissing covers status claiming an identity
// while the Secret holds no private key: the recorded id is bound to a key
// nobody can sign for, so the only way back is a fresh enrollment.
func TestEnrollmentReEnrolsWhenKeypairIsMissing(t *testing.T) {
	w := newEnrollWorld(t, true, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{
		Enrolled:    true,
		ConnectorID: "stale-connector",
	})

	w.runProcess(t)
	waitFor(t, "re-enrolls without a keypair", func() bool { return len(w.svc.Enrollments()) == 1 })
	waitFor(t, "reaches a working session", func() bool { return len(w.svc.Heartbeats()) >= 1 })

	if got := w.connectorID(t); got == "stale-connector" {
		t.Fatal("kept the stale connector id after generating a fresh keypair")
	}
}

// TestEnrollmentEnrolsWhenStatusHasNoID covers every connector deployed today:
// a keypair already in the Secret and no id anywhere the connector reads back.
func TestEnrollmentEnrolsWhenStatusHasNoID(t *testing.T) {
	kp, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatalf("GenerateKeyPair: %v", err)
	}
	data := tokenOnly()
	data[auth.PrivateKeyKey] = kp.Private
	data[auth.PublicKeyKey] = kp.Public

	w := newEnrollWorld(t, true, data, connectorv1alpha1.ConnectorConfigStatus{})

	w.runProcess(t)
	waitFor(t, "enrolls with the existing keypair", func() bool { return len(w.svc.Enrollments()) == 1 })
	waitFor(t, "reaches a working session", func() bool { return len(w.svc.Heartbeats()) >= 1 })

	if got := w.svc.Enrollments()[0].GetConnectorPublicKey(); string(got) != string(kp.Public) {
		t.Fatal("enrollment presented a different public key than the one already in the Secret")
	}
	if w.connectorID(t) == "" {
		t.Fatal("enrolled but recorded no connector id")
	}
}

// TestEnrollmentRetriesWhenConfigMissing covers an unreadable cluster at
// startup: nothing to enroll against, so Start retries instead of enrolling
// blind or killing the process.
func TestEnrollmentRetriesWhenConfigMissing(t *testing.T) {
	w := newEnrollWorld(t, false, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{})

	w.runProcess(t)
	// Several backoff cycles at BackoffMax=50ms.
	time.Sleep(500 * time.Millisecond)

	if got := len(w.svc.Enrollments()); got != 0 {
		t.Fatalf("enrolled %d times with no ConnectorConfig, want 0", got)
	}
}

// enrolledCondition reads the Enrolled condition the Runner wrote, nil if none.
func (w *enrollWorld) enrolledCondition(t *testing.T) *metav1.Condition {
	t.Helper()
	var got connectorv1alpha1.ConnectorConfig
	if err := w.k8s.Get(context.Background(), types.NamespacedName{Name: "cluster"}, &got); err != nil {
		t.Fatalf("get ConnectorConfig: %v", err)
	}
	return meta.FindStatusCondition(got.Status.Conditions, "Enrolled")
}

// An expired token must not be retried every 30 seconds forever with nothing on
// the ConnectorConfig to say why. It has to show on the condition with the fix,
// stop being sent, and be picked up again once the Secret holds a new token.
func TestARejectedTokenIsReportedAndNotRetriedUntilItChanges(t *testing.T) {
	w := newEnrollWorld(t, true, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{})
	w.svc.RejectEnrollments(connect.NewError(connect.CodePermissionDenied,
		errors.New("enrollment token has expired; issue a new one")))

	w.runProcess(t)
	waitFor(t, "the refusal reaches the Enrolled condition", func() bool {
		c := w.enrolledCondition(t)
		return c != nil && c.Status == metav1.ConditionFalse && c.Reason == "TokenExpired"
	})
	if msg := w.enrolledCondition(t).Message; !strings.Contains(msg, "open Settings, Clusters") ||
		!strings.Contains(msg, "enrollment.token=<new token>") {
		t.Errorf("the condition does not say how to get and apply a new token: %q", msg)
	}

	// Many backoff cycles at BackoffMax=50ms.
	time.Sleep(500 * time.Millisecond)
	if got := len(w.svc.Enrollments()); got != 1 {
		t.Fatalf("the refused token was sent %d times, want once", got)
	}

	w.svc.RejectEnrollments(nil)
	var sec corev1.Secret
	key := types.NamespacedName{Name: "enrollment", Namespace: systemNS}
	if err := w.k8s.Get(context.Background(), key, &sec); err != nil {
		t.Fatalf("get Secret: %v", err)
	}
	sec.Data[auth.EnrollmentTokenKey] = []byte("a-new-token")
	if err := w.k8s.Update(context.Background(), &sec); err != nil {
		t.Fatalf("update Secret: %v", err)
	}
	waitFor(t, "the new token enrols", func() bool {
		c := w.enrolledCondition(t)
		return c != nil && c.Status == metav1.ConditionTrue
	})
}

// secret reads a Secret from the fake cluster, nil when it does not exist.
func (w *enrollWorld) secret(t *testing.T, name string) *corev1.Secret {
	t.Helper()
	var sec corev1.Secret
	err := w.k8s.Get(context.Background(), types.NamespacedName{Name: name, Namespace: systemNS}, &sec)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		t.Fatalf("get Secret %s: %v", name, err)
	}
	return &sec
}

// enrolOnce runs a process until it has enrolled and reached a session, then stops it.
func (w *enrollWorld) enrolOnce(t *testing.T) {
	t.Helper()
	stop := w.runProcess(t)
	waitFor(t, "enrols", func() bool { return len(w.svc.Enrollments()) == 1 })
	waitFor(t, "reaches a working session", func() bool { return len(w.svc.Heartbeats()) >= 1 })
	stop()
}

// A secret tool that owns the enrolment Secret resets it to its template, so the
// connector must keep its identity somewhere else and never write there.
func TestAFreshEnrolmentWritesTheIdentitySecretAndLeavesTheTokenSecretAlone(t *testing.T) {
	w := newEnrollWorld(t, true, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{})
	before := w.secret(t, "enrollment")

	w.enrolOnce(t)

	after := w.secret(t, "enrollment")
	if after.ResourceVersion != before.ResourceVersion || len(after.Data) != 1 {
		t.Errorf("the enrolment Secret changed (resourceVersion %s to %s, %d keys); the connector must only read it",
			before.ResourceVersion, after.ResourceVersion, len(after.Data))
	}
	id := w.secret(t, auth.DefaultIdentitySecret)
	if id == nil {
		t.Fatal("no identity Secret after enrolling")
	}
	if len(id.Data[auth.PrivateKeyKey]) == 0 || string(id.Data[auth.ConnectorIDKey]) != w.connectorID(t) {
		t.Errorf("identity Secret holds key %d bytes and id %q, want the key and the enrolled id %q",
			len(id.Data[auth.PrivateKeyKey]), id.Data[auth.ConnectorIDKey], w.connectorID(t))
	}
}

// The identity Secret alone is enough to resume, whatever happened to the token
// Secret or the ConnectorConfig status since.
func TestARestartWithAnIdentityNeverEnrolsAgainEvenAfterTheTokenSecretIsReset(t *testing.T) {
	w := newEnrollWorld(t, true, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{})
	w.enrolOnce(t)
	firstID := w.connectorID(t)

	// What sops-secrets-operator does on its next refresh: Data back to the template, here empty.
	sec := w.secret(t, "enrollment")
	sec.Data = map[string][]byte{}
	if err := w.k8s.Update(context.Background(), sec); err != nil {
		t.Fatalf("reset enrolment Secret: %v", err)
	}
	var cfg connectorv1alpha1.ConnectorConfig
	if err := w.k8s.Get(context.Background(), types.NamespacedName{Name: "cluster"}, &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Status = connectorv1alpha1.ConnectorConfigStatus{}
	if err := w.k8s.Status().Update(context.Background(), &cfg); err != nil {
		t.Fatalf("clear status: %v", err)
	}

	beats := len(w.svc.Heartbeats())
	w.runProcess(t)
	waitFor(t, "the restarted process reaches a working session", func() bool {
		return len(w.svc.Heartbeats()) > beats
	})
	if got := len(w.svc.Enrollments()); got != 1 {
		t.Fatalf("the restart enrolled again (%d enrolments), want the identity Secret reused", got)
	}
	waitFor(t, "the id is recorded again", func() bool { return w.connectorID(t) == firstID })
}

// A connector before 0.9.0 kept its keypair in the enrolment Secret. An upgrade
// has to carry it over rather than spend the token a second time.
func TestAnUpgradeMovesTheOldKeypairIntoTheIdentitySecret(t *testing.T) {
	w := newEnrollWorld(t, true, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{})
	w.enrolOnce(t)
	firstID := w.connectorID(t)

	// Rebuild the old layout: keys in the enrolment Secret, no identity Secret.
	id := w.secret(t, auth.DefaultIdentitySecret)
	old := w.secret(t, "enrollment")
	old.Data[auth.PrivateKeyKey] = id.Data[auth.PrivateKeyKey]
	old.Data[auth.PublicKeyKey] = id.Data[auth.PublicKeyKey]
	if err := w.k8s.Update(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	if err := w.k8s.Delete(context.Background(), id); err != nil {
		t.Fatal(err)
	}

	beats := len(w.svc.Heartbeats())
	w.runProcess(t)
	waitFor(t, "the upgraded process reaches a working session", func() bool {
		return len(w.svc.Heartbeats()) > beats
	})
	if got := len(w.svc.Enrollments()); got != 1 {
		t.Fatalf("the upgrade enrolled again (%d enrolments), want the old keypair carried over", got)
	}
	moved := w.secret(t, auth.DefaultIdentitySecret)
	if moved == nil || string(moved.Data[auth.PrivateKeyKey]) != string(old.Data[auth.PrivateKeyKey]) ||
		string(moved.Data[auth.ConnectorIDKey]) != firstID {
		t.Fatal("the identity Secret does not hold the old keypair and id")
	}
	if len(w.secret(t, "enrollment").Data[auth.PrivateKeyKey]) == 0 {
		t.Error("the migration removed the old keys from the enrolment Secret; it must leave them")
	}
}

// A v0.9.0 image self-updated into a 0.8 chart has no RBAC on the identity
// Secret. It must keep running on the keypair the old chart left in the
// enrolment Secret rather than go offline.
func TestAnOldChartsRBACFallsBackToTheKeypairInTheEnrolmentSecret(t *testing.T) {
	w := newEnrollWorld(t, true, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{})
	w.enrolOnce(t)

	id := w.secret(t, auth.DefaultIdentitySecret)
	old := w.secret(t, "enrollment")
	old.Data[auth.PrivateKeyKey] = id.Data[auth.PrivateKeyKey]
	old.Data[auth.PublicKeyKey] = id.Data[auth.PublicKeyKey]
	if err := w.k8s.Update(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	if err := w.k8s.Delete(context.Background(), id); err != nil {
		t.Fatal(err)
	}

	forbidden := func(key client.ObjectKey) error {
		return apierrors.NewForbidden(corev1.Resource("secrets"), key.Name, errors.New("no RBAC"))
	}
	w.k8s = interceptor.NewClient(w.k8s.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*corev1.Secret); ok && key.Name == auth.DefaultIdentitySecret {
				return forbidden(key)
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*corev1.Secret); ok && obj.GetName() == auth.DefaultIdentitySecret {
				return forbidden(client.ObjectKeyFromObject(obj))
			}
			return c.Create(ctx, obj, opts...)
		},
	})

	beats := len(w.svc.Heartbeats())
	w.runProcess(t)
	waitFor(t, "the process under old RBAC reaches a working session", func() bool {
		return len(w.svc.Heartbeats()) > beats
	})
	if got := len(w.svc.Enrollments()); got != 1 {
		t.Fatalf("old RBAC made the connector enrol again (%d enrolments)", got)
	}
}

// TestEndpointReplacesTheConfiguredAddress covers the connector running inside the
// dagweave server: the ConnectorConfig names the public address, and the Runner dials
// the loopback it was given instead. Without the override it reaches nothing.
func TestEndpointReplacesTheConfiguredAddress(t *testing.T) {
	w := newEnrollWorld(t, true, tokenOnly(), connectorv1alpha1.ConnectorConfigStatus{})
	var cfg connectorv1alpha1.ConnectorConfig
	if err := w.k8s.Get(context.Background(), types.NamespacedName{Name: "cluster"}, &cfg); err != nil {
		t.Fatalf("get ConnectorConfig: %v", err)
	}
	cfg.Spec.DagweaveEndpoint = "https://dagweave.invalid"
	if err := w.k8s.Update(context.Background(), &cfg); err != nil {
		t.Fatalf("update ConnectorConfig: %v", err)
	}

	run := func(endpoint string) func() {
		runner := &channel.Runner{
			Client:            w.k8s,
			HTTPClient:        w.server.Client(),
			Version:           testVersion,
			HeartbeatInterval: 50 * time.Millisecond,
			BackoffBase:       10 * time.Millisecond,
			BackoffMax:        50 * time.Millisecond,
			Endpoint:          endpoint,
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- runner.Start(ctx) }()
		return func() { cancel(); <-done }
	}

	stop := run("")
	time.Sleep(300 * time.Millisecond)
	stop()
	if got := len(w.svc.Enrollments()); got != 0 {
		t.Fatalf("with no override the Runner enrolled %d times against the mock, want 0", got)
	}

	stop = run(w.server.URL)
	defer stop()
	waitFor(t, "enrols through the override", func() bool { return len(w.svc.Enrollments()) == 1 })
	waitFor(t, "reaches a working session", func() bool { return len(w.svc.Heartbeats()) >= 1 })
}
