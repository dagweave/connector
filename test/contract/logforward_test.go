// The log push handshake against the real verifier. The connector's own tests
// can only check that it sends an assertion; whether dagweave would accept one
// is a question only dagweave's verifyConnectorAssertion can answer, and it is
// answered here, through the real OuterHandler mount with a fake Loki behind it.
package contract

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connauth "github.com/dagweave/connector/internal/auth"
	"github.com/dagweave/connector/internal/logfwd"
	dwapi "github.com/dagweave/dagweave/api"
	dwstore "github.com/dagweave/dagweave/store"
)

// The tenant nobody proved, which a push may name but never reach.
const forgedTenant = "some-other-team"

const logBatch = `{"streams":[{"stream":{"workflow":"w1"},"values":[["1","hello"]]}]}`

// loki records which tenant each batch was written to, so the assertions are
// about what Loki received and not about what anything intended.
type loki struct {
	mu     sync.Mutex
	orgs   []string
	bodies []string
	status int
}

func (l *loki) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	l.mu.Lock()
	l.orgs = append(l.orgs, r.Header.Get("X-Scope-OrgID"))
	l.bodies = append(l.bodies, string(body))
	status := l.status
	l.mu.Unlock()
	if status == 0 {
		status = http.StatusNoContent
	}
	w.WriteHeader(status)
}

func (l *loki) writes() ([]string, []string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.orgs...), append([]string(nil), l.bodies...)
}

// pushWorld is one enrolled connector, one real dagweave, one fake Loki, and the
// connector's forwarder listening where Vector's loki sink would push.
type pushWorld struct {
	loki    *loki
	pushURL string
}

// newPushWorld enrolls a connector in dagweave's own store and hands the same
// private key to the forwarder, because dagweave checks the signature against the
// public half it recorded at enrolment.
func newPushWorld(t *testing.T) *pushWorld {
	t.Helper()

	kp, err := connauth.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate keypair: %v", err)
	}

	st := dwstore.NewMemory()
	id, _, err := st.CreateConnector(ownerID, "forwarder")
	if err != nil {
		t.Fatalf("CreateConnector: %v", err)
	}
	if err := st.BindEnrollment(id, kp.Public, clusterID, testVersion); err != nil {
		t.Fatalf("BindEnrollment: %v", err)
	}

	lk := &loki{}
	lokiSrv := httptest.NewServer(lk)
	t.Cleanup(lokiSrv.Close)

	dispatcher := dwapi.NewDispatcher()
	dispatcher.Store = st
	srv := &dwapi.Server{
		Store: st, Connectors: st, Runs: st, Dispatcher: dispatcher,
		LogIngest: dwapi.NewLokiIngest(lokiSrv.URL, st),
	}
	dwSrv := httptest.NewServer(srv.OuterHandler(dwapi.NewConnectorService(st, st, dispatcher, nil)))
	t.Cleanup(dwSrv.Close)

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: connauth.DefaultIdentitySecret, Namespace: systemNS},
			Data:       map[string][]byte{connauth.PrivateKeyKey: kp.Private},
		},
		&connectorv1alpha1.ConnectorConfig{
			ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
			Spec: connectorv1alpha1.ConnectorConfigSpec{
				DagweaveEndpoint:    dwSrv.URL,
				EnrollmentSecretRef: corev1.SecretReference{Name: "enrollment", Namespace: systemNS},
			},
			Status: connectorv1alpha1.ConnectorConfigStatus{ConnectorID: id},
		},
	).WithStatusSubresource(&connectorv1alpha1.ConnectorConfig{}).Build()

	fwd := httptest.NewServer((&logfwd.Forwarder{Client: k8s, Upstream: dwSrv.Client()}).Handler())
	t.Cleanup(fwd.Close)

	return &pushWorld{loki: lk, pushURL: fwd.URL + "/loki/api/v1/push"}
}

// pushBatch ships one batch at the forwarder, optionally claiming an identity.
func pushBatch(t *testing.T, url, claimedAuth, claimedTenant, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("build push: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if claimedAuth != "" {
		req.Header.Set("Authorization", claimedAuth)
	}
	if claimedTenant != "" {
		req.Header.Set("X-Scope-OrgID", claimedTenant)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// The one that matters: dagweave verified the assertion the connector minted,
// resolved the team from the connector row it authenticated, and Loki was
// written to under that team. A mint dagweave would refuse fails right here.
func TestLogForwarderPushIsAcceptedAndLandsInItsOwnTenant(t *testing.T) {
	w := newPushWorld(t)

	resp := pushBatch(t, w.pushURL, "", "", logBatch)
	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("dagweave answered %d (%s), want 204: the cluster that proved its identity cannot ship logs",
			resp.StatusCode, strings.TrimSpace(string(body)))
	}

	orgs, bodies := w.loki.writes()
	if len(orgs) != 1 {
		t.Fatalf("loki was written to %d times, want 1", len(orgs))
	}
	if orgs[0] != ownerID {
		t.Errorf("loki wrote to tenant %q, want %q", orgs[0], ownerID)
	}
	if bodies[0] != logBatch {
		t.Errorf("loki received %q, want the batch verbatim %q", bodies[0], logBatch)
	}
}

// A pod in the user's cluster can reach the forwarder and can put whatever
// it likes in the headers. Neither half of what it claims survives the pair.
func TestLogForwarderIgnoresWhatTheLocalPusherClaims(t *testing.T) {
	w := newPushWorld(t)

	resp := pushBatch(t, w.pushURL, "Bearer not-an-assertion", forgedTenant, logBatch)
	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("a push carrying a forged credential was answered %d (%s), want 204: "+
			"the forwarder presented the caller's credential instead of its own",
			resp.StatusCode, strings.TrimSpace(string(body)))
	}

	orgs, _ := w.loki.writes()
	if len(orgs) != 1 {
		t.Fatalf("loki was written to %d times, want 1", len(orgs))
	}
	if orgs[0] == forgedTenant {
		t.Errorf("the pusher asked for tenant %q and loki wrote to it; "+
			"the header is a request, not a claim anyone proved", forgedTenant)
	}
	if orgs[0] != ownerID {
		t.Errorf("loki wrote to tenant %q, want %q", orgs[0], ownerID)
	}
}

// Two hops, one retry decision. Loki throttles, dagweave relays it, and the
// forwarder relays it again, or Vector reads a throttle as a delivery.
func TestLogForwarderRelaysARefusalBackToVector(t *testing.T) {
	w := newPushWorld(t)
	w.loki.status = http.StatusTooManyRequests

	resp := pushBatch(t, w.pushURL, "", "", logBatch)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("loki answered 429 and the pusher was told %d; "+
			"a status that is not retryable turns a throttle into lost logs", resp.StatusCode)
	}
}
