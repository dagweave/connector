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

// What the forwarder does with a batch, measured at the socket dagweave would
// be on. Nothing here checks that dagweave would accept what is minted: a fake
// upstream cannot, so that proof lives in test/contract against the real
// verifier, and these cases stay about the relay's own behaviour.
package logfwd

import (
	"context"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/golang-jwt/jwt/v5"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/auth"
)

const (
	systemNS    = "connector-system"
	secretName  = "connector-identity"
	connectorID = "conn-1"
	batch       = `{"streams":[{"stream":{"workflow":"w1"},"values":[["1","hello"]]}]}`
)

// upstream stands in for dagweave, recording what a forward actually carried.
// It counts connections as well as requests: a batch the forwarder refuses
// early costs no socket, and a request that dies mid-body may never reach a
// handler, so requests alone cannot tell the two apart.
type upstream struct {
	mu       sync.Mutex
	conns    int
	reqs     []*http.Request
	bodies   []string
	status   int
	statuses []int
}

func (u *upstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	u.mu.Lock()
	u.reqs = append(u.reqs, r.Clone(context.Background()))
	u.bodies = append(u.bodies, string(body))
	status := u.status
	if len(u.statuses) > 0 {
		status, u.statuses = u.statuses[0], u.statuses[1:]
	}
	u.mu.Unlock()
	if status == 0 {
		status = http.StatusNoContent
	}
	w.WriteHeader(status)
}

func (u *upstream) seen() ([]*http.Request, []string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]*http.Request(nil), u.reqs...), append([]string(nil), u.bodies...)
}

func (u *upstream) dialled() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.conns
}

// serve starts the upstream with connection accounting turned on.
func (u *upstream) serve(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(u)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state != http.StateNew {
			return
		}
		u.mu.Lock()
		u.conns++
		u.mu.Unlock()
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

// world is one fake cluster, one fake dagweave, and the forwarder between them.
type world struct {
	k8s     client.Client
	up      *upstream
	upURL   string
	fwd     *Forwarder
	pushURL string
}

// newWorld seeds the cluster state the forwarder reads. An empty enrolledID
// stages an install whose channel has not enrolled yet; a nil privateKey stages
// one whose keypair has not been written.
func newWorld(t *testing.T, enrolledID string, privateKey []byte) *world {
	t.Helper()

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}

	up := &upstream{}
	upSrv := up.serve(t)

	// The key lives in the identity Secret; the enrolment Secret holds only the token.
	data := map[string][]byte{}
	if privateKey != nil {
		data[auth.PrivateKeyKey] = privateKey
	}
	k8s := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: systemNS},
				Data:       data,
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: "enrollment", Namespace: systemNS},
				Data:       map[string][]byte{auth.EnrollmentTokenKey: []byte("tok")},
			},
			&connectorv1alpha1.ConnectorConfig{
				ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
				Spec: connectorv1alpha1.ConnectorConfigSpec{
					DagweaveEndpoint:    upSrv.URL,
					EnrollmentSecretRef: corev1.SecretReference{Name: "enrollment", Namespace: systemNS},
				},
				Status: connectorv1alpha1.ConnectorConfigStatus{ConnectorID: enrolledID},
			},
		).
		WithStatusSubresource(&connectorv1alpha1.ConnectorConfig{}).
		Build()

	f := &Forwarder{Client: k8s, Upstream: upSrv.Client()}
	fwdSrv := httptest.NewServer(f.Handler())
	t.Cleanup(fwdSrv.Close)

	return &world{k8s: k8s, up: up, upURL: upSrv.URL, fwd: f, pushURL: fwdSrv.URL + "/loki/api/v1/push"}
}

// enrolled is the ordinary case: an id on the status and a key in the Secret.
func enrolled(t *testing.T) *world {
	t.Helper()
	kp, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate keypair: %v", err)
	}
	return newWorld(t, connectorID, kp.Private)
}

// post ships one batch the way Vector's loki sink would.
func post(t *testing.T, url string, header http.Header, body string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if err != nil {
		t.Fatalf("build push: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	maps.Copy(req.Header, header)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// The batch reaches dagweave byte for byte, with the framing headers Vector set
// and an Authorization the forwarder minted, not one anyone handed it.
func TestForwarderShipsTheBatchUnderItsOwnCredential(t *testing.T) {
	w := enrolled(t)

	hdr := http.Header{"Content-Encoding": {"snappy"}}
	if resp := post(t, w.pushURL, hdr, batch); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("push answered %d, want 204", resp.StatusCode)
	}

	reqs, bodies := w.up.seen()
	if len(reqs) != 1 {
		t.Fatalf("dagweave saw %d pushes, want 1", len(reqs))
	}
	if bodies[0] != batch {
		t.Errorf("dagweave received %q, want the batch verbatim %q", bodies[0], batch)
	}
	if got := reqs[0].URL.Path; got != ingestPath {
		t.Errorf("forwarded to %q, want %q", got, ingestPath)
	}
	if got := reqs[0].Header.Get("Content-Encoding"); got != "snappy" {
		t.Errorf("Content-Encoding upstream = %q, want snappy; Loki cannot read a body framed differently than it is labelled", got)
	}
	if got := reqs[0].Header.Get("Authorization"); !strings.HasPrefix(got, "Bearer ") {
		t.Errorf("Authorization upstream = %q, want a minted bearer assertion", got)
	}
}

// A pod in the user's cluster can post here, so whatever identity it names has
// to stop at this handler.
func TestForwarderDropsWhatTheLocalCallerClaims(t *testing.T) {
	w := enrolled(t)

	hdr := http.Header{
		"Authorization":  {"Bearer forged-by-a-pod-in-the-cluster"},
		"X-Scope-Orgid":  {"someone-elses-team"},
		"X-Forwarded-By": {"a-header-nobody-allowlisted"},
	}
	post(t, w.pushURL, hdr, batch)

	reqs, _ := w.up.seen()
	if len(reqs) != 1 {
		t.Fatalf("dagweave saw %d pushes, want 1", len(reqs))
	}
	if got := reqs[0].Header.Get("Authorization"); got == "Bearer forged-by-a-pod-in-the-cluster" {
		t.Errorf("the caller's own Authorization was forwarded verbatim; a local pod would be presenting its own credential to dagweave")
	}
	if got := reqs[0].Header.Get("X-Scope-OrgID"); got != "" {
		t.Errorf("X-Scope-OrgID upstream = %q, want none; the tenant is not the pusher's to name", got)
	}
	if got := reqs[0].Header.Get("X-Forwarded-By"); got != "" {
		t.Errorf("X-Forwarded-By upstream = %q, want none; the outbound headers are an allowlist, not a copy", got)
	}
}

// dagweave's status is Vector's retry decision, so it comes back as it was.
func TestForwarderRelaysTheStatusDagweaveChose(t *testing.T) {
	w := enrolled(t)
	w.up.status = http.StatusTooManyRequests

	resp := post(t, w.pushURL, nil, batch)
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("dagweave answered 429 and the forwarder relayed %d; a status that is not retryable turns a throttle into lost logs", resp.StatusCode)
	}
}

// A batch over the ceiling is refused before a socket to dagweave is opened,
// so 8 MiB does not cross the network only to be thrown away.
func TestForwarderRefusesABatchOverTheCeiling(t *testing.T) {
	w := enrolled(t)

	resp := post(t, w.pushURL, nil, strings.Repeat("x", maxPushBytes+1))
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("a batch over the %d byte ceiling was answered %d, want 413", maxPushBytes, resp.StatusCode)
	}
	if n := w.up.dialled(); n != 0 {
		t.Errorf("the forwarder opened %d connections to dagweave for a batch it could refuse itself, want 0", n)
	}
	body, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(body), "batch.max_bytes") {
		t.Errorf("the refusal reads %q; it is the only place an operator is told which sink setting to lower", strings.TrimSpace(string(body)))
	}
}

// Before enrolment there is nothing to sign with, and what Vector is told about
// that decides whether the batch survives: it retries a 5xx and drops a 4xx.
func TestForwarderAsksVectorToWaitBeforeEnrolment(t *testing.T) {
	for _, tc := range []struct {
		name       string
		enrolledID string
		privateKey []byte
	}{
		{"no connector id on the status yet", "", []byte(nil)},
		{"an id but no keypair written yet", connectorID, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newWorld(t, tc.enrolledID, tc.privateKey)
			resp := post(t, w.pushURL, nil, batch)
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("a connector with %s answered %d, want 503: Vector drops a batch a 4xx refused", tc.name, resp.StatusCode)
			}
		})
	}
}

// A 401 says the key this process holds is not the one dagweave has. Re-reading
// the Secret is what turns that from a permanent outage into one bad batch.
func TestForwarderRereadsTheKeyAfterDagweaveRefusesIt(t *testing.T) {
	w := enrolled(t)
	w.up.statuses = []int{http.StatusUnauthorized, http.StatusNoContent}

	post(t, w.pushURL, nil, batch)

	rotated, err := auth.GenerateKeyPair()
	if err != nil {
		t.Fatalf("generate keypair: %v", err)
	}
	var sec corev1.Secret
	if err := w.k8s.Get(context.Background(), types.NamespacedName{Name: secretName, Namespace: systemNS}, &sec); err != nil {
		t.Fatalf("get secret: %v", err)
	}
	sec.Data[auth.PrivateKeyKey] = rotated.Private
	if err := w.k8s.Update(context.Background(), &sec); err != nil {
		t.Fatalf("update secret: %v", err)
	}

	post(t, w.pushURL, nil, batch)

	reqs, _ := w.up.seen()
	if len(reqs) != 2 {
		t.Fatalf("dagweave saw %d pushes, want 2", len(reqs))
	}
	if reqs[0].Header.Get("Authorization") == reqs[1].Header.Get("Authorization") {
		t.Fatal("the same assertion was sent twice, so the mint is not per batch")
	}
	if !signedBy(t, reqs[1].Header.Get("Authorization"), rotated) {
		t.Error("the push after a 401 was signed by the old key; a rotated keypair would need a pod restart to pick up")
	}
}

// A push carries an assertion dagweave will not spend by jti, so a captured copy
// works until it expires. The endpoint it goes to has to be one that hides it.
func TestForwarderWillNotShipAnAssertionInCleartext(t *testing.T) {
	w := enrolled(t)

	var cfg connectorv1alpha1.ConnectorConfigList
	if err := w.k8s.List(context.Background(), &cfg); err != nil {
		t.Fatalf("list ConnectorConfig: %v", err)
	}
	cfg.Items[0].Spec.DagweaveEndpoint = "http://api.dagweave.example"
	if err := w.k8s.Update(context.Background(), &cfg.Items[0]); err != nil {
		t.Fatalf("update ConnectorConfig: %v", err)
	}

	resp := post(t, w.pushURL, nil, batch)
	body, _ := io.ReadAll(resp.Body)

	// A failed dial refuses the same batch, so the reason is what has to be read.
	if resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(body), "must use https") {
		t.Fatalf("pushing to a plaintext endpoint answered %d (%s); it should have been refused before the assertion was minted",
			resp.StatusCode, strings.TrimSpace(string(body)))
	}
}

// Vector health-checks a sink before it ships anything, and Loki answers /ready.
func TestForwarderAnswersTheSinkHealthcheck(t *testing.T) {
	w := enrolled(t)

	resp, err := http.Get(strings.TrimSuffix(w.pushURL, "/loki/api/v1/push") + "/ready")
	if err != nil {
		t.Fatalf("healthcheck: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("readiness answered %d, want 200; Vector logs a sink healthcheck failure at every pod start", resp.StatusCode)
	}
}

// signedBy reports whether a bearer assertion verifies against one keypair.
// Deliberately not a claim-by-claim check: whether dagweave would accept these
// claims is settled in test/contract, against dagweave's own verifier.
func signedBy(t *testing.T, authHeader string, kp auth.KeyPair) bool {
	t.Helper()
	raw, ok := strings.CutPrefix(authHeader, "Bearer ")
	if !ok {
		t.Fatalf("Authorization %q is not a bearer token", authHeader)
	}
	_, err := jwt.ParseWithClaims(raw, &jwt.RegisteredClaims{},
		func(*jwt.Token) (any, error) { return kp.Public, nil },
		jwt.WithValidMethods([]string{"EdDSA"}))
	return err == nil
}

// The dagweave server that runs the connector in-process points the forwarder at
// its own loopback, so the ConnectorConfig's public address is never dialled.
func TestEndpointReplacesTheConfiguredAddress(t *testing.T) {
	pointAway := func(w *world) {
		t.Helper()
		var cfg connectorv1alpha1.ConnectorConfigList
		if err := w.k8s.List(context.Background(), &cfg); err != nil {
			t.Fatalf("list ConnectorConfig: %v", err)
		}
		cfg.Items[0].Spec.DagweaveEndpoint = "https://dagweave.invalid"
		if err := w.k8s.Update(context.Background(), &cfg.Items[0]); err != nil {
			t.Fatalf("update ConnectorConfig: %v", err)
		}
	}

	without := enrolled(t)
	pointAway(without)
	if resp := post(t, without.pushURL, nil, batch); resp.StatusCode == http.StatusNoContent {
		t.Fatalf("with no override the push to an unresolvable endpoint answered 204")
	}
	if n := without.up.dialled(); n != 0 {
		t.Fatalf("with no override dagweave was dialled %d times, want 0", n)
	}

	with := enrolled(t)
	pointAway(with)
	with.fwd.Endpoint = with.upURL
	if resp := post(t, with.pushURL, nil, batch); resp.StatusCode != http.StatusNoContent {
		t.Fatalf("push through the override answered %d, want 204", resp.StatusCode)
	}
	if reqs, _ := with.up.seen(); len(reqs) != 1 {
		t.Fatalf("dagweave saw %d pushes through the override, want 1", len(reqs))
	}
}
