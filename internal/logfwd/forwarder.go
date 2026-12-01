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

// Package logfwd carries Vector's Loki batches to dagweave's POST
// /api/logs/push under the connector's own enrolled identity. Vector cannot
// sign an Ed25519 assertion and the connector holds the key, so the connector
// has to sit in the push path; that is the only reason log bytes touch this
// process at all.
//
// It is a relay, not a queue. Vector already retries and buffers to disk, so
// dagweave's status is handed back untouched and an unshipped batch stays
// Vector's to hold. Nothing here parses, splits or counts what it forwards.
package logfwd

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/auth"
)

// pushPath is where Vector's loki sink POSTs. Keeping Loki's own path means the
// chart repoints the sink's `endpoint` and changes nothing else about it.
const pushPath = "POST /loki/api/v1/push"

// readyPath is Loki's readiness path. Vector health-checks a sink at start and
// its docs do not say what it asks for, so this answers what Loki would.
const readyPath = "GET /ready"

// ingestPath is the route on dagweave that terminates a push.
const ingestPath = "/api/logs/push"

// maxPushBytes is dagweave's own ceiling on one push (api/log_ingest.go).
// Refusing here spends neither a signature nor a WAN round trip on a batch that
// cannot land, and the connector will not split one instead: re-framing a Loki
// payload means decoding it, which is how a relay turns into a participant.
const maxPushBytes = 8 << 20

// assertionTTL is how long a minted ingest assertion lives. dagweave refuses an
// expiry more than 15 minutes ahead, so this sits far enough inside the ceiling
// that neither a skewed clock nor a slow push can carry a mint over it.
const assertionTTL = auth.DefaultTTL

// upstreamTimeout bounds one forward. It is longer than the 30s dagweave allows
// its own hop to Loki, so a slow Loki reaches Vector as the status dagweave chose
// and not as a gateway timeout this process invented.
const upstreamTimeout = 60 * time.Second

// readHeaderTimeout keeps a connection that sends no request off the listener.
const readHeaderTimeout = 10 * time.Second

// Forwarder is the connector's log ingest listener: it accepts Vector's batches
// on a cluster-internal port and forwards each one to dagweave with a fresh
// assertion. It satisfies manager.Runnable.
type Forwarder struct {
	// Addr is the listen address, e.g. ":8082". Required.
	Addr string

	// Client reads the singleton ConnectorConfig and the identity Secret. The
	// manager client serves the first from its cache and the second straight
	// from the API server, which is why the key is cached below. Required.
	Client client.Client

	// Upstream is the client used for the forward to dagweave. Nil builds one.
	Upstream *http.Client

	// IdentitySecret names the Secret the channel keeps the enrolled key in, in
	// the enrolment Secret's namespace. Empty means auth.DefaultIdentitySecret.
	IdentitySecret string

	// Endpoint, when set, replaces the ConnectorConfig's dagweaveEndpoint, as on
	// the channel. The dagweave server sets it when it runs the connector itself.
	Endpoint string

	mu     sync.Mutex
	cached *auth.KeyPair
}

// NeedLeaderElection is false, unlike everything else the connector runs. The
// Service in front of this fans out over every ready pod, so a standby that
// refused would fail half the batches; and there is nothing leader-scoped to
// miss, because both replicas read the same enrolled id and the same key.
func (f *Forwarder) NeedLeaderElection() bool { return false }

// Start serves until ctx is cancelled.
func (f *Forwarder) Start(ctx context.Context) error {
	log := logf.FromContext(ctx).WithName("logfwd")

	if f.Upstream == nil {
		f.Upstream = &http.Client{Timeout: upstreamTimeout}
	}

	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", f.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", f.Addr, err)
	}

	srv := &http.Server{Handler: f.Handler(), ReadHeaderTimeout: readHeaderTimeout}
	log.Info("log forwarder listening", "addr", f.Addr,
		"reachable", "in-cluster only, no inbound path from outside the cluster")

	done := make(chan struct{})
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.WithoutCancel(ctx))
		close(done)
	}()
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve log forwarder: %w", err)
	}
	<-done
	return nil
}

// Handler is what the listener serves, exported so a test drives the real
// routes instead of a copy of them.
func (f *Forwarder) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(pushPath, f.push)
	mux.HandleFunc(readyPath, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

// push relays one batch.
//
// The status it writes back is Vector's retry decision, so dagweave's answer is
// passed through unchanged: a 429 turned into a 204 would turn a throttle into
// lost logs.
//
// Whoever posted the batch is a pod on the user's network holding no credential,
// so the only headers repeated upstream are the two that say how the body is
// framed. Its own Authorization and X-Scope-OrgID go no further than this
// handler, and dagweave resolves the tenant from the assertion minted below.
func (f *Forwarder) push(w http.ResponseWriter, r *http.Request) {
	log := logf.FromContext(r.Context()).WithName("logfwd")

	// Vector buffers a batch whole and so names a length; the reader below bounds a chunked body that does not.
	if r.ContentLength > maxPushBytes {
		http.Error(w, fmt.Sprintf("batch of %d bytes is over the %d byte ceiling; lower the sink's batch.max_bytes",
			r.ContentLength, maxPushBytes), http.StatusRequestEntityTooLarge)
		return
	}

	id, kp, endpoint, err := f.identity(r.Context())
	if err != nil {
		// 503 and not 401, because a connector that has not enrolled yet is still starting and Vector retries a 5xx.
		log.V(1).Info("no identity to push with yet", "reason", err.Error())
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	// Minted per batch: a held assertion has a boundary where it expires in flight, and signing costs microseconds.
	token, err := auth.NewTokenSource(id, kp.Private,
		auth.WithAudience(auth.LogIngestAudience), auth.WithTTL(assertionTTL)).Token()
	if err != nil {
		log.Error(err, "could not mint an ingest assertion")
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	out, err := http.NewRequestWithContext(r.Context(), http.MethodPost, endpoint,
		http.MaxBytesReader(w, r.Body, maxPushBytes))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	out.ContentLength = r.ContentLength
	for _, h := range []string{"Content-Type", "Content-Encoding"} {
		if v := r.Header.Get(h); v != "" {
			out.Header.Set(h, v)
		}
	}
	out.Header.Set("Authorization", "Bearer "+token)

	resp, err := f.Upstream.Do(out)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			http.Error(w, tooBig.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		log.Error(err, "forward to dagweave failed")
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusUnauthorized {
		// A regenerated keypair is the one way the cached key goes stale, and dropping it here saves a pod restart.
		f.forgetKey()
		log.Error(errors.New(resp.Status), "dagweave refused the assertion", "connectorID", id)
	}

	// Vector logs whatever comes back here, so it wants a reason and not a page of one.
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(body)
}

// identity resolves who this connector is and where its pushes go. All of it
// comes from the ConnectorConfig the channel enrolled against, so an install
// that has not enrolled has no identity here either.
func (f *Forwarder) identity(ctx context.Context) (string, auth.KeyPair, string, error) {
	var list connectorv1alpha1.ConnectorConfigList
	if err := f.Client.List(ctx, &list); err != nil {
		return "", auth.KeyPair{}, "", fmt.Errorf("list ConnectorConfig: %w", err)
	}
	if len(list.Items) == 0 {
		return "", auth.KeyPair{}, "", errors.New("no ConnectorConfig found. Install with connectorConfig.create=true and connectorConfig.dagweaveEndpoint set, or apply your own ConnectorConfig (see the chart README)")
	}
	cfg := &list.Items[0]
	if cfg.Status.ConnectorID == "" {
		return "", auth.KeyPair{}, "", errors.New("the connector has not enrolled with dagweave yet")
	}
	endpoint := cfg.Spec.DagweaveEndpoint
	if f.Endpoint != "" {
		endpoint = f.Endpoint
	}
	if err := auth.ValidateEndpoint(endpoint); err != nil {
		return "", auth.KeyPair{}, "", err
	}

	kp, err := f.keyPair(ctx, cfg.Spec.EnrollmentSecretRef)
	if err != nil {
		return "", auth.KeyPair{}, "", err
	}
	return cfg.Status.ConnectorID, kp, strings.TrimRight(endpoint, "/") + ingestPath, nil
}

// keyPair reads the enrolled private key, once. The manager client never caches
// a Secret, so re-reading it would be an API server round trip per batch.
func (f *Forwarder) keyPair(ctx context.Context, ref corev1.SecretReference) (auth.KeyPair, error) {
	f.mu.Lock()
	cached := f.cached
	f.mu.Unlock()
	if cached != nil {
		return *cached, nil
	}

	key := types.NamespacedName{Name: f.IdentitySecret, Namespace: ref.Namespace}
	if key.Name == "" {
		key.Name = auth.DefaultIdentitySecret
	}
	id, found, err := auth.LoadIdentity(ctx, f.Client, key)
	if apierrors.IsForbidden(err) {
		// Pre-0.9 chart RBAC: the key is still in the enrolment Secret.
		kp, ok, lerr := auth.LegacyKeyPair(ctx, f.Client, ref)
		if lerr != nil {
			return auth.KeyPair{}, lerr
		}
		id, found, err = auth.Identity{KeyPair: kp}, ok, nil
	}
	if err != nil {
		return auth.KeyPair{}, err
	}
	if !found {
		// The channel writes this on first start, so an absent one means enrolment is in flight, not misconfigured.
		return auth.KeyPair{}, fmt.Errorf("identity secret %s holds no %s yet", key, auth.PrivateKeyKey)
	}
	kp := id.KeyPair

	f.mu.Lock()
	f.cached = &kp
	f.mu.Unlock()
	return kp, nil
}

// forgetKey drops the cached key so the next batch re-reads the Secret.
func (f *Forwarder) forgetKey() {
	f.mu.Lock()
	f.cached = nil
	f.mu.Unlock()
}
