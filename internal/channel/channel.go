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

// Package channel implements the connector's outbound connect channel to
// dagweave: the persistent, connector-initiated link over which dagweave pushes
// work down and the connector reports results back up.
//
// The channel is outbound-only. The connector opens every connection; the
// cluster never accepts inbound traffic. The flow is:
//
//	enroll (once) -> open Commands server-stream -> dispatch each Command via the
//	executor -> report a StatusUpdate up the ReportStatus client-stream, while a
//	Heartbeat ticks in the background. On any stream/connection drop the Runner
//	reconnects with exponential backoff and reopens the streams, keeping the same
//	enrolled connector identity.
//
// Runner implements controller-runtime's manager.Runnable and is added with
// mgr.Add. Because it does not implement manager.LeaderElectionRunnable, the
// manager runs it only on the elected leader: two replicas applying the same
// workflow would submit duplicate runs, so the channel must have a single
// writer.
package channel

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
	"github.com/dagweave/connector/internal/artifacts"
	"github.com/dagweave/connector/internal/auth"
	"github.com/dagweave/connector/internal/ephemeralns"
	"github.com/dagweave/connector/internal/executor"
	"github.com/dagweave/connector/internal/features"
	"github.com/dagweave/connector/internal/runidentity"
	"github.com/dagweave/connector/internal/source"
)

// ArchiveReader lists archived workflows as the StatusUpdates the live watch
// would have sent. The channel stamps the Argo instance id, since the reader does
// not know which ArgoConnection serves a namespace.
type ArchiveReader interface {
	ListArchived(ctx context.Context, namespace, namePrefix string, limit int) ([]*connectorv1.StatusUpdate, error)
}

// SourceReader answers the connector's source read commands (ListSourceItems /
// GetSourceItem) by resolving a SourceRef to its operator-provisioned Secret and
// reading a bounded, read-only, parameterized result. It is satisfied by
// *source.Reader and injected on the Runner so the channel need not own the
// driver. A nil SourceReader means source reads are unconfigured and every such
// command is answered with an error result (never a panic).
type SourceReader interface {
	ListSourceItems(ctx context.Context, src *connectorv1.SourceRef, cursor, query string) ([]source.Item, string, error)
	GetSourceItem(ctx context.Context, src *connectorv1.SourceRef, itemID string) ([]byte, error)
}

// ArtifactUploader puts one attached file into the user's own object store
// and reports the key it landed under. It is satisfied by *artifacts.Uploader and
// injected on the Runner so the channel need not own the S3 client. A nil
// ArtifactUploader means the write path was never wired and every upload command
// is answered with an error result: the only variant that writes outside the
// Kubernetes API should be absent by default, not merely refused.
type ArtifactUploader interface {
	Upload(ctx context.Context, refKey string, cfg artifacts.Config, req artifacts.Request) (artifacts.Object, error)
}

// ArtifactFetcher reads one artifact's bytes back out of that same store, for a
// FetchArtifact command. Satisfied by *artifacts.Fetcher.
type ArtifactFetcher interface {
	Fetch(ctx context.Context, refKey string, cfg artifacts.Config, req artifacts.FetchRequest) ([]byte, error)
}

// ArtifactRenewer signs a fresh download URL for one object, for a
// RenewArtifactLink command. Satisfied by *artifacts.Resolver.
type ArtifactRenewer interface {
	Renew(ctx context.Context, refKey string, cfg artifacts.Config, bucket, key string) (string, time.Time, error)
}

// LogTail hands back the connector's own most recent log lines. It is satisfied
// by *selflog.Buffer, injected on the Runner so the channel need not own the
// logger fan-out. A nil LogTail means the tail was never wired and every
// GetConnectorLogs command is answered with an error result.
type LogTail interface {
	Tail(n int) (lines []string, truncated bool)
}

// Defaults for the Runner's tunable knobs.
const (
	// defaultLogTailLines answers a request that names no line count.
	defaultLogTailLines = 200

	// maxLogTailLines caps what one read can pull across the perimeter.
	maxLogTailLines = 2000

	defaultHeartbeatInterval = 30 * time.Second
	defaultBackoffBase       = 1 * time.Second
	defaultBackoffMax        = 30 * time.Second
	defaultBackoffFactor     = 2.0
	defaultVersion           = "dev"

	// statusBufferSize bounds how many StatusUpdates may queue between the
	// dispatch/watch side and the ReportStatus sender before senders park.
	statusBufferSize = 64

	// How long to wait for dagweave's ack at half-close before giving up.
	statusAckTimeout = 5 * time.Second
)

// Well inside the shortest load balancer idle timeout seen in front of dagweave, which was 50s. A var so tests can shorten it.
var statusKeepaliveInterval = 25 * time.Second

// Three keepalive intervals of silence on Commands means the connection is dead, however it looks from here.
var commandsIdleTimeout = 90 * time.Second

// How long an enrolled leader may go without hearing from dagweave before the liveness probe fails.
var streamDeadAfter = 5 * time.Minute

// A heartbeat is a unary call; without a deadline a black-holed connection parks it until the session ends.
const heartbeatTimeout = 30 * time.Second

// Runner is the manager.Runnable that owns the outbound channel to dagweave.
// One instance runs on the elected leader for the lifetime of the process.
type Runner struct {
	// heardAt is when dagweave last proved the command stream alive, in unix nanos. Zero until enrolled.
	heardAt atomic.Int64

	// Client reads the singleton ConnectorConfig and the enrollment Secret. In
	// production this is the manager client; in tests it is the envtest client.
	Client client.Client

	// Reader does two heartbeat scans: it samples workflow pods for the Argo
	// version, and it reads finished workflows for Argo's trace id. Both go
	// direct to the API server, uncached, so neither starts an informer over
	// every pod or workflow in the cluster. Nil leaves the version and the
	// tracing state unreported.
	Reader client.Reader

	// ScrapeClient reads the workflow-controller's metrics port, where Argo
	// publishes its own build. Injectable for tests; defaults to a client that
	// accepts the controller's self-signed certificate.
	ScrapeClient *http.Client

	// TargetNamespaces is the served set from --target-namespaces, empty when the
	// connector serves every namespace. It is the install shape the version scan
	// needs: a non-empty set means the chart granted pods per namespace and
	// nothing cluster-scoped, so a cluster-wide list would only be refused.
	TargetNamespaces []string

	// Discovery answers the cluster's own Kubernetes version and which API groups
	// it serves. Nil leaves both unreported.
	Discovery clusterDiscovery

	// Executor applies the Commands received on the stream to the cluster.
	Executor *executor.Executor

	// Sources answers the source read commands (ListSourceItems/GetSourceItem),
	// reading a user's connected data source for a test-run sample. When nil,
	// source reads are unconfigured and are answered with an error result.
	Sources SourceReader

	// Uploads writes an attached file into the user's own object store for an
	// UploadRunArtifact command. Nil means the connector was built with the write
	// path unwired and every such command is refused.
	Uploads ArtifactUploader

	// Fetches reads one artifact's bytes back for a FetchArtifact command, so
	// dagweave can serve them under its own headers. Nil refuses every such
	// command, and serves_artifact_bytes on the stream request is set from it, so
	// dagweave stops asking rather than being refused each time.
	Fetches ArtifactFetcher

	// Renews signs a fresh download link for a RenewArtifactLink command. Nil
	// refuses every such command, and renews_artifact_links on the stream request
	// is set from it.
	Renews ArtifactRenewer

	// Logs answers GetConnectorLogs; nil means the tail is unwired. See reportConnectorLogs.
	Logs LogTail

	// PodName labels a log tail with the pod that produced it; empty if the chart supplied none.
	PodName string

	// Archive reads Argo's workflow archive through argo-server. Nil means no
	// argo-server URL was set, and the archive feature is reported off.
	Archive ArchiveReader

	// PodLogs reads a workflow pod's container logs for GetPodLogs. Nil means the
	// podLogs feature is reported off.
	PodLogs PodLogReader

	// AdoptedRunLogs is the chart saying its Vector also ships runs dagweave did not start.
	AdoptedRunLogs bool

	// Reporter turns each dispatched Command into the StatusUpdates to send back
	// up. Defaults to a reporter that emits one correlated update per command;
	// the status package supplies one that watches Argo and streams real phase
	// transitions. See StatusReporter.
	Reporter StatusReporter

	// HTTPClient talks to dagweave. Injectable so tests can pass an
	// httptest.Server client; defaults to a no-timeout http.Client (long-lived
	// streams must not be killed by a client timeout).
	HTTPClient connect.HTTPClient

	// Endpoint, when set, replaces the ConnectorConfig's dagweaveEndpoint. The
	// dagweave server sets it to its own loopback when it runs the connector in-process.
	Endpoint string

	// ClusterID and Version are reported at enrollment and on heartbeats.
	ClusterID string
	Version   string

	// HeartbeatInterval is how often to ping dagweave. BackoffBase/BackoffMax cap
	// the reconnect delay. Zero values fall back to the package defaults.
	HeartbeatInterval time.Duration
	BackoffBase       time.Duration
	BackoffMax        time.Duration

	// Identities builds the ServiceAccount, Role and RoleBinding a run executes
	// as, from the operator's own permission templates. Nil means run identity is
	// unconfigured and every such command is answered with an error result.
	Identities RunIdentityManager

	// Namespaces creates and deletes the namespaces a group's or a run's workloads
	// live in. Nil means ephemeral namespaces are unconfigured and every such
	// command is answered with an error result.
	Namespaces NamespaceManager

	// SelfUpdater applies a dagweave-requested connector version to the
	// connector's own Deployment. It is nil unless the process was given its own
	// Deployment identity (see cmd/main.go); when nil, update directives on the
	// heartbeat response are ignored. Only the leader holds a running Runner, so
	// there is never more than one self-updater acting.
	SelfUpdater SelfUpdater

	// IdentitySecret names the Secret the connector keeps its keypair and id in,
	// in the enrolment Secret's namespace. Empty means auth.DefaultIdentitySecret.
	IdentitySecret string

	// rejected is the last token dagweave refused for good, kept so it is not
	// spent against the enrol throttle every backoff.
	rejected rejectedToken

	// scans and cluster are what the heartbeat last read off the cluster; see
	// servedInstances. Only the heartbeat goroutine touches them.
	scans   map[string]instanceScan
	cluster clusterScan
}

// scanTTL is how long a heartbeat reuses the version, tracing and discovery
// reads. None of them changes without an upgrade, and each costs the cluster's
// API server requests on every beat.
const scanTTL = 10 * time.Minute

// instanceScan is one ArgoConnection's Argo version and tracing verdict, with
// the object it was read for so a changed spec is scanned again at once.
type instanceScan struct {
	uid           types.UID
	generation    int64
	at            time.Time
	argoVersion   string
	versionSource string
	tracing       connectorv1.TracingState
}

// clusterScan is the cluster's own Kubernetes version and resource.k8s.io state.
type clusterScan struct {
	at          time.Time
	kubeVersion string
	draVersion  string
	draState    connectorv1.DraApiState
}

// SelfUpdater applies a dagweave-requested connector version by patching the
// connector's own Deployment. It is satisfied by internal/selfupdate.Updater and
// injected on the Runner so the channel package need not import it. A nil
// SelfUpdater means self-update is unconfigured (no Deployment identity in the
// environment) and heartbeat update directives are ignored.
type SelfUpdater interface {
	ApplyVersion(ctx context.Context, requestedVersion string) (changed bool, err error)
}

// RunIdentityManager writes the three objects a run executes as, and adopts them
// onto the Workflow once it exists. Satisfied by *runidentity.Manager and
// injected so the channel package does not own the client calls.
type RunIdentityManager interface {
	Ensure(ctx context.Context, req runidentity.Request) error
	Release(ctx context.Context, namespace, name string) error
	Adopt(ctx context.Context, namespace, name string, owner metav1.OwnerReference, ownerNamespace string) error
}

// NamespaceManager creates and deletes the namespaces dagweave owns the lifecycle
// of. Satisfied by *ephemeralns.Manager and injected the same way. Delete's bool
// is "accepted but not finished": Kubernetes removes a namespace asynchronously
// and a finalizer can hold one indefinitely.
type NamespaceManager interface {
	Ensure(ctx context.Context, req ephemeralns.Request) error
	Delete(ctx context.Context, name string) (terminating bool, err error)
}

// session is the enrolled, connected state that survives across stream
// reconnects. It is built once (at first successful enrollment) and reused.
type session struct {
	connectorID string
	conn        connectorv1connect.ConnectorServiceClient
	// resumed is true when the identity came from persisted state rather than a
	// fresh enrollment handshake.
	resumed bool
}

// HealthCheck fails once an enrolled leader has heard nothing on the command stream for streamDeadAfter, so the kubelet restarts a pod that would otherwise hold the lease while doing nothing. A replica that never ran the channel, or has not enrolled, passes.
func (r *Runner) HealthCheck(_ *http.Request) error {
	at := r.heardAt.Load()
	if at == 0 {
		return nil
	}
	if silent := time.Since(time.Unix(0, at)); silent > streamDeadAfter {
		return fmt.Errorf("no command stream from dagweave for %s", silent.Round(time.Second))
	}
	return nil
}

// Start runs the channel until ctx is cancelled. It never returns a non-nil
// error for a transient failure: a Runnable that errors out tells the manager
// to shut the whole process down, so instead every failure is logged and
// retried with backoff, and Start returns nil only when ctx is cancelled.
func (r *Runner) Start(ctx context.Context) error {
	r.applyDefaults()
	log := logf.FromContext(ctx).WithName("channel")

	bo := &backoff{
		base:   r.BackoffBase,
		max:    r.BackoffMax,
		factor: defaultBackoffFactor,
		// Jitter for reconnect backoff only; weak randomness is fine here and
		// crypto/rand would be needless overhead on the hot retry path.
		rand: rand.New(rand.NewSource(time.Now().UnixNano())).Float64, //nolint:gosec // G404: non-cryptographic jitter
	}

	var sess *session
	for {
		if ctx.Err() != nil {
			return nil
		}

		if sess == nil {
			s, err := r.enroll(ctx)
			if err != nil {
				var ee *enrolError
				if !errors.As(err, &ee) || !ee.repeat {
					log.Error(err, "enrolment failed")
				}
				if ee != nil {
					if werr := r.recordEnrolmentFailure(ctx, ee.reason, ee.message); werr != nil && ctx.Err() == nil {
						log.V(1).Info("could not record the enrolment failure on the ConnectorConfig", "error", werr.Error())
					}
				}
				if waitCtx(ctx, bo.duration()) != nil {
					return nil
				}
				continue
			}
			if s.resumed {
				log.Info("resumed enrolled identity", "connectorID", s.connectorID)
			} else {
				log.Info("enrolled with dagweave", "connectorID", s.connectorID)
			}
			// Record the enrolled identity on the ConnectorConfig status. The
			// Runner is the sole writer of enrollment status; a write failure is
			// non-fatal and is retried after the next reconnect.
			if err := r.recordEnrollment(ctx, s.connectorID); err != nil && ctx.Err() == nil {
				log.Error(err, "failed to record enrolment status; continuing")
			}
			sess = s
			r.heardAt.Store(time.Now().UnixNano())
			bo.reset()
		}

		began := time.Now()
		if err := r.runSession(ctx, sess, bo); err != nil && ctx.Err() == nil {
			log.Error(err, "channel session ended; reconnecting")
			if unknownConnector(err) {
				if ferr := r.forgetConnectorID(ctx); ferr != nil {
					log.Error(ferr, "could not clear the connector id dagweave no longer knows")
				} else {
					log.Info("dagweave has no record of this connector, so it enrols again with the enrolment token", "connectorID", sess.connectorID)
					sess = nil
				}
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		if waitCtx(ctx, reconnectDelay(time.Since(began), bo)) != nil {
			return nil
		}
	}
}

// applyDefaults fills in zero-valued knobs.
func (r *Runner) applyDefaults() {
	if r.HeartbeatInterval <= 0 {
		r.HeartbeatInterval = defaultHeartbeatInterval
	}
	if r.BackoffBase <= 0 {
		r.BackoffBase = defaultBackoffBase
	}
	if r.BackoffMax <= 0 {
		r.BackoffMax = defaultBackoffMax
	}
	if r.Version == "" {
		r.Version = defaultVersion
	}
	if r.HTTPClient == nil {
		// No Timeout: the Commands server-stream is long-lived and a client
		// timeout would sever it. Connection-level failures surface as stream
		// errors and drive the reconnect loop instead.
		r.HTTPClient = &http.Client{}
	}
	if r.Reporter == nil {
		r.Reporter = defaultReporter{}
	}
	if r.ScrapeClient == nil {
		r.ScrapeClient = metricsScrapeClient()
	}
}

// enroll reads config and the connector's identity and returns a session whose
// ConnectorServiceClient carries the signing interceptor. The enrollment
// handshake spends a single-use token, so it runs once per install. After that
// the identity Secret holds the keypair and the id, and the token is never read
// again. The enrolment Secret is only ever read, so a secret tool that resets it
// to its template changes nothing here. Stream reconnects reuse the session.
func (r *Runner) enroll(ctx context.Context) (*session, error) {
	cfg, err := r.loadConfig(ctx)
	if err != nil {
		return nil, err
	}
	endpoint := cfg.Spec.DagweaveEndpoint
	if r.Endpoint != "" {
		endpoint = r.Endpoint
	}
	if err := auth.ValidateEndpoint(endpoint); err != nil {
		return nil, &enrolError{reason: reasonInvalidEndpoint, err: err,
			message: fmt.Sprintf("spec.dagweaveEndpoint cannot be used: %v", err)}
	}
	secretRef := cfg.Spec.EnrollmentSecretRef

	idKey := r.identityKey(cfg)
	id, err := r.loadIdentity(ctx, idKey, secretRef, cfg.Status.ConnectorID)
	if err != nil {
		return nil, err
	}
	kp := id.KeyPair

	// The operator-chosen cluster identity is carried on the spec; adopt it so
	// enrollment and status write-back report the configured value.
	r.ClusterID = cfg.Spec.ClusterID

	connectorID := id.ConnectorID
	resumed := connectorID != ""
	if !resumed {
		token, err := auth.ReadEnrollmentToken(ctx, r.Client, secretRef)
		if err != nil {
			return nil, enrolSecretError(fmt.Errorf("read enrolment token: %w", err), secretRef.Namespace, secretRef.Name)
		}
		// A refused token is not sent again until the Secret holds a new one, or the key changed.
		attempt := token + "\x00" + string(kp.Public)
		if r.rejected.err != nil && r.rejected.key == attempt && time.Since(r.rejected.at) < tokenRetryAfter {
			repeat := *r.rejected.err
			repeat.repeat = true
			return nil, &repeat
		}
		// Enrollment is the unauthenticated bootstrap: no signing interceptor.
		enrollClient := connectorv1connect.NewEnrollmentServiceClient(r.HTTPClient, endpoint)
		enroller := auth.Enroller{Client: enrollClient, ClusterID: r.ClusterID, Version: r.Version}
		connectorID, err = enroller.Enroll(ctx, token, kp.Public)
		if err != nil {
			ee := enrolRPCError(err, endpoint, secretRef.Namespace)
			if ee.permanent {
				r.rejected = rejectedToken{key: attempt, at: time.Now(), err: ee}
			}
			return nil, ee
		}
		id.ConnectorID = connectorID
		if err := auth.SaveIdentity(ctx, r.Client, idKey, id); err != nil {
			return nil, identitySecretError(err, idKey)
		}
	}

	// Every ConnectorService call must carry a fresh signed assertion.
	ts := auth.NewTokenSource(connectorID, kp.Private)
	conn := connectorv1connect.NewConnectorServiceClient(
		r.HTTPClient, endpoint,
		connect.WithInterceptors(auth.NewClientInterceptor(ts)),
	)
	return &session{connectorID: connectorID, conn: conn, resumed: resumed}, nil
}

// identityKey names the identity Secret, which sits beside the enrolment Secret.
func (r *Runner) identityKey(cfg *connectorv1alpha1.ConnectorConfig) types.NamespacedName {
	key := types.NamespacedName{Namespace: cfg.Spec.EnrollmentSecretRef.Namespace, Name: r.IdentitySecret}
	if key.Name == "" {
		key.Name = auth.DefaultIdentitySecret
	}
	return key
}

// unknownConnector reports whether dagweave refused the session because it has
// no row for this connector id, as after its database is restored or rebuilt.
// A bad signature, a spent assertion or a store outage reads differently, and
// keeps the identity.
func unknownConnector(err error) bool {
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		return false
	}
	said := err.Error()
	return strings.Contains(said, "unknown connector") && strings.Contains(said, "not found")
}

// forgetConnectorID keeps the keypair and drops the id from the identity Secret,
// so the next enroll spends the enrolment token again.
func (r *Runner) forgetConnectorID(ctx context.Context) error {
	cfg, err := r.loadConfig(ctx)
	if err != nil {
		return err
	}
	key := r.identityKey(cfg)
	id, found, err := auth.LoadIdentity(ctx, r.Client, key)
	if err != nil {
		return identitySecretError(err, key)
	}
	if !found {
		return nil
	}
	id.ConnectorID = ""
	return auth.SaveIdentity(ctx, r.Client, key, id)
}

// loadIdentity returns the keypair to sign with and, when it has enrolled, its
// id. It never writes to the enrolment Secret. In order:
//   - the identity Secret, when it holds a key;
//   - a keypair a connector before 0.9.0 left in the enrolment Secret, copied
//     into the identity Secret with the id from the ConnectorConfig status, so
//     an upgrade never spends a token again;
//   - a fresh keypair, saved before enrolling so a crash cannot strand the id.
func (r *Runner) loadIdentity(ctx context.Context, idKey types.NamespacedName,
	secretRef corev1.SecretReference, statusID string) (auth.Identity, error) {
	id, found, err := auth.LoadIdentity(ctx, r.Client, idKey)
	// A self-updated image under a pre-0.9 chart has no RBAC for the identity Secret yet.
	oldChart := apierrors.IsForbidden(err)
	if err != nil && !oldChart {
		return auth.Identity{}, identitySecretError(err, idKey)
	}
	if found {
		return id, nil
	}

	legacy, found, err := auth.LegacyKeyPair(ctx, r.Client, secretRef)
	if err != nil {
		return auth.Identity{}, enrolSecretError(err, secretRef.Namespace, secretRef.Name)
	}
	if found {
		id = auth.Identity{KeyPair: legacy, ConnectorID: statusID}
		if oldChart {
			logf.FromContext(ctx).Info("using the keypair in the enrolment Secret until the chart is upgraded to 0.9.0", "identitySecret", idKey)
			return id, nil
		}
	} else {
		kp, err := auth.GenerateKeyPair()
		if err != nil {
			return auth.Identity{}, err
		}
		id = auth.Identity{KeyPair: kp}
	}
	if err := auth.SaveIdentity(ctx, r.Client, idKey, id); err != nil {
		return auth.Identity{}, identitySecretError(err, idKey)
	}
	return id, nil
}

// loadConfig fetches the singleton, cluster-scoped ConnectorConfig.
func (r *Runner) loadConfig(ctx context.Context) (*connectorv1alpha1.ConnectorConfig, error) {
	var list connectorv1alpha1.ConnectorConfigList
	if err := r.Client.List(ctx, &list); err != nil {
		return nil, fmt.Errorf("list ConnectorConfig: %w", err)
	}
	if len(list.Items) == 0 {
		return nil, errors.New("no ConnectorConfig found. Install with connectorConfig.create=true and connectorConfig.dagweaveEndpoint set, or apply your own ConnectorConfig (see the chart README)")
	}
	return &list.Items[0], nil
}

// recordEnrollment writes the enrolled identity back to the ConnectorConfig
// status: enrolled=true plus the connector id, running version, and an
// "Enrolled" condition. The Runner is the single writer of enrollment status
// (the controller owns only the "Ready" condition), so there is no contention
// over these fields; the status controller preserves them because it updates
// from a fresh read. The write is idempotent: if the recorded values already
// match, it is a no-op so repeated calls (e.g. after a reconnect) do not churn
// the object. Conflicts from a concurrent controller write are retried against a
// re-read.
func (r *Runner) recordEnrollment(ctx context.Context, connectorID string) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cfg, err := r.loadConfig(ctx)
		if err != nil {
			return err
		}
		enrolledCond := meta.FindStatusCondition(cfg.Status.Conditions, conditionEnrolled)
		if cfg.Status.Enrolled &&
			cfg.Status.ConnectorID == connectorID &&
			cfg.Status.ConnectorVersion == r.Version &&
			enrolledCond != nil && enrolledCond.Status == metav1.ConditionTrue {
			return nil
		}
		cfg.Status.Enrolled = true
		cfg.Status.ConnectorID = connectorID
		cfg.Status.ConnectorVersion = r.Version
		meta.SetStatusCondition(&cfg.Status.Conditions, metav1.Condition{
			Type:               conditionEnrolled,
			Status:             metav1.ConditionTrue,
			Reason:             "Enrolled",
			Message:            "connector enrolled with dagweave",
			ObservedGeneration: cfg.Generation,
		})
		return r.Client.Status().Update(ctx, cfg)
	})
}

// servedInstances lists the ArgoConnections the connector currently serves and
// maps each to a ServedInstance for the heartbeat's topology report. Each
// ArgoConnection yields one entry per target namespace, in spec order, or one
// with an empty namespace when it lists none: its argo instance id, the
// namespace, a derived health signal, and whether Argo is tracing it. Health is
// read from the connection's "Ready" condition when present, otherwise it
// defaults to healthy so a connection with no reported status is not treated as
// down.
func (r *Runner) servedInstances(ctx context.Context) ([]*connectorv1.ServedInstance, error) {
	var list connectorv1alpha1.ArgoConnectionList
	if err := r.Client.List(ctx, &list); err != nil {
		return nil, err
	}
	now := time.Now()
	// One pass of discovery for the whole heartbeat: the cluster is the same for every instance.
	if now.Sub(r.cluster.at) >= scanTTL {
		r.cluster = clusterScan{at: now, kubeVersion: kubernetesVersion(r.Discovery)}
		r.cluster.draVersion, r.cluster.draState = draAPI(r.Discovery)
	}
	// One budget for every version scan on this beat, so an unreachable controller cannot stretch it.
	versionCtx, cancelVersions := context.WithTimeout(ctx, versionScanBudget)
	defer cancelVersions()
	scans := make(map[string]instanceScan, len(list.Items))
	out := make([]*connectorv1.ServedInstance, 0, len(list.Items))
	for i := range list.Items {
		conn := &list.Items[i]
		var namespace string
		if len(conn.Spec.Namespaces) > 0 {
			namespace = conn.Spec.Namespaces[0]
		}
		key := conn.Namespace + "/" + conn.Name
		scan, ok := r.scans[key]
		if !ok || scan.uid != conn.UID || scan.generation != conn.Generation || now.Sub(scan.at) >= scanTTL {
			scan = r.scanInstance(ctx, versionCtx, conn, namespace, now)
		}
		scans[key] = scan
		r.recordObservedArgoVersion(ctx, conn, scan.argoVersion)
		toggles := append(featureStates(conn.Spec.Features),
			&connectorv1.FeatureState{Name: adoptedRunLogsFeature, Enabled: r.AdoptedRunLogs},
			&connectorv1.FeatureState{Name: podEventsFeature, Enabled: r.Reader != nil && features.FromToggles(conn.Spec.Features).Enabled(features.Status)},
			&connectorv1.FeatureState{Name: archiveFeature, Enabled: r.Archive != nil && features.FromToggles(conn.Spec.Features).Enabled(features.Status)},
			&connectorv1.FeatureState{Name: podLogsFeature, Enabled: r.PodLogs != nil && features.FromToggles(conn.Spec.Features).Enabled(features.Logs)})
		namespaces := conn.Spec.Namespaces
		if len(namespaces) == 0 {
			namespaces = []string{""}
		}
		for _, ns := range namespaces {
			si := &connectorv1.ServedInstance{
				ArgoInstanceId: conn.Spec.ArgoInstanceID,
				Namespace:      ns,
				Healthy:        connectionHealthy(conn),
				// Reported as the operator declared it, and left empty when they did not.
				ArgoInstallScope:         conn.Spec.ArgoInstallScope,
				TraceUrlTemplate:         conn.Spec.TraceURLTemplate,
				WorkflowTraceUrlTemplate: conn.Spec.WorkflowTraceURLTemplate,
				TraceBackendUrl:          conn.Spec.TraceBackendURL,
				TraceBackend:             traceBackend(conn.Spec.TraceBackend),
				TraceBackendDatasource:   conn.Spec.TraceBackendDatasource,
				ArgoVersion:              scan.argoVersion,
				ArgoVersionSource:        scan.versionSource,
				KubernetesVersion:        r.cluster.kubeVersion,
				DraApiVersion:            r.cluster.draVersion,
				DraApiState:              r.cluster.draState,
				Features:                 toggles,
				TracingState:             scan.tracing,
			}
			out = append(out, si)
		}
	}
	// Rebuilt each beat, so a deleted connection's scan goes with it.
	r.scans = scans
	return out, nil
}

// scanInstance reads one connection's Argo version and tracing verdict.
func (r *Runner) scanInstance(ctx, versionCtx context.Context, conn *connectorv1alpha1.ArgoConnection, namespace string, now time.Time) instanceScan {
	scan := instanceScan{uid: conn.UID, generation: conn.Generation, at: now}
	// Both version routes read pods, and that grant is the status feature's.
	if features.FromToggles(conn.Spec.Features).Enabled(features.Status) {
		scan.argoVersion, scan.versionSource = argoVersionFor(versionCtx, r.Reader, r.ScrapeClient, namespace, r.TargetNamespaces)
	}
	if r.Reader != nil {
		scan.tracing = tracingState(ctx, r.Reader, conn.Spec.Namespaces)
	}
	return scan
}

// The two trace UIs spec.traceBackend accepts, spelled as the CRD's enum spells them.
const (
	traceBackendJaeger = "jaeger"
	traceBackendTempo  = "tempo"
)

// traceBackend names the trace UI on the wire. Anything else, the empty default
// included, means no backend, and dagweave then builds no link: guessing a query
// shape for a name this build does not know would only produce dead ones.
func traceBackend(name string) connectorv1.TraceBackend {
	switch name {
	case traceBackendJaeger:
		return connectorv1.TraceBackend_TRACE_BACKEND_JAEGER
	case traceBackendTempo:
		return connectorv1.TraceBackend_TRACE_BACKEND_TEMPO
	default:
		return connectorv1.TraceBackend_TRACE_BACKEND_UNSPECIFIED
	}
}

// adoptedRunLogsFeature is not an ArgoConnection toggle; dagweave reads its absence as a chart older than 0.13.0.
const adoptedRunLogsFeature = "adoptedRunLogs"

// featureStates reports every feature the connector knows, each with an explicit
// value. Send only the enabled ones and dagweave cannot tell a feature that is off
// from a connector too old to mention it.
func featureStates(t connectorv1alpha1.FeatureToggles) []*connectorv1.FeatureState {
	set := features.FromToggles(t)
	out := make([]*connectorv1.FeatureState, 0, len(features.All))
	for _, f := range features.All {
		out = append(out, &connectorv1.FeatureState{Name: string(f), Enabled: set.Enabled(f)})
	}
	return out
}

// recordObservedArgoVersion fills in the status field the CRD has always
// declared. It patches only when the version changed, and a no-verdict scan
// never blanks a version already on record.
func (r *Runner) recordObservedArgoVersion(ctx context.Context, conn *connectorv1alpha1.ArgoConnection, version string) {
	if version == "" || conn.Status.ObservedArgoVersion == version {
		return
	}
	patch := client.MergeFrom(conn.DeepCopy())
	conn.Status.ObservedArgoVersion = version
	if err := r.Client.Status().Patch(ctx, conn, patch); err != nil {
		logf.FromContext(ctx).V(1).Info("record observed Argo version", "error", err)
	}
}

// connectionHealthy derives a heartbeat health signal from an ArgoConnection.
// It reflects the "Ready" condition when one has been reported, and otherwise
// defaults to true.
func connectionHealthy(conn *connectorv1alpha1.ArgoConnection) bool {
	if cond := meta.FindStatusCondition(conn.Status.Conditions, "Ready"); cond != nil {
		return cond.Status == metav1.ConditionTrue
	}
	return true
}

// runSession opens the ReportStatus and Commands streams and pumps until one of
// them drops or ctx is cancelled. It returns the error that ended the session
// (nil on a clean server-side close or ctx cancellation).
func (r *Runner) runSession(ctx context.Context, s *session, bo *backoff) error {
	// A session-scoped context so cancelling any one part (Commands drop,
	// heartbeat failure, ctx cancel) tears the whole session down together.
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// The status pump owns the single ReportStatus stream; the dispatch loop and
	// any async watchers only ever push onto statusCh through the sink, so Send
	// has exactly one caller and needs no locking.
	statusCh := make(chan *connectorv1.StatusUpdate, statusBufferSize)
	sink := &chanSink{ch: statusCh, done: sctx.Done()}
	// A cancelled request can never carry the ack back, so the status stream gets a context that outlives sctx.
	rctx, closeReport := context.WithCancel(ctx)
	defer closeReport()
	reportStream := r.openStatusStream(rctx, s)

	var wg sync.WaitGroup
	var sent uint32
	var keepalives atomic.Bool
	wg.Add(2)
	go func() {
		defer wg.Done()
		sent = r.pumpStatus(sctx, cancel, reportStream, statusCh, &keepalives)
	}()
	// A heartbeat dagweave answers with unknown connector ends the session, since
	// an open stream outlives the row it authenticated against.
	var beatErr error
	go func() {
		defer wg.Done()
		if beatErr = r.heartbeatLoop(sctx, s); beatErr != nil {
			cancel()
		}
	}()

	// A new session is up: hand the fresh sink to the reporter so it can refresh
	// its captured sink and re-report current workflow status, healing any
	// transition lost while the previous stream was down.
	if obs, ok := r.Reporter.(SessionObserver); ok {
		obs.OnSessionEstablished(sctx, sink)
	}

	err := r.receiveCommands(sctx, s, sink, bo, &keepalives)

	cancel()
	wg.Wait()
	// closeStatusStream logs the discrepancy itself; what ended the session is what the caller acts on.
	accepted, ackErr := r.closeStatusStream(ctx, reportStream, closeReport, sent)
	if acker, ok := r.Reporter.(SessionAcker); ok {
		acker.SessionClosed(ackErr == nil && accepted == sent)
	}
	if beatErr != nil {
		return beatErr
	}
	return err
}

// openStatusStream opens ReportStatus and pushes its headers straight away.
//
// connect-go withholds a client stream's HTTP request until the first message,
// and the auth interceptor stamps the bearer assertion when the stream is
// constructed. A session with nothing to report yet therefore carries an
// assertion minted at open on a request dagweave does not see until the first
// status update, which on an idle cluster is long past the assertion's TTL, and
// the whole stream is refused as expired. Sending nil is connect-go's own way to
// flush the headers, so the assertion reaches dagweave while it is still fresh
// and the stream stays authenticated for the rest of the session.
//
// The error is left to the pump and to closeStatusStream: nothing here can
// distinguish a dead session from a slow one, and both already report.
func (r *Runner) openStatusStream(
	ctx context.Context,
	s *session,
) *connect.ClientStreamForClient[connectorv1.StatusUpdate, connectorv1.ReportStatusAck] {
	stream := s.conn.ReportStatus(ctx)
	_ = stream.Send(nil)
	return stream
}

// closeStatusStream half-closes ReportStatus and compares dagweave's ack against what the pump sent.
func (r *Runner) closeStatusStream(
	ctx context.Context,
	stream *connect.ClientStreamForClient[connectorv1.StatusUpdate, connectorv1.ReportStatusAck],
	giveUp context.CancelFunc,
	sent uint32,
) (uint32, error) {
	log := logf.FromContext(ctx).WithName("channel")

	// A session that died mid-stream never acks, and reconnection must not sit behind it.
	t := time.AfterFunc(statusAckTimeout, giveUp)
	ack, err := stream.CloseAndReceive()
	t.Stop()
	if err != nil {
		// Ordinary on a dropped session: the accepted count is unknown, not wrong.
		log.V(1).Info("no status ack at half-close", "sent", sent, "err", err.Error())
		return 0, err
	}
	accepted := ack.Msg.GetAccepted()
	// Nothing to do but report it; ReportStatus has no replay.
	if accepted != sent {
		log.Info("dagweave did not accept every status update sent", "sent", sent, "accepted", accepted)
	}
	return accepted, nil
}

// receiveCommands opens the Commands stream and dispatches every command it
// receives, reporting each outcome through sink. It returns when the stream ends
// (clean close -> nil, drop -> error) or ctx is cancelled.
func (r *Runner) receiveCommands(ctx context.Context, s *session, sink StatusSink, bo *backoff, keepalives *atomic.Bool) error {
	log := logf.FromContext(ctx).WithName("channel")

	// Cancels the stream when dagweave goes quiet; a dispatch in progress is not quiet, so the timer only runs inside Receive.
	streamCtx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	var silent atomic.Bool
	idle := time.AfterFunc(commandsIdleTimeout, func() { silent.Store(true); stopStream() })
	defer idle.Stop()

	stream, err := s.conn.Commands(streamCtx, connect.NewRequest(&connectorv1.CommandStreamRequest{
		ConnectorId: s.connectorID,
		// Promised per stream: dagweave then holds each command until this one says it arrived.
		AcksCommands: true,
		// From the seam rather than hardcoded: a build with no reader would otherwise promise a fetch it refuses every time.
		ServesArtifactBytes: r.Fetches != nil,
		// Without bytes between commands a load balancer's idle timeout ends this stream.
		WantsKeepalive: true,
		// From the seam, for the reason ServesArtifactBytes is.
		RenewsArtifactLinks: r.Renews != nil,
		// Both commands go through the executor, which is always there.
		ControlsRuns: true,
	}))
	if err != nil {
		return fmt.Errorf("open commands stream: %w", err)
	}
	// The stream is up: a subsequent drop should reconnect quickly, not inherit
	// a backoff grown by earlier failures.
	bo.reset()

	for {
		idle.Reset(commandsIdleTimeout)
		ok := stream.Receive()
		idle.Stop()
		if !ok {
			break
		}
		r.heardAt.Store(time.Now().UnixNano())
		cmd := stream.Msg()
		// Not a command, so no receipt and no dispatch; it only proves the server knows keepalives.
		if cmd.GetKeepalive() != nil {
			log.V(1).Info("keepalive received")
			keepalives.Store(true)
			continue
		}
		// Ahead of the work and ahead of every branch below, so dagweave can retire the queued row.
		sink.Send(&connectorv1.StatusUpdate{
			CommandId:      cmd.GetCommandId(),
			CommandReceipt: &connectorv1.CommandReceipt{},
		})
		// ListResources is a read, not a mutation: it produces an immediate reply
		// with nothing to watch, so it bypasses the dispatch/report-and-watch path.
		if lr := cmd.GetListResources(); lr != nil {
			r.reportListResources(ctx, cmd, lr, sink)
			continue
		}
		// Source reads mirror ListResources: an immediate correlated reply with
		// nothing to watch, so they bypass the dispatch/report-and-watch path.
		if lsi := cmd.GetListSourceItems(); lsi != nil {
			r.reportListSourceItems(ctx, cmd, lsi, sink)
			continue
		}
		if gsi := cmd.GetGetSourceItem(); gsi != nil {
			r.reportGetSourceItem(ctx, cmd, gsi, sink)
			continue
		}
		if gpe := cmd.GetGetPodEvents(); gpe != nil {
			r.reportPodEvents(ctx, cmd, gpe, sink)
			continue
		}
		if lal := cmd.GetListArchivedWorkflows(); lal != nil {
			r.reportListArchived(ctx, cmd, lal, sink)
			continue
		}
		if gpl := cmd.GetGetPodLogs(); gpl != nil {
			r.reportPodLogs(ctx, cmd, gpl, sink)
			continue
		}
		if gcl := cmd.GetGetConnectorLogs(); gcl != nil {
			r.reportConnectorLogs(cmd, gcl, sink)
			continue
		}
		// Run identity mutates the cluster but writes no Argo object, so it answers
		// with its own correlated result rather than going through the executor's
		// manifest path. That path decodes bytes; this one never sees any.
		if eri := cmd.GetEnsureRunIdentity(); eri != nil {
			r.reportEnsureRunIdentity(ctx, cmd, eri, sink)
			continue
		}
		if rri := cmd.GetReleaseRunIdentity(); rri != nil {
			r.reportReleaseRunIdentity(ctx, cmd, rri, sink)
			continue
		}
		// Namespaces take run identity's path: a cluster mutation with no manifest.
		if en := cmd.GetEnsureNamespace(); en != nil {
			r.reportEnsureNamespace(ctx, cmd, en, sink)
			continue
		}
		if rn := cmd.GetReleaseNamespace(); rn != nil {
			r.reportReleaseNamespace(ctx, cmd, rn, sink)
			continue
		}
		// The one command that writes outside the Kubernetes API; it takes none of the executor's manifest path.
		if ua := cmd.GetUploadRunArtifact(); ua != nil {
			r.reportUploadRunArtifact(ctx, cmd, ua, sink)
			continue
		}
		// The read in the other direction, and the only command whose reply carries bulk.
		if fa := cmd.GetFetchArtifact(); fa != nil {
			r.reportFetchArtifact(ctx, cmd, fa, sink)
			continue
		}
		if ra := cmd.GetRenewArtifactLink(); ra != nil {
			r.reportRenewArtifactLink(ctx, cmd, ra, sink)
			continue
		}
		res, derr := r.Executor.DispatchCommand(ctx, cmd)
		if derr != nil {
			log.Error(derr, "dispatch failed", "commandID", cmd.GetCommandId())
		} else {
			log.V(1).Info("dispatched command",
				"commandID", cmd.GetCommandId(), "action", res.Action, "kind", res.Kind, "name", res.Name)
		}
		// The Workflow exists now, so its identity can be made a child of it and go
		// when it goes. Kubernetes collects it with no connector involvement at all,
		// which is what makes an offline connector harmless here.
		r.adoptRunIdentity(ctx, cmd, res, derr)
		// A retry or resume acts on a run that already has its status stream, so a dispatch report would only restate it.
		if !isRunControlCommand(cmd) {
			r.Reporter.ReportDispatch(ctx, cmd, res, derr, sink)
		}
		// Apply/delete commands are fire-and-forget mutations dagweave waits on an
		// ack for. Echo the outcome back correlated by
		// command_id so it can record real install status. SubmitWorkflow is
		// excluded: it starts a run whose status flows back via the normal
		// StatusUpdate path, not an apply ack.
		if isApplyOrDeleteCommand(cmd) {
			sink.Send(applyResultUpdate(cmd, res, derr))
		}
	}
	if silent.Load() {
		return fmt.Errorf("commands stream silent for %s", commandsIdleTimeout)
	}
	return stream.Err()
}

// isApplyOrDeleteCommand reports whether cmd is one of the apply/delete mutations
// dagweave expects an apply_result ack for.
func isApplyOrDeleteCommand(cmd *connectorv1.Command) bool {
	switch cmd.GetPayload().(type) {
	case *connectorv1.Command_ApplyWorkflowTemplate,
		*connectorv1.Command_ApplyCronWorkflow,
		*connectorv1.Command_DeleteResource,
		*connectorv1.Command_RetryWorkflow,
		*connectorv1.Command_ResumeWorkflow:
		return true
	default:
		return false
	}
}

// isRunControlCommand reports whether cmd is a retry or resume of an existing run.
func isRunControlCommand(cmd *connectorv1.Command) bool {
	switch cmd.GetPayload().(type) {
	case *connectorv1.Command_RetryWorkflow, *connectorv1.Command_ResumeWorkflow:
		return true
	default:
		return false
	}
}

// applyResultUpdate builds the apply/delete ack StatusUpdate correlated by
// command_id: ok with the applied/deleted object's identity on success, or
// ok=false with the dispatch error on failure. It mirrors reportListResources'
// list_result reply for the read path.
func applyResultUpdate(cmd *connectorv1.Command, res executor.Result, derr error) *connectorv1.StatusUpdate {
	ar := &connectorv1.ApplyResourceResult{
		Kind:      res.Kind,
		Name:      res.Name,
		Namespace: res.Namespace,
		Action:    string(res.Action),
	}
	if derr != nil {
		ar.Error = derr.Error()
	} else {
		ar.Ok = true
	}
	return &connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), ApplyResult: ar}
}

// reportListResources answers a ListResources command by enumerating one page of
// the target's importable definitions and sending them back on a StatusUpdate
// whose list_result is set and command_id echoes the command. A list failure is
// reported as list_result.error (not an ERROR phase): there is no workflow to
// fail. A refused cursor arrives the same way, so dagweave can restart the
// enumeration from an empty one.
func (r *Runner) reportListResources(ctx context.Context, cmd *connectorv1.Command, lr *connectorv1.ListResources, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.ListResourcesResult{}
	items, next, err := r.Executor.ListResources(ctx, lr.GetTarget(), lr.GetCursor())
	if err != nil {
		log.Error(err, "list resources failed", "commandID", cmd.GetCommandId())
		result.Error = err.Error()
	} else {
		result.NextCursor = next
		for _, it := range items {
			result.Items = append(result.Items, &connectorv1.ListResourcesResult_Item{
				Kind:         it.Kind,
				Name:         it.Name,
				Namespace:    it.Namespace,
				ManifestYaml: it.ManifestYAML,
			})
		}
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), ListResult: result})
}

// sourcesEnabled is the runtime half of the sources feature gate: the chart decides whether the secrets RBAC exists, this decides whether the connector will use it. An unreadable ConnectorConfig fails closed.
func (r *Runner) sourcesEnabled(ctx context.Context) bool {
	cfg, err := r.loadConfig(ctx)
	if err != nil {
		logf.FromContext(ctx).WithName("channel").V(1).Info("refusing source read: loading config failed", "err", err.Error())
		return false
	}
	return features.FromToggles(cfg.Spec.DefaultFeatures).Enabled(features.Sources)
}

// reportListSourceItems answers a ListSourceItems command by enumerating one
// bounded, paged set of previews from the named source and sending them back on
// a StatusUpdate whose list_source_items_result is set and command_id echoes the
// command. Like reportListResources a read failure is reported as the result's
// error string (not an ERROR phase): there is no workflow to fail. A nil Sources
// (source reads unconfigured) is reported the same way.
func (r *Runner) reportListSourceItems(ctx context.Context, cmd *connectorv1.Command, lsi *connectorv1.ListSourceItems, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.ListSourceItemsResult{}
	if r.Sources == nil || !r.sourcesEnabled(ctx) {
		result.Error = "source reads are not enabled on this connector"
	} else if items, next, err := r.Sources.ListSourceItems(ctx, lsi.GetSource(), lsi.GetCursor(), lsi.GetQuery()); err != nil {
		// Log the detailed error locally (host/table/DB error) but relay only the
		// generic, non-sensitive message to dagweave, so the source's host, table
		// and credentials never cross the perimeter.
		log.Error(err, "list source items failed", "commandID", cmd.GetCommandId())
		result.Error = source.PublicMessage(err)
	} else {
		result.NextCursor = next
		for _, it := range items {
			result.Items = append(result.Items, &connectorv1.ListSourceItemsResult_Item{
				Id:      it.ID,
				Preview: it.Preview,
			})
		}
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), ListSourceItemsResult: result})
}

// reportGetSourceItem answers a GetSourceItem command by fetching one selected
// item's full field set as JSON and sending it back on a StatusUpdate whose
// get_source_item_result is set and command_id echoes the command. A read
// failure (or unconfigured source reads) is reported as the result's error.
func (r *Runner) reportGetSourceItem(ctx context.Context, cmd *connectorv1.Command, gsi *connectorv1.GetSourceItem, sink StatusSink) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.GetSourceItemResult{}
	if r.Sources == nil || !r.sourcesEnabled(ctx) {
		result.Error = "source reads are not enabled on this connector"
	} else if itemJSON, err := r.Sources.GetSourceItem(ctx, gsi.GetSource(), gsi.GetItemId()); err != nil {
		// Log the detailed error locally but relay only the generic message to
		// dagweave. See source.PublicMessage.
		log.Error(err, "get source item failed", "commandID", cmd.GetCommandId())
		result.Error = source.PublicMessage(err)
	} else {
		result.ItemJson = itemJSON
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), GetSourceItemResult: result})
}

// reportConnectorLogs answers a GetConnectorLogs command with a tail of this
// process's own log lines, sent back on a StatusUpdate whose
// connector_logs_result is set and command_id echoes the command.
//
// The lines come from the in-process buffer, never from the Kubernetes pod log,
// so the connector needs no pods/log grant in its own namespace and starts no
// Pod informer. Two consequences worth knowing when reading the answer: only the
// elected leader runs a Runner, so this is always the replica that would have
// dispatched, and the buffer starts empty on every restart, so a crash loop
// leaves nothing to report.
//
// An unwired tail is reported as the result's error string, matching how the
// source reads report an unconfigured reader: there is no workflow to fail.
func (r *Runner) reportConnectorLogs(cmd *connectorv1.Command, gcl *connectorv1.GetConnectorLogs, sink StatusSink) {
	result := &connectorv1.GetConnectorLogsResult{PodName: r.PodName}
	if r.Logs == nil {
		result.Error = "connector log capture is not enabled on this connector"
	} else {
		n := int(gcl.GetTailLines())
		if n <= 0 {
			n = defaultLogTailLines
		}
		if n > maxLogTailLines {
			n = maxLogTailLines
		}
		result.Lines, result.Truncated = r.Logs.Tail(n)
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), ConnectorLogsResult: result})
}

// pumpStatus is the sole sender on the ReportStatus stream. It forwards every
// StatusUpdate from statusCh upstream; a send failure cancels the session so the
// reconnect loop rebuilds the streams.
//
// An idle cluster sends nothing here for as long as it stays idle, and a load
// balancer ends a request body that carries no bytes. So once keepalives says
// the server understands them, a quiet interval sends one. It is not counted in
// sent, because dagweave does not count it as accepted.
func (r *Runner) pumpStatus(
	ctx context.Context,
	cancel context.CancelFunc,
	stream *connect.ClientStreamForClient[connectorv1.StatusUpdate, connectorv1.ReportStatusAck],
	statusCh <-chan *connectorv1.StatusUpdate,
	keepalives *atomic.Bool,
) uint32 {
	log := logf.FromContext(ctx).WithName("channel")
	var sent uint32
	idle := time.NewTicker(statusKeepaliveInterval)
	defer idle.Stop()
	for {
		select {
		case <-ctx.Done():
			return sent
		case <-idle.C:
			if !keepalives.Load() {
				continue
			}
			if err := stream.Send(&connectorv1.StatusUpdate{Keepalive: &connectorv1.Keepalive{}}); err != nil {
				log.Error(err, "report status keepalive failed; dropping session")
				cancel()
				return sent
			}
		case su := <-statusCh:
			idle.Reset(statusKeepaliveInterval)
			if err := stream.Send(su); err != nil {
				log.Error(err, "report status send failed; dropping session")
				cancel()
				return sent
			}
			sent++
			if acker, ok := r.Reporter.(SessionAcker); ok {
				acker.StatusSent(su)
			}
		}
	}
}

// heartbeatLoop pings dagweave once immediately, then on the configured interval.
// The immediate first beat matters on reconnect: heartbeatLoop is re-spawned per
// session (runSession), and dagweave's online/offline view keys on heartbeat
// recency, so beating right away re-reports connector liveness as soon as the
// stream is back and keeps pace with the immediate workflow-status resync on
// session establishment.
//
// It returns only when ctx ends, or with the error of a beat dagweave refused as
// an unknown connector.
func (r *Runner) heartbeatLoop(ctx context.Context, s *session) error {
	t := time.NewTicker(r.HeartbeatInterval)
	defer t.Stop()
	if err := r.sendHeartbeat(ctx, s); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			if err := r.sendHeartbeat(ctx, s); err != nil {
				return err
			}
		}
	}
}

// sendHeartbeat pings dagweave once with the connector's version and served
// instances, and acts on any directive in the reply. Heartbeat errors are logged
// but not fatal: a truly dead connection also breaks the Commands stream, which is
// what actually drives reconnection. The one error it returns is an unknown
// connector, which no reconnect of the same identity can cure.
func (r *Runner) sendHeartbeat(ctx context.Context, s *session) error {
	log := logf.FromContext(ctx).WithName("channel")
	served, err := r.servedInstances(ctx)
	if err != nil && ctx.Err() == nil {
		log.V(1).Info("listing served instances for heartbeat failed", "err", err.Error())
	}
	callCtx, cancel := context.WithTimeout(ctx, heartbeatTimeout)
	defer cancel()
	resp, err := s.conn.Heartbeat(callCtx, connect.NewRequest(&connectorv1.HeartbeatRequest{
		ConnectorId:          s.connectorID,
		ConnectorVersion:     r.Version,
		ServedInstances:      served,
		RunIdentityTemplates: r.reportedMenu(ctx),
	}))
	if err != nil {
		if unknownConnector(err) {
			return err
		}
		if ctx.Err() == nil {
			log.V(1).Info("heartbeat failed", "err", err.Error())
		}
		return nil
	}
	r.handleDirectives(ctx, resp.Msg.GetDirectives())
	return nil
}

// handleDirectives acts on the out-of-band instructions dagweave piggybacks on a
// heartbeat reply. Today that is only a requested connector version. Self-update
// is heavily gated: it happens only when a SelfUpdater is configured (the process
// knows its own Deployment identity), only on the leader (the sole holder of a
// running Runner), and only when ConnectorConfig.spec.selfUpdate.enabled is true.
// The remaining guards (valid tag, no-op when already current, patch only the
// manager container's tag) live in the SelfUpdater.
func (r *Runner) handleDirectives(ctx context.Context, d *connectorv1.Directives) {
	log := logf.FromContext(ctx).WithName("channel")

	requested := d.GetRequestedUpdateVersion()
	if requested == "" {
		return
	}
	if r.SelfUpdater == nil {
		log.V(1).Info("ignoring update directive: self-update not configured", "requestedVersion", requested)
		return
	}

	cfg, err := r.loadConfig(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.V(1).Info("cannot evaluate update directive: loading config failed", "err", err.Error())
		}
		return
	}
	if !cfg.Spec.SelfUpdate.Enabled {
		log.V(1).Info("ignoring update directive: selfUpdate disabled in ConnectorConfig", "requestedVersion", requested)
		return
	}

	changed, err := r.SelfUpdater.ApplyVersion(ctx, requested)
	if err != nil {
		if ctx.Err() == nil {
			log.Error(err, "self-update failed", "requestedVersion", requested)
		}
		return
	}
	if changed {
		log.Info("self-update applied: patched own Deployment image tag", "requestedVersion", requested)
	} else {
		log.V(1).Info("self-update no-op: already at requested version", "requestedVersion", requested)
	}
}

// chanSink is the Runner's StatusSink: a bounded channel drained by pumpStatus.
// Send never blocks past session teardown because it also selects on done.
type chanSink struct {
	ch   chan *connectorv1.StatusUpdate
	done <-chan struct{}
}

// Send enqueues su for delivery, or drops it if the session is tearing down.
func (s *chanSink) Send(su *connectorv1.StatusUpdate) {
	select {
	case s.ch <- su:
	case <-s.done:
	}
}

// ensure the sink satisfies the seam interface.
var _ StatusSink = (*chanSink)(nil)

// ensure Runner is a manager.Runnable-shaped type (Start(ctx) error) without
// importing manager here; the manager check happens at mgr.Add in main.
var _ interface {
	Start(context.Context) error
} = (*Runner)(nil)
