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

// Package status streams real Argo workflow status back to dagweave.
//
// It plugs into two seams:
//
//   - As the channel's StatusReporter, Watcher.ReportDispatch emits the
//     immediate ack for every dispatched command and remembers the command id so
//     later phase transitions carry it. It never watches per-command; instead it
//     captures the session's StatusSink so the watch below can push onto it.
//   - As a controller-runtime watch, Watcher reconciles Argo Workflow objects
//     across every served namespace. Each add/update maps the object's status to
//     a StatusUpdate and pushes it onto the captured sink, so
//     Pending -> Running -> Succeeded transitions stream up as they happen,
//     including runs the user submitted out-of-band, not just dispatched ones.
//
// Which namespaces are served, the Argo instance id, whether the status feature
// is on, and the offload database are all read per workflow from the
// ArgoConnection covering that workflow's namespace, so a cluster hosting several
// Argo instances reports each under its own identity.
package status

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	"github.com/argoproj/argo-workflows/v4/workflow/packer"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/artifacts"
	"github.com/dagweave/connector/internal/channel"
	"github.com/dagweave/connector/internal/executor"
	"github.com/dagweave/connector/internal/features"
)

// usageResampleInterval is how often a running workflow's pods have their
// actual usage read from metrics-server, however often it is reconciled. It
// also requeues running workflows, and stops at completion: without it the only
// reconciles for a steadily-running single-pod run are at pod-start (metrics
// not ready) and pod-completion (metrics gone).
const usageResampleInterval = 30 * time.Second

// artifactSecretTTL is how long an artifactRepoRef Secret is reused before it
// is read again. The chart grants get on that Secret by name and nothing else,
// so an informer, which needs list and watch, is not an option.
const artifactSecretTTL = 5 * time.Minute

// resyncMaxAge is how long after finishing a Workflow is still re-reported by a
// resync or by the first reconcile after a restart. `confirmed` starts empty, so
// without a cut every retained Workflow would be reported again on each start.
const resyncMaxAge = 24 * time.Hour

// SegmentSource hands back the durations measured for one Argo node id, or nil
// when none were. Implemented by the OTLP receiver's aggregator; kept as an
// interface here so the status feature does not depend on the receiver being
// compiled in, and so tests can hand over a fixed answer.
type SegmentSource interface {
	Segments(nodeID string) *connectorv1.NodeSegments
}

// Watcher is the status feature's single component: the channel's StatusReporter
// and the Argo workflow watch, sharing one captured sink. A single instance runs
// on the elected leader (its controllers are leader-election gated, matching the
// channel Runner), so there is exactly one writer to the status stream.
type Watcher struct {
	// Client reads Workflows and ArgoConnections. The manager's cached client in production, the envtest client in tests.
	Client client.Client

	// APIReader is the manager's uncached reader, for credential Secrets. A cached Get would start a cluster-wide informer for that kind, which is why the chart can grant secrets get with no list or watch. Nil in tests, which fall back to Client.
	APIReader client.Reader

	// Metrics reads live PodMetrics (metrics.k8s.io/v1beta1) for per-node actual
	// usage. Built from the manager's rest.Config in cmd/main.go.
	// When nil (e.g. tests, or metrics-server absent) usage sampling is skipped and
	// only requests/limits are reported.
	Metrics metricsclient.Interface

	// OffloadFactory builds an OffloadReader from an offload Secret's data.
	// Defaults to a live Postgres reader; tests inject a fake to avoid a real DB.
	OffloadFactory func(ctx context.Context, data map[string][]byte) (OffloadReader, error)

	// Artifacts resolves a workflow's S3 output artifacts into ArtifactRefs and
	// presigns them from the connection's artifactRepoRef Secret. When nil, no
	// artifact refs are attached to status updates (the feature is off entirely).
	Artifacts *artifacts.Resolver

	// Segments is the in-cluster OTLP receiver's per-node durations. Nil unless
	// the receiver is switched on, and nil is the normal case: nodes then carry
	// no breakdown rather than an empty one.
	Segments SegmentSource

	// now is time.Now outside tests.
	now func() time.Time

	mu           sync.Mutex
	sink         channel.StatusSink
	commandByUID map[string]string
	offloadByRef map[string]OffloadReader
	// usageByWorkflow remembers the last observed per-node usage and the peak of
	// every sample for each live Workflow (keyed by namespace/name, then node id)
	// so both survive the completion reconcile, where the pod's PodMetrics is
	// already gone, instead of being wiped by dagweave's whole-blob node
	// replacement. Pruned by forgetUsage when the Workflow object is deleted.
	usageByWorkflow map[string]map[string]*connectorv1.NodeResources
	// podsByWorkflow is the same for each node's pod timestamps. A pod that podGC
	// has deleted reports nothing, and without this the next report would wipe
	// the times an earlier one sent.
	podsByWorkflow map[string]map[string]*podTimes
	// usageSampledAt is when each running workflow last had its PodMetrics read.
	usageSampledAt map[string]time.Time
	// artifactSecrets is each artifactRepoRef Secret's data, by namespace/name.
	artifactSecrets map[string]cachedSecret

	// confirmed holds, for each finished workflow, the resourceVersion of the
	// last report dagweave acknowledged. A reconnect skips a workflow still at
	// that version, so it costs the running workflows plus whatever the last
	// session could not confirm, not the whole history.
	confirmed map[string]string
	// inFlight maps a finished workflow's report, by pointer, to the key and
	// version it was made from, until the pump says it went out.
	inFlight map[*connectorv1.StatusUpdate]sentReport
	// sessionSent is what went out on this session and waits for dagweave's ack.
	sessionSent map[string]string
}

type sentReport struct{ key, version string }

type cachedSecret struct {
	data map[string][]byte
	at   time.Time
}

// SetupWithManager registers the Workflow watch. It is an ordinary controller,
// so it runs only on the elected leader and re-lists on startup, giving
// level-triggered reporting (every current object is re-mapped).
//
// CronWorkflows are not watched. dagweave adopts every report with no command id
// as a run, so a schedule reported here would become a run that never finished,
// and a schedule its stopStrategy completed would become a failed one and send a failure
// alert. Its runs are child Workflows, which this watch already reports.
func (w *Watcher) SetupWithManager(mgr ctrl.Manager) error {
	w.init()
	return ctrl.NewControllerManagedBy(mgr).
		For(&wfv1.Workflow{}).
		Named("status-workflow").
		Complete(reconcile.Func(w.reconcileWorkflow))
}

// init makes the maps and default factory safe to use.
func (w *Watcher) init() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.commandByUID == nil {
		w.commandByUID = map[string]string{}
	}
	if w.offloadByRef == nil {
		w.offloadByRef = map[string]OffloadReader{}
	}
	if w.usageByWorkflow == nil {
		w.usageByWorkflow = map[string]map[string]*connectorv1.NodeResources{}
	}
	if w.podsByWorkflow == nil {
		w.podsByWorkflow = map[string]map[string]*podTimes{}
	}
	if w.confirmed == nil {
		w.confirmed = map[string]string{}
		w.inFlight = map[*connectorv1.StatusUpdate]sentReport{}
		w.sessionSent = map[string]string{}
	}
	if w.OffloadFactory == nil {
		w.OffloadFactory = newPostgresOffloadReaderFromSecret
	}
	if w.now == nil {
		w.now = time.Now
	}
	if w.usageSampledAt == nil {
		w.usageSampledAt = map[string]time.Time{}
		w.artifactSecrets = map[string]cachedSecret{}
	}
}

// ReportDispatch is the channel.StatusReporter seam: called once per dispatched
// command. It captures the session sink for the watch, emits the immediate ack
// (ERROR on dispatch failure, else PENDING), and remembers the command id keyed
// by the created workflow's uid so later phase transitions carry the correlation.
func (w *Watcher) ReportDispatch(
	_ context.Context,
	cmd *connectorv1.Command,
	res executor.Result,
	dispatchErr error,
	sink channel.StatusSink,
) {
	w.setSink(sink)

	su := &connectorv1.StatusUpdate{CommandId: cmd.GetCommandId()}
	if dispatchErr != nil {
		su.Phase = connectorv1.WorkflowPhase_WORKFLOW_PHASE_ERROR
		su.Message = dispatchErr.Error()
		sink.Send(su)
		return
	}

	su.Phase = connectorv1.WorkflowPhase_WORKFLOW_PHASE_PENDING
	su.WorkflowRef = &connectorv1.WorkflowRef{
		Namespace:      res.Namespace,
		Name:           res.Name,
		Uid:            res.UID,
		ArgoInstanceId: commandArgoInstanceID(cmd),
	}
	su.Message = string(res.Action)
	// Only a submit creates the run. A stop is an apply and gets the same UID back.
	if res.UID != "" && cmd.GetSubmitWorkflow() != nil {
		w.rememberCommand(res.UID, cmd.GetCommandId())
	}
	sink.Send(su)
}

// reconcileWorkflow maps one Workflow's current status onto a StatusUpdate and
// pushes it to the captured sink, skipping objects whose namespace no served
// ArgoConnection covers, whose connection has the status feature off, or that
// arrive before any channel session has captured a sink.
func (w *Watcher) reconcileWorkflow(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	log := logf.FromContext(ctx).WithName("status")

	// A finished Workflow is cached slim (SlimWorkflow): enough to find out
	// whether this one needs reporting at all.
	var cached wfv1.Workflow
	if err := w.Client.Get(ctx, req.NamespacedName, &cached); err != nil {
		if apierrors.IsNotFound(err) {
			w.forgetUsage(req.String())
			return reconcile.Result{}, nil
		}
		return reconcile.Result{}, err
	}

	conn, ok, err := w.connectionFor(ctx, cached.Namespace)
	if err != nil {
		return reconcile.Result{}, err
	}
	if !ok || !statusEnabled(conn) {
		return reconcile.Result{}, nil
	}
	sink := w.currentSink()
	if sink == nil {
		return reconcile.Result{}, nil
	}
	if cached.Status.Phase.Completed() && (w.isConfirmed(req.String(), cached.ResourceVersion) || w.pastResyncAge(&cached)) {
		return reconcile.Result{}, nil
	}

	// A finished Workflow is cached slim, so the one being reported is read whole, past the cache. A running one is cached whole.
	wf := cached
	if cached.Status.Phase.Completed() {
		wf = wfv1.Workflow{}
		if err := w.uncachedReader().Get(ctx, req.NamespacedName, &wf); err != nil {
			if apierrors.IsNotFound(err) {
				w.forgetUsage(req.String())
				return reconcile.Result{}, nil
			}
			return reconcile.Result{}, err
		}
		if wf.Status.Phase.Completed() && w.isConfirmed(req.String(), wf.ResourceVersion) {
			return reconcile.Result{}, nil
		}
	}
	finished := wf.Status.Phase.Completed()

	// Pod-spec requests/limits per node id, joined from the workflow's pods. Keyed
	// by node id so the same map applies whether nodes are inline or offloaded.
	// Client is the cached one: the pod informer in cmd/main.go.
	nodeResources, podNodeIDs, pods := podResourcesForWorkflow(ctx, w.Client, wf.Namespace, wf.Name)
	running := mapPhase(string(wf.Status.Phase)) == connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING
	// Overlay actual usage from metrics-server for pods still alive + sampled.
	// Best-effort, last-write-wins to completion: a Get miss (pod gone / not yet
	// sampled) leaves usage unset for that node and never errors the reconcile.
	// Only a running workflow has a pod metrics-server still samples, so a
	// finished one costs no Get; carryUsage below still restores what was seen.
	// Rationed per workflow, since a busy run is reconciled on every node change.
	if running && w.usageDue(req.String()) {
		nodeResources = applyPodUsage(ctx, w.Metrics, wf.Namespace, nodeResources, podNodeIDs)
	}
	// Carry the last observed usage forward so it survives to completion: the
	// reconcile fired when a pod finishes sees no live PodMetrics, and dagweave
	// replaces the whole node blob per update, so without this a completed run
	// would report no usage at all.
	nodeResources = w.carryUsage(req.String(), nodeResources)
	pods = w.carryPodTimes(req.String(), pods)

	// Argo compresses nodes on big runs, so unpack before anything maps them.
	if len(wf.Status.Nodes) == 0 && wf.Status.CompressedNodes != "" {
		encoded := len(wf.Status.CompressedNodes)
		if err := packer.DecompressWorkflow(ctx, &wf); err != nil {
			log.Error(err, "decompress node status", "workflow", req.String(), "encodedBytes", encoded)
		} else {
			log.Info("decompressed node status", "workflow", req.String(), "encodedBytes", encoded, "nodes", len(wf.Status.Nodes))
		}
	}

	su := workflowToStatusUpdate(&wf, conn.Spec.ArgoInstanceID, nodeResources, pods, w.Segments)
	su.CommandId = w.commandFor(string(wf.UID))

	// nodes is the node set artifacts are read from: whatever is inline unless the
	// status was offloaded to the DB, in which case the read-back set replaces it.
	nodes := wf.Status.Nodes
	if isOffloaded(&wf) {
		reason := offloadNotConfigured
		if conn.Spec.DatabaseOffloadRef != nil {
			off, err := w.readOffload(ctx, conn.Spec.DatabaseOffloadRef, string(wf.UID), wf.Status.OffloadNodeStatusVersion)
			switch {
			case err != nil:
				// A failed offload read must not stall reporting: send what we have
				// (phase, message, timings) and let the next reconcile try again.
				log.Error(err, "read offloaded node status", "workflow", req.String())
				reason = offloadUnreadable
				// A credential the connector cannot hold is worth its own wording: retrying will never fix it.
				if errors.Is(err, errOffloadNoPassword) {
					reason = offloadNoCredential
				}
			case len(off) == 0:
				log.Info("no offloaded node status row", "workflow", req.String(), "version", wf.Status.OffloadNodeStatusVersion)
				reason = offloadUnreadable
			default:
				nodes = off
				su.Nodes = mapNodes(off, nodeResources, wf.Status.Synchronization, wf.Namespace, pods, w.Segments)
				reason = ""
			}
		}
		// Say so when the nodes could not be read, or the run arrives with a phase, no steps and nothing explaining why.
		if reason != "" {
			// Appended, not assigned: Argo's own message carries the failure reason when there is one.
			su.Message = strings.TrimSpace(su.Message + " " + reason)
		}
	}

	su.Artifacts = w.workflowArtifacts(ctx, conn, nodes)
	su.Logs = workflowLogs(conn, &wf, nodes)
	su.OutputParameters, su.NodeOutputs = workflowOutputs(&wf, nodes)

	if finished {
		w.trackSend(su, req.String(), wf.ResourceVersion)
	}
	sink.Send(su)

	// Re-queue running workflows so ACTUAL usage is re-sampled from metrics-server
	// even when the Workflow object is not changing mid-run: a steadily-running
	// pod emits no update events, yet its PodMetrics only appears ~15s after start
	// and vanishes at completion. Without a periodic requeue the only reconciles
	// are at pod-start (metrics not ready) and pod-completion (metrics gone), so
	// usage would never be captured. Completed workflows fall through unqueued.
	if w.Metrics != nil && running {
		return reconcile.Result{RequeueAfter: usageResampleInterval}, nil
	}
	return reconcile.Result{}, nil
}

// OnSessionEstablished is the channel.SessionObserver seam. The Runner calls it
// with the fresh sink on the initial connect and every reconnect. It swaps in the
// new sink so subsequent reconciles report through the live stream, then re-reports
// the current status of every served Workflow so any transition lost while the
// previous stream was down self-heals. The re-report runs in its own
// goroutine bounded by ctx so it never blocks session setup.
func (w *Watcher) OnSessionEstablished(ctx context.Context, sink channel.StatusSink) {
	w.setSink(sink)
	go w.resync(ctx)
}

// resync re-reports the current status of every Workflow in a served namespace by
// re-running reconcileWorkflow for each. Reusing the reconcile path means the same
// gating, offload read, artifact/log resolution and command-id correlation apply,
// and re-reporting is idempotent. The captured sink must already be the new
// session's (set by OnSessionEstablished before this runs).
func (w *Watcher) resync(ctx context.Context) {
	log := logf.FromContext(ctx).WithName("status")
	var wfs wfv1.WorkflowList
	// Only names are read here, since a deep copy of every cached Workflow spikes memory on each reconnect.
	if err := w.Client.List(ctx, &wfs, client.UnsafeDisableDeepCopy); err != nil {
		if ctx.Err() == nil {
			log.Error(err, "resync: list workflows failed")
		}
		return
	}
	for i := range wfs.Items {
		if ctx.Err() != nil {
			return
		}
		wf := &wfs.Items[i]
		// Already acknowledged at this version, so a reconnect has nothing to add.
		if wf.Status.Phase.Completed() && (w.isConfirmed(wf.Namespace+"/"+wf.Name, wf.ResourceVersion) || w.pastResyncAge(wf)) {
			continue
		}
		if _, err := w.reconcileWorkflow(ctx, reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: wf.Namespace, Name: wf.Name},
		}); err != nil && ctx.Err() == nil {
			log.Error(err, "resync: re-report failed", "workflow", wf.Namespace+"/"+wf.Name)
		}
	}
	log.V(1).Info("resync complete", "workflows", len(wfs.Items))
}

// workflowArtifacts resolves the workflow's S3 output artifacts into ArtifactRefs.
//
// Refs are always emitted for declared S3 artifacts so dagweave learns they
// exist; a presigned GET URL is attached only when the artifacts feature is on
// for this connection and its artifactRepoRef Secret resolves into a client. A
// missing Secret or a build/presign failure is logged but never stalls status
// reporting, and the refs still go out with bucket/key. Returns nil when no
// Resolver is wired (the artifacts feature is disabled process-wide).
func (w *Watcher) workflowArtifacts(ctx context.Context, conn *connectorv1alpha1.ArgoConnection, nodes wfv1.Nodes) []*connectorv1.ArtifactRef {
	if w.Artifacts == nil {
		return nil
	}
	log := logf.FromContext(ctx).WithName("status")

	var cfg *artifacts.Config
	refKey := ""
	if artifactsEnabled(conn) && conn.Spec.ArtifactRepoRef != nil {
		ref := conn.Spec.ArtifactRepoRef
		if data, err := w.artifactSecret(ctx, ref); err != nil {
			log.Error(err, "read artifact repo secret", "secret", ref.Namespace+"/"+ref.Name)
		} else if c, err := artifacts.ConfigFromSecret(data); err != nil {
			log.Error(err, "parse artifact repo secret", "secret", ref.Namespace+"/"+ref.Name)
		} else {
			cfg = &c
			refKey = ref.Namespace + "/" + ref.Name
		}
	}

	refs, err := w.Artifacts.WorkflowArtifacts(ctx, refKey, cfg, nodes)
	if err != nil {
		log.Error(err, "presign workflow artifacts")
	}
	return refs
}

// artifactSecret reads an artifactRepoRef Secret, reusing the last read for
// artifactSecretTTL. A failed read is not kept, so the next reconcile retries.
func (w *Watcher) artifactSecret(ctx context.Context, ref *corev1.SecretReference) (map[string][]byte, error) {
	key := ref.Namespace + "/" + ref.Name
	w.mu.Lock()
	cached, ok := w.artifactSecrets[key]
	w.mu.Unlock()
	if ok && w.now().Sub(cached.at) < artifactSecretTTL {
		return cached.data, nil
	}
	var secret corev1.Secret
	if err := w.uncachedReader().Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &secret); err != nil {
		return nil, err
	}
	w.mu.Lock()
	w.artifactSecrets[key] = cachedSecret{data: secret.Data, at: w.now()}
	w.mu.Unlock()
	return secret.Data, nil
}

// usageDue says whether a running workflow's PodMetrics are due a read, and if
// so counts this as the read.
func (w *Watcher) usageDue(key string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := w.now()
	if last, ok := w.usageSampledAt[key]; ok && now.Sub(last) < usageResampleInterval {
		return false
	}
	w.usageSampledAt[key] = now
	return true
}

// connectionFor returns the ArgoConnection serving ns. A connection serves ns if
// its spec.namespaces lists it, or if spec.namespaces is empty (serves all). The
// first match wins; ok is false when no connection covers ns.
func (w *Watcher) connectionFor(ctx context.Context, ns string) (*connectorv1alpha1.ArgoConnection, bool, error) {
	var list connectorv1alpha1.ArgoConnectionList
	if err := w.Client.List(ctx, &list); err != nil {
		return nil, false, err
	}
	for i := range list.Items {
		conn := &list.Items[i]
		if serves(conn.Spec.Namespaces, ns) {
			return conn, true, nil
		}
	}
	return nil, false, nil
}

// readOffload resolves (and caches) an OffloadReader for ref and reads the nodes.
func (w *Watcher) readOffload(ctx context.Context, ref *corev1.SecretReference, uid, version string) (wfv1.Nodes, error) {
	reader, err := w.offloadReader(ctx, ref)
	if err != nil {
		return nil, err
	}
	return reader.ReadNodes(ctx, uid, version)
}

// offloadReader returns a cached reader for the offload Secret ref, building one
// from the Secret's data on first use. Readers are cached per ref for the process
// lifetime because each owns a database connection pool.
func (w *Watcher) offloadReader(ctx context.Context, ref *corev1.SecretReference) (OffloadReader, error) {
	key := ref.Namespace + "/" + ref.Name

	w.mu.Lock()
	if r, ok := w.offloadByRef[key]; ok {
		w.mu.Unlock()
		return r, nil
	}
	factory := w.OffloadFactory
	w.mu.Unlock()

	var secret corev1.Secret
	if err := w.uncachedReader().Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &secret); err != nil {
		return nil, err
	}
	reader, err := factory(ctx, secret.Data)
	if err != nil {
		return nil, err
	}

	w.mu.Lock()
	w.offloadByRef[key] = reader
	w.mu.Unlock()
	return reader, nil
}

// pastResyncAge says a Workflow finished too long ago to report again from a
// cold start. It is the same cut resync makes. A finish time that is missing
// counts as recent.
func (w *Watcher) pastResyncAge(wf *wfv1.Workflow) bool {
	now := time.Now
	if w.now != nil {
		now = w.now
	}
	return !wf.Status.FinishedAt.IsZero() && now().Sub(wf.Status.FinishedAt.Time) > resyncMaxAge
}

// uncachedReader is the reader for credential Secrets and for the Workflow a reconcile maps: APIReader when set, else the cached Client, which only happens in tests.
func (w *Watcher) uncachedReader() client.Reader {
	if w.APIReader != nil {
		return w.APIReader
	}
	return w.Client
}

func (w *Watcher) setSink(s channel.StatusSink) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.sink = s
}

func (w *Watcher) currentSink() channel.StatusSink {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sink
}

func (w *Watcher) rememberCommand(uid, commandID string) {
	if commandID == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.commandByUID == nil {
		w.commandByUID = map[string]string{}
	}
	w.commandByUID[uid] = commandID
}

func (w *Watcher) commandFor(uid string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.commandByUID[uid]
}

// carryUsage records this reconcile's fresh usage samples for a workflow, keeps
// the largest of each resource any sample showed as the node's peak, and
// re-applies the last remembered sample to any node whose live PodMetrics has
// since disappeared, so the last-observed usage survives to completion. It is a
// no-op when the metrics client is absent. Entries are pruned by forgetUsage
// when the Workflow object is deleted.
func (w *Watcher) carryUsage(key string, resources map[string]*connectorv1.NodeResources) map[string]*connectorv1.NodeResources {
	if w.Metrics == nil {
		return resources
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	remembered := w.usageByWorkflow[key]
	// Record this reconcile's fresh samples.
	for nodeID, nr := range resources {
		if nr.GetUsage() == nil {
			continue
		}
		if remembered == nil {
			remembered = map[string]*connectorv1.NodeResources{}
			w.usageByWorkflow[key] = remembered
		}
		remembered[nodeID] = &connectorv1.NodeResources{
			Usage:           nr.GetUsage(),
			UsageObservedAt: nr.GetUsageObservedAt(),
			Peak:            maxQuantities(remembered[nodeID].GetPeak(), nr.GetUsage()),
		}
	}
	// Carry remembered samples onto nodes lacking a live one this reconcile.
	for nodeID, last := range remembered {
		nr := resources[nodeID]
		if nr == nil {
			if resources == nil {
				resources = map[string]*connectorv1.NodeResources{}
			}
			nr = &connectorv1.NodeResources{}
			resources[nodeID] = nr
		}
		if nr.GetUsage() == nil {
			nr.Usage = last.GetUsage()
			nr.UsageObservedAt = last.GetUsageObservedAt()
		}
		nr.Peak = last.GetPeak()
	}
	return resources
}

// carryPodTimes remembers each pod's timestamps and fills them back in once the
// pod is gone. A fresh read wins field by field, because a later read can know
// more: a container start that was still waiting last time.
func (w *Watcher) carryPodTimes(key string, pods map[string]*podTimes) map[string]*podTimes {
	w.mu.Lock()
	defer w.mu.Unlock()
	remembered := w.podsByWorkflow[key]
	if remembered == nil {
		if len(pods) == 0 {
			return pods
		}
		remembered = map[string]*podTimes{}
		if w.podsByWorkflow == nil {
			w.podsByWorkflow = map[string]map[string]*podTimes{}
		}
		w.podsByWorkflow[key] = remembered
	}
	for nodeID, fresh := range pods {
		last := remembered[nodeID]
		if last == nil {
			last = &podTimes{}
			remembered[nodeID] = last
		}
		if fresh.created != nil {
			last.created = fresh.created
		}
		if fresh.scheduled != nil {
			last.scheduled = fresh.scheduled
		}
		if fresh.started != nil {
			last.started = fresh.started
		}
	}
	out := make(map[string]*podTimes, len(remembered))
	for nodeID, pt := range remembered {
		c := *pt
		out[nodeID] = &c
	}
	return out
}

func (w *Watcher) isConfirmed(key, version string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	v, ok := w.confirmed[key]
	return ok && v == version
}

func (w *Watcher) trackSend(su *connectorv1.StatusUpdate, key, version string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.inFlight == nil {
		w.inFlight = map[*connectorv1.StatusUpdate]sentReport{}
	}
	w.inFlight[su] = sentReport{key: key, version: version}
}

// StatusSent is called by the channel for every update it wrote to the stream.
func (w *Watcher) StatusSent(su *connectorv1.StatusUpdate) {
	w.mu.Lock()
	defer w.mu.Unlock()
	r, ok := w.inFlight[su]
	if !ok {
		return
	}
	delete(w.inFlight, su)
	if w.sessionSent == nil {
		w.sessionSent = map[string]string{}
	}
	w.sessionSent[r.key] = r.version
}

// SessionClosed confirms what this session sent when dagweave accepted all of
// it, and forgets it otherwise, so the next resync sends it again. The sink goes
// too, so nothing is written into a session that has ended.
func (w *Watcher) SessionClosed(acked bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if acked {
		if w.confirmed == nil {
			w.confirmed = map[string]string{}
		}
		maps.Copy(w.confirmed, w.sessionSent)
	}
	w.sessionSent = map[string]string{}
	w.inFlight = map[*connectorv1.StatusUpdate]sentReport{}
	w.sink = nil
}

// forgetUsage drops what is remembered for a deleted Workflow so the cache does
// not grow without bound.
func (w *Watcher) forgetUsage(key string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.usageByWorkflow, key)
	delete(w.podsByWorkflow, key)
	delete(w.usageSampledAt, key)
	delete(w.confirmed, key)
}

// isOffloaded reports whether the workflow's node status lives in the DB rather
// than inline. Argo clears status.nodes and sets offloadNodeStatusVersion when it
// offloads.
func isOffloaded(wf *wfv1.Workflow) bool {
	return wf.Status.OffloadNodeStatusVersion != ""
}

// What a run says for itself when its node status is in Argo's database and we
// could not get it back. Without this the run reports a phase and no steps,
// which reads as a run that had none. Both go on StatusUpdate.message, which
// dagweave stores and shows under the run.
const (
	offloadNotConfigured = "Argo offloaded this run's node status to its database, so the steps are not on the workflow. Set spec.databaseOffloadRef on the ArgoConnection so the connector can read them."
	offloadUnreadable    = "Argo offloaded this run's node status to its database and the connector could not read it back, so the steps are missing. The connector log says why."
	offloadNoCredential  = "Argo offloaded this run's node status to its database and the connector has no password for it, so the steps are missing. If Argo reaches that database on an AWS RDS IAM or Entra ID token, the connector cannot: give it a password or a full dsn in the databaseOffloadRef Secret." //nolint:gosec // G101: prose for the operator, matched only on the name
)

// statusEnabled reports whether the connection has the status feature switched on.
func statusEnabled(conn *connectorv1alpha1.ArgoConnection) bool {
	return features.FromToggles(conn.Spec.Features).Enabled(features.Status)
}

// artifactsEnabled reports whether the connection has the artifacts feature on.
func artifactsEnabled(conn *connectorv1alpha1.ArgoConnection) bool {
	return features.FromToggles(conn.Spec.Features).Enabled(features.Artifacts)
}

// serves reports whether a connection whose namespaces list is nsList serves ns.
// An empty list means the connection serves every namespace.
func serves(nsList []string, ns string) bool {
	if len(nsList) == 0 {
		return true
	}
	return slices.Contains(nsList, ns)
}

// commandArgoInstanceID pulls the target Argo instance id off whichever command
// payload carries it, so the ack names the instance dagweave aimed the work at.
// It mirrors the channel package's own helper, kept here to leave that seam
// untouched.
func commandArgoInstanceID(cmd *connectorv1.Command) string {
	switch p := cmd.GetPayload().(type) {
	case *connectorv1.Command_SubmitWorkflow:
		return p.SubmitWorkflow.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_ApplyWorkflowTemplate:
		return p.ApplyWorkflowTemplate.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_ApplyCronWorkflow:
		return p.ApplyCronWorkflow.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_DeleteResource:
		return p.DeleteResource.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_RetryWorkflow:
		return p.RetryWorkflow.GetTarget().GetArgoInstanceId()
	case *connectorv1.Command_ResumeWorkflow:
		return p.ResumeWorkflow.GetTarget().GetArgoInstanceId()
	default:
		return ""
	}
}

// Compile-time proof the Watcher satisfies the channel's reporter seam.
var _ channel.StatusReporter = (*Watcher)(nil)

// Compile-time proof the Watcher satisfies the optional session seams.
var (
	_ channel.SessionObserver = (*Watcher)(nil)
	_ channel.SessionAcker    = (*Watcher)(nil)
)
