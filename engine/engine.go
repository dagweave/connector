// Copyright 2026 dagweave. Licensed under the GNU Affero General Public License, version 3; see LICENSE.

// Package engine builds and runs the connector's controller manager. The connector
// binary calls it from main, and the dagweave server calls it to serve the cluster it
// runs on without a separate connector Deployment.
package engine

import (
	"context"
	"fmt"
	"net/http"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	wfversioned "github.com/argoproj/argo-workflows/v4/pkg/client/clientset/versioned"
	wfclient "github.com/argoproj/argo-workflows/v4/pkg/client/clientset/versioned/typed/workflow/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/archive"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/artifacts"
	"github.com/dagweave/connector/internal/channel"
	"github.com/dagweave/connector/internal/controller"
	"github.com/dagweave/connector/internal/ephemeralns"
	"github.com/dagweave/connector/internal/executor"
	"github.com/dagweave/connector/internal/logfwd"
	"github.com/dagweave/connector/internal/otlp"
	"github.com/dagweave/connector/internal/runidentity"
	"github.com/dagweave/connector/internal/selfupdate"
	"github.com/dagweave/connector/internal/source"
	"github.com/dagweave/connector/internal/status"
)

// managerContainerName is the name of the connector's own manager container, as
// set by the Helm chart. Self-update patches only this container's image tag.
const managerContainerName = "manager"

// LeaderElectionID is the Lease the elected replica holds. The server and a connector
// Deployment use the same one, so a cluster moving between them never runs two leaders.
const LeaderElectionID = "cca17a24.dagweave.com"

// Options is what the caller decides. The zero value of each field leaves that part off.
type Options struct {
	// Endpoint, when set, is the dagweave address the channel dials instead of the
	// ConnectorConfig's dagweaveEndpoint. The server sets it to its own loopback.
	Endpoint string
	// HTTPClient talks to dagweave. Nil is a plain client with no timeout.
	HTTPClient *http.Client
	// Namespace is the pod's own namespace: source Secrets and self-update live there.
	Namespace string
	// PodName labels the log tail with the pod that produced it.
	PodName string
	// TargetNamespaces is the served set. Empty watches every namespace.
	TargetNamespaces []string
	// RunIdentityNamespaces bounds the run-identity sweep. Empty leaves the identity pass off.
	RunIdentityNamespaces []string
	// OTLPAddr turns on the in-cluster trace receiver.
	OTLPAddr string
	// LogForwardAddr turns on the in-cluster log forwarder Vector pushes to.
	LogForwardAddr string
	// IdentitySecret names the Secret that keeps the keypair and enrolled id.
	IdentitySecret string
	// AdoptedRunLogs says the chart's Vector also ships runs dagweave did not start.
	AdoptedRunLogs bool
	// ArgoServerURL turns on the workflow archive, which only argo-server serves.
	ArgoServerURL string
	// ArgoServerCAFile is a PEM bundle for an argo-server with a private certificate.
	ArgoServerCAFile string
	// ArgoServerToken is the bearer token argo-server wants, when it wants one.
	ArgoServerToken string
	// Version is reported to dagweave at enrolment and on every heartbeat.
	Version string
	// DeploymentName, with Namespace, turns on self-update of that Deployment.
	DeploymentName string
	// Logs answers GetConnectorLogs. Nil leaves the tail unwired.
	Logs channel.LogTail

	LeaderElection bool
	// ProbeAddr is where healthz and readyz are served; "0" turns the endpoint off.
	ProbeAddr     string
	Metrics       metricsserver.Options
	WebhookServer webhook.Server
}

var scheme = runtime.NewScheme()

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(connectorv1alpha1.AddToScheme(scheme))
	// Argo Workflows types: the connector rides on Argo's own CRDs, applying
	// Workflow / WorkflowTemplate / CronWorkflow objects that Argo's controller
	// executes. The manager client must know these GVKs to decode and apply them.
	utilruntime.Must(argo.AddToScheme(scheme))
}

// withLeaseTimings lets a renewal wait out an apiserver that stops answering for up to 45s, where
// controller-runtime's defaults give the lease up after 10s. Keep LeaseDuration above RetryPeriod plus
// RenewDeadline, so a leader that cannot renew has exited before a standby may take the lease.
func withLeaseTimings(o ctrl.Options) ctrl.Options {
	lease, renew, retry := 60*time.Second, 45*time.Second, 5*time.Second
	o.LeaseDuration, o.RenewDeadline, o.RetryPeriod = &lease, &renew, &retry
	return o
}

// Run builds the manager and runs it until ctx ends or a part of it fails.
func Run(ctx context.Context, cfg *rest.Config, o Options) error {
	log := ctrl.Log.WithName("setup")
	cacheOptions := cache.Options{ByObject: map[client.Object]cache.ByObject{
		&corev1.Pod{}:    status.PodCache(nil),
		&wfv1.Workflow{}: status.WorkflowCache(nil),
	}}
	served := o.TargetNamespaces
	if len(served) > 0 {
		byNamespace := make(map[string]cache.Config, len(served))
		for _, ns := range served {
			byNamespace[ns] = cache.Config{}
		}
		// The Argo types and their pods: ArgoConnection and ConnectorConfig keep their
		// ClusterRole rules and so keep a cluster-wide informer.
		cacheOptions.ByObject = map[client.Object]cache.ByObject{
			&wfv1.Workflow{}:         status.WorkflowCache(byNamespace),
			&wfv1.CronWorkflow{}:     {Namespaces: byNamespace},
			&wfv1.WorkflowTemplate{}: {Namespaces: byNamespace},
			&corev1.Pod{}:            status.PodCache(byNamespace),
		}
		log.Info("serving a fixed namespace set", "namespaces", served)
	}

	mgr, err := ctrl.NewManager(cfg, withLeaseTimings(ctrl.Options{
		Scheme:                  scheme,
		Client:                  client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}},
		Cache:                   cacheOptions,
		Metrics:                 o.Metrics,
		WebhookServer:           o.WebhookServer,
		HealthProbeBindAddress:  o.ProbeAddr,
		LeaderElection:          o.LeaderElection,
		LeaderElectionID:        LeaderElectionID,
		LeaderElectionNamespace: o.Namespace,
		// Hand the Lease back on shutdown, so the next replica or the next server pod takes
		// over within a retry period, not after the 60 second lease runs out. Both binaries
		// stop the manager only on the way out, which is what makes the release safe.
		LeaderElectionReleaseOnCancel: true,
	}))
	if err != nil {
		return fmt.Errorf("start manager: %w", err)
	}

	if err := (&controller.ArgoConnectionReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("create argoconnection controller: %w", err)
	}
	if err := (&controller.ConnectorConfigReconciler{
		Client: mgr.GetClient(),
		Scheme: mgr.GetScheme(),
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("create connectorconfig controller: %w", err)
	}

	// Outbound connect channel to dagweave. It is a plain manager.Runnable, so
	// the manager runs it only on the elected leader: a single writer is required
	// because two replicas both dispatching would submit duplicate workflow runs.
	//
	// The executor gates each mutating command per ArgoConnection: it resolves
	// the command's ResourceTarget (argo instance + namespace) to the serving
	// ArgoConnection and honors that connection's own feature toggles. This is a
	// single-cluster install; dagweave runs one connector per cluster and
	// aggregates across them, so there is no cross-cluster routing here.
	argoConnResolver := executor.NewClientResolver(mgr.GetClient())
	// The ephemeral serve condition reads the namespace's own labels, uncached.
	argoConnResolver.Reader = mgr.GetAPIReader()

	// Metrics client for per-node actual usage from metrics-server
	// (metrics.k8s.io/v1beta1). PodMetrics is not in the controller-runtime
	// scheme, so it needs the typed metrics clientset instead of the manager client.
	metricsClient, err := metricsclient.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("build metrics client: %w", err)
	}

	// The status watcher is both the channel's real StatusReporter (it acks each
	// dispatch and correlates command ids) and a controller-runtime watch that
	// streams live Argo phase transitions back to dagweave. Whether status is
	// reported for a given workflow is gated per ArgoConnection by its status
	// feature toggle inside the watcher.
	statusWatcher := &status.Watcher{
		Client: mgr.GetClient(),
		// Metrics reads live PodMetrics for per-node actual usage.
		Metrics: metricsClient,
		// Uncached reader for credential Secrets, so no Secret informer caches the whole cluster.
		APIReader: mgr.GetAPIReader(),
		// Resolve and presign workflow artifacts from the user's own object
		// store; gated per ArgoConnection by its artifacts feature toggle inside
		// the watcher. Bytes are never proxied, only short-lived GET URLs.
		Artifacts: &artifacts.Resolver{},
	}
	// Off unless the caller asked for it. When it is on the connector accepts
	// Argo's spans itself, so a user with no Jaeger or Tempo still gets the
	// per-node breakdown; spans are summed and discarded, never forwarded.
	if o.OTLPAddr != "" {
		agg := otlp.NewAggregator()
		statusWatcher.Segments = agg
		if err := mgr.Add(&otlp.Receiver{Addr: o.OTLPAddr, Aggregator: agg}); err != nil {
			return fmt.Errorf("set up OTLP trace receiver: %w", err)
		}
	}
	if err := statusWatcher.SetupWithManager(mgr); err != nil {
		return fmt.Errorf("set up status watcher: %w", err)
	}
	// Self-update needs the connector's own Deployment identity. When either part
	// is unset we do not guess: the SelfUpdater is left nil and heartbeat update
	// directives are ignored. A second runtime gate
	// (ConnectorConfig.spec.selfUpdate.enabled) is enforced in the channel.
	var selfUpdater channel.SelfUpdater
	if o.DeploymentName != "" && o.Namespace != "" {
		selfUpdater = &selfupdate.Updater{
			Client:    mgr.GetClient(),
			Reader:    mgr.GetAPIReader(),
			Namespace: o.Namespace,
			Name:      o.DeploymentName,
			Container: managerContainerName,
		}
		log.Info("self-update enabled for own Deployment", "namespace", o.Namespace, "deployment", o.DeploymentName)
	} else {
		log.Info("self-update disabled: no Deployment named")
	}

	// Run identities are read through the uncached API reader for the same reason
	// Secrets are: a cached Get would start a cluster-wide informer over every
	// ServiceAccount, Role and RoleBinding, whatever the RBAC says.
	identities := &runidentity.Manager{Client: mgr.GetClient(), Reader: mgr.GetAPIReader()}
	// Uncached again: a namespace informer is the broadest cluster-wide read of the lot.
	namespaces := &ephemeralns.Manager{Client: mgr.GetClient(), Reader: mgr.GetAPIReader()}
	// One sweep, two passes: an ownerReference cannot parent a namespace, so this is all there is.
	if err := mgr.Add(&runidentity.Sweep{
		Manager: identities,
		// Bounded to where the chart bound the Role; unbounded, every pass is Forbidden.
		IdentityNamespaces: o.RunIdentityNamespaces,
		Namespaces:         &ephemeralns.Reaper{Manager: namespaces, Connections: mgr.GetClient()},
	}); err != nil {
		return fmt.Errorf("add run identity sweep: %w", err)
	}

	// /version and /apis are both in system:discovery, which every authenticated client already holds.
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("build discovery client: %w", err)
	}

	// Argo's own ResumeWorkflow takes its typed clientset rather than a controller-runtime client.
	argoClientset, err := wfversioned.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("build Argo client: %w", err)
	}
	argoWorkflows := func(ns string) wfclient.WorkflowInterface { return argoClientset.ArgoprojV1alpha1().Workflows(ns) }

	var archiveReader channel.ArchiveReader
	if o.ArgoServerURL != "" {
		archiveClient, err := archive.New(o.ArgoServerURL, o.ArgoServerCAFile, o.ArgoServerToken)
		if err != nil {
			return err
		}
		archiveReader = archive.Reader{Client: archiveClient}
	}

	kubeClient, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return fmt.Errorf("build Kubernetes client: %w", err)
	}

	channelRunner := &channel.Runner{
		Archive: archiveReader,
		// Reads pod logs through the API, so the logs feature works with no Vector and no Loki.
		PodLogs: channel.ClientsetPodLogs{Clientset: kubeClient},
		Client:  mgr.GetClient(),
		// Uncached, or the version and tracing scans would watch every pod and
		// every workflow in the cluster.
		Reader: mgr.GetAPIReader(),
		// The version scan reads this to know which pod lists the install granted.
		TargetNamespaces: served,
		Discovery:        discoveryClient,
		Executor: executor.New(mgr.GetClient(), argoConnResolver,
			executor.WithWorkflows(argoWorkflows), executor.WithReader(mgr.GetAPIReader())),
		// Source Secrets live in the connector's own namespace; uncached, so no cluster-wide Secret informer starts.
		Sources: source.NewReader(mgr.GetAPIReader(), o.Namespace),
		// The write direction, gated per ArgoConnection by its artifactUploads toggle inside the handler.
		Uploads: &artifacts.Uploader{},
		// The read direction, gated by the artifacts toggle the presign path already answers to.
		Fetches: &artifacts.Fetcher{},
		// Signing is local, so it asks only for the same artifacts toggle and Secret.
		Renews: &artifacts.Resolver{},
		// Only the leader runs this, so the tail always describes the replica that dispatches.
		Logs:           o.Logs,
		PodName:        o.PodName,
		AdoptedRunLogs: o.AdoptedRunLogs,
		Reporter:       statusWatcher,
		Version:        o.Version,
		SelfUpdater:    selfUpdater,
		Identities:     identities,
		Namespaces:     namespaces,
		IdentitySecret: o.IdentitySecret,
		Endpoint:       o.Endpoint,
	}
	if o.HTTPClient != nil {
		channelRunner.HTTPClient = o.HTTPClient
	}
	if err := mgr.Add(channelRunner); err != nil {
		return fmt.Errorf("add outbound channel runner: %w", err)
	}

	// Off unless the caller asked for it, and on every replica when it is on.
	if o.LogForwardAddr != "" {
		fwd := &logfwd.Forwarder{Addr: o.LogForwardAddr, Client: mgr.GetClient(), IdentitySecret: o.IdentitySecret,
			Endpoint: o.Endpoint}
		if err := mgr.Add(fwd); err != nil {
			return fmt.Errorf("set up log forwarder: %w", err)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("set up health check: %w", err)
	}
	if err := mgr.AddHealthzCheck("command-stream", channelRunner.HealthCheck); err != nil {
		return fmt.Errorf("set up command stream health check: %w", err)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		return fmt.Errorf("set up ready check: %w", err)
	}

	log.Info("Starting manager")
	return mgr.Start(ctx)
}
