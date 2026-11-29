package contract

import (
	"context"
	"crypto/ed25519"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	"github.com/go-logr/logr"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	cv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/gen/dagweave/connector/v1/connectorv1connect"
	"github.com/dagweave/connector/internal/argo"
	connauth "github.com/dagweave/connector/internal/auth"
	"github.com/dagweave/connector/internal/channel"
	"github.com/dagweave/connector/internal/ephemeralns"
	"github.com/dagweave/connector/internal/executor"
	"github.com/dagweave/connector/internal/status"
	dwstore "github.com/dagweave/dagweave/store"
)

const (
	targetNS    = "target-ns"
	systemNS    = "connector-system"
	instanceID  = "argo-a"
	clusterID   = "cluster-contract"
	ownerID     = "owner-contract"
	testVersion = "v0.0.0-contract"

	spineCmd    = "cmd-spine"
	spineWF     = "spine-wf"
	durableCmd  = "cmd-durable"
	durableWF   = "durable-wf"
	ackMismatch = "dagweave did not accept every status update sent"
	ackMissing  = "no status ack at half-close"

	// The prefix the contract's ArgoConnection authorises, and a name under it.
	nsPrefix    = "dw-contract-"
	ephemeralNS = nsPrefix + "grp1"

	// The trace backend the contract's ArgoConnection names. Tempo, because it is
	// the one that needs all three fields to produce a link.
	traceRoot       = "https://grafana.contract.example"
	traceDatasource = "tempo-contract"
)

// One enrolled connector talking to one dagweave, shared by every phase below.
type harness struct {
	ctx         context.Context
	k8s         client.Client
	store       *dwstore.Memory
	dagweave    *dagweave
	endpoint    *swappableHandler
	server      *httptest.Server
	connectorID string
	logs        *logRecorder
}

// The phases share one enrolled session because enrollment happens once per process.
func TestConnectorContract(t *testing.T) {
	h, runnerDone, cancel := start(t)

	t.Run("enroll and heartbeat", h.enrollAndHeartbeat)
	t.Run("dispatched command reaches a terminal phase", h.dispatchToTerminalPhase)
	t.Run("status ack counts what the connector sent", h.statusAckMatchesWhatWasSent)
	t.Run("an ephemeral namespace is created and deleted", h.ephemeralNamespaceRoundTrip)
	t.Run("a namespace outside the operator's prefix is refused", h.ephemeralNamespaceRefusedOutsidePrefix)
	t.Run("a listing answers a dagweave that has never heard of the cursor", h.listResourcesAnswersAnOlderDagweave)
	t.Run("the cursor fields cross the wire to a dagweave without them", h.cursorFieldsSurviveAnOlderDagweave)
	// Last, because it swaps the dagweave behind the endpoint and leaves h.dagweave's dispatcher dead.
	t.Run("undelivered command is redelivered after a restart", h.redeliverAfterRestart)
	t.Run("replayed assertion is rejected by another replica", h.replayedAssertionIsRejectedByAnotherReplica)

	cancel()
	select {
	case err := <-runnerDone:
		if err != nil {
			t.Fatalf("Runner.Start returned error: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Runner.Start did not return after ctx cancel")
	}
}

// Brings up envtest, one dagweave, and a real Runner pointed at it.
func start(t *testing.T) (*harness, <-chan error, context.CancelFunc) {
	t.Helper()
	logs := &logRecorder{}
	logf.SetLogger(logr.New(logs))

	scheme := buildScheme(t)
	cfg := startEnvtest(t, scheme)
	k8s, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("build client: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	mkNamespace(t, ctx, k8s, targetNS)
	mkNamespace(t, ctx, k8s, systemNS)

	// dagweave's store outlives the restart in the last phase; the process in front of it does not.
	st := dwstore.NewMemory()
	connectorID, enrollToken, err := st.CreateConnector(ownerID, "contract")
	if err != nil {
		t.Fatalf("CreateConnector: %v", err)
	}

	endpoint := &swappableHandler{}
	dw := newDagweave(st)
	endpoint.serve(dw.handler)
	server := httptest.NewServer(endpoint)
	t.Cleanup(server.Close)

	mkSecret(t, ctx, k8s, enrollToken)
	mkConnectorConfig(t, ctx, k8s, server.URL)
	mkArgoConnection(t, ctx, k8s)

	runner := &channel.Runner{
		Client:            k8s,
		Executor:          executor.New(k8s, executor.NewClientResolver(k8s)),
		Reporter:          startWatcher(t, ctx, cfg, scheme, k8s),
		Namespaces:        &ephemeralns.Manager{Client: k8s, Reader: k8s},
		HTTPClient:        server.Client(),
		Version:           testVersion,
		HeartbeatInterval: 200 * time.Millisecond,
		BackoffBase:       10 * time.Millisecond,
		BackoffMax:        100 * time.Millisecond,
	}
	runnerDone := make(chan error, 1)
	go func() { runnerDone <- runner.Start(ctx) }()

	return &harness{
		ctx: ctx, k8s: k8s, store: st, dagweave: dw,
		endpoint: endpoint, server: server, connectorID: connectorID, logs: logs,
	}, runnerDone, cancel
}

// Enrollment and heartbeat land in dagweave's own store, not a fake's recorder.
func (h *harness) enrollAndHeartbeat(t *testing.T) {
	waitFor(t, "connector enrolled in dagweave's store", func() bool {
		c, err := h.store.GetConnectorByID(h.connectorID)
		return err == nil && c.Enrolled && len(c.PublicKey) == ed25519.PublicKeySize
	})
	c, err := h.store.GetConnectorByID(h.connectorID)
	if err != nil {
		t.Fatalf("GetConnectorByID: %v", err)
	}
	if c.ClusterID != clusterID {
		t.Errorf("stored clusterID = %q, want %q", c.ClusterID, clusterID)
	}
	if c.ConnectorVersion != testVersion {
		t.Errorf("stored version = %q, want %q", c.ConnectorVersion, testVersion)
	}

	waitFor(t, "heartbeat marked the connector online with its served topology", func() bool {
		c, err := h.store.GetConnectorByID(h.connectorID)
		if err != nil || c.Status != dwstore.ConnectorStatusOnline {
			return false
		}
		return slices.ContainsFunc(c.ServedInstances, func(si dwstore.ServedInstance) bool {
			// The install scope decides whether dagweave will ever offer a namespace
			// per run, so it has to survive the wire as the operator declared it.
			return si.ArgoInstanceID == instanceID && si.Namespace == targetNS && si.Healthy &&
				si.ArgoInstallScope == dwstore.ArgoScopeCluster
		})
	})

	h.tracebackendSurvivesTheWire(t)
}

// The trace backend is three fields the connector fills and dagweave turns into
// a URL, so it is the one place the two copies of the proto have to agree field
// for field: swap two of them and dagweave writes a link to the wrong thing
// and does not fail. So this checks the link dagweave derived, not only the
// values it stored.
func (h *harness) tracebackendSurvivesTheWire(t *testing.T) {
	c, err := h.store.GetConnectorByID(h.connectorID)
	if err != nil {
		t.Fatalf("GetConnectorByID: %v", err)
	}
	i := slices.IndexFunc(c.ServedInstances, func(si dwstore.ServedInstance) bool {
		return si.ArgoInstanceID == instanceID
	})
	if i < 0 {
		t.Fatalf("no served instance %q in %v", instanceID, c.ServedInstances)
	}
	si := c.ServedInstances[i]
	if si.TraceBackend != dwstore.TraceBackendTempo {
		t.Errorf("stored backend = %q, want %q", si.TraceBackend, dwstore.TraceBackendTempo)
	}
	if si.TraceBackendURL != traceRoot {
		t.Errorf("stored root = %q, want %q", si.TraceBackendURL, traceRoot)
	}
	if si.TraceBackendDatasource != traceDatasource {
		t.Errorf("stored datasource = %q, want %q", si.TraceBackendDatasource, traceDatasource)
	}
	// dagweave hand-writes no template here, so anything present it derived itself.
	if !strings.Contains(si.TraceURLTemplate, traceDatasource) ||
		!strings.HasPrefix(si.TraceURLTemplate, traceRoot) {
		t.Errorf("derived node link = %q, want it built on %q and %q",
			si.TraceURLTemplate, traceRoot, traceDatasource)
	}
	if !strings.Contains(si.WorkflowTraceURLTemplate, traceDatasource) {
		t.Errorf("derived run link = %q, want it built on %q",
			si.WorkflowTraceURLTemplate, traceDatasource)
	}
}

// The spine: dispatch down Commands, apply, then status back up ReportStatus.
func (h *harness) dispatchToTerminalPhase(t *testing.T) {
	h.mkRun(t, spineCmd)
	if err := h.dagweave.dispatcher.Enqueue(h.connectorID, submitCommand(spineCmd, spineWF)); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	waitFor(t, "connector applied the workflow to the cluster", func() bool {
		return h.workflowExists(spineWF)
	})
	waitFor(t, "dagweave bound the run to the argo object the connector created", func() bool {
		r := h.getRun(t, spineCmd)
		return r.ArgoUID != "" && r.ArgoName == spineWF &&
			r.ArgoNamespace == targetNS && r.ArgoInstanceID == instanceID
	})

	setWorkflowSucceeded(t, h.ctx, h.k8s, spineWF)

	waitFor(t, "dagweave's run reached a terminal phase", func() bool {
		return h.getRun(t, spineCmd).Phase == "SUCCEEDED"
	})
	if got := h.getRun(t, spineCmd).FinishedAt; got == nil {
		t.Error("terminal run has no finishedAt")
	}
}

// Checks ReportStatusAck.accepted directly, then that the Runner's own check agrees.
func (h *harness) statusAckMatchesWhatWasSent(t *testing.T) {
	signed := h.signedClient(t)

	stream := signed.ReportStatus(h.ctx)
	const sent = 3
	for i := range sent {
		su := &cv1.StatusUpdate{
			CommandId: "ack-probe",
			Phase:     cv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING,
			Progress:  string(rune('0' + i)),
		}
		if err := stream.Send(su); err != nil {
			t.Fatalf("send update %d: %v", i, err)
		}
	}
	ack, err := stream.CloseAndReceive()
	if err != nil {
		t.Fatalf("CloseAndReceive: %v", err)
	}
	if got := ack.Msg.GetAccepted(); got != sent {
		t.Fatalf("ReportStatusAck.accepted = %d, want %d", got, sent)
	}

	// The Runner checks its ack only when a session ends cleanly, so supersede its stream.
	h.logs.reset()
	h.supersedeCommandStream(t, signed)
	for _, msg := range []string{ackMismatch, ackMissing} {
		if h.logs.saw(msg) {
			t.Errorf("Runner logged %q; its half-close did not get a matching ack", msg)
		}
	}
}

// Opening a second Commands stream ends the Runner's session; it returns once that is done.
func (h *harness) supersedeCommandStream(t *testing.T, signed connectorv1connect.ConnectorServiceClient) {
	t.Helper()
	req := connect.NewRequest(&cv1.CommandStreamRequest{ConnectorId: h.connectorID})
	stream, err := signed.Commands(h.ctx, req)
	if err != nil {
		t.Fatalf("open superseding commands stream: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		for stream.Receive() { //nolint:revive // drain until the Runner's reconnect supersedes us
		}
		done <- stream.Err()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("superseding stream ended with error: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("timed out waiting for the Runner to reconnect and supersede the test stream")
	}
}

// A command persisted while nothing could take it survives dagweave being replaced.
func (h *harness) redeliverAfterRestart(t *testing.T) {
	h.endpoint.serve(unavailableHandler)
	h.server.CloseClientConnections()
	waitFor(t, "the connector's command stream dropped", func() bool {
		return !h.dagweave.dispatcher.HasSubscriber(h.connectorID)
	})

	h.mkRun(t, durableCmd)
	if err := h.dagweave.dispatcher.Enqueue(h.connectorID, submitCommand(durableCmd, durableWF)); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if !h.pendingContains(t, durableCmd) {
		t.Fatal("command was not persisted to the durable queue before the restart")
	}

	// A brand-new dispatcher: anything it delivers came from the store, not from memory.
	restarted := newDagweave(h.store)
	if err := restarted.dispatcher.Restore(); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	h.endpoint.serve(restarted.handler)

	waitFor(t, "the restarted dagweave redelivered the command to the real connector", func() bool {
		return h.workflowExists(durableWF)
	})
	waitFor(t, "the redelivered command's run was bound and reported", func() bool {
		return h.getRun(t, durableCmd).ArgoUID != ""
	})
	waitFor(t, "delivery cleared the command from the durable queue", func() bool {
		return !h.pendingContains(t, durableCmd)
	})
}

// Built from dagweave's generated types, because the enqueue side is dagweave's code.
func submitCommand(commandID, name string) *cv1.Command {
	return &cv1.Command{
		CommandId: commandID,
		Payload: &cv1.Command_SubmitWorkflow{
			SubmitWorkflow: &cv1.SubmitWorkflow{
				Target:       &cv1.ResourceTarget{Namespace: targetNS, ArgoInstanceId: instanceID},
				ManifestYaml: workflowYAML(name),
			},
		},
	}
}

func workflowYAML(name string) []byte {
	return []byte(`apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  name: ` + name + `
spec:
  entrypoint: main
  templates:
  - name: main
    container:
      image: busybox
`)
}

// A ConnectorService client signed with the key the connector wrote to its Secret.
func (h *harness) signedClient(t *testing.T) connectorv1connect.ConnectorServiceClient {
	t.Helper()
	ts := connauth.NewTokenSource(h.connectorID, h.connectorKey(t))
	return connectorv1connect.NewConnectorServiceClient(
		h.server.Client(), h.server.URL,
		connect.WithInterceptors(connauth.NewClientInterceptor(ts)),
	)
}

// connectorKey reads the signing key the connector generated inside the cluster.
func (h *harness) connectorKey(t *testing.T) ed25519.PrivateKey {
	t.Helper()
	var sec corev1.Secret
	key := types.NamespacedName{Name: connauth.DefaultIdentitySecret, Namespace: systemNS}
	if err := h.k8s.Get(h.ctx, key, &sec); err != nil {
		t.Fatalf("get identity secret: %v", err)
	}
	priv := sec.Data[connauth.PrivateKeyKey]
	if len(priv) != ed25519.PrivateKeySize {
		t.Fatalf("identity secret private key is %d bytes, want %d", len(priv), ed25519.PrivateKeySize)
	}
	return ed25519.PrivateKey(priv)
}

// A captured assertion has to fail against a replica that never saw it, or the
// replay record is process-local and a hand-off reopens the window it closes.
func (h *harness) replayedAssertionIsRejectedByAnotherReplica(t *testing.T) {
	ts := connauth.NewTokenSource(h.connectorID, h.connectorKey(t))
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("mint assertion: %v", err)
	}

	// A second dagweave sharing only the store, so the store is the only way the jti can travel.
	other := httptest.NewServer(newDagweave(h.store).handler)
	defer other.Close()

	if err := heartbeatWith(h.ctx, h.server.Client(), h.server.URL, h.connectorID, tok); err != nil {
		t.Fatalf("first use of a fresh assertion: %v", err)
	}
	err = heartbeatWith(h.ctx, other.Client(), other.URL, h.connectorID, tok)
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("replay against the second replica: want Unauthenticated, got %v", err)
	}

	// Single use is not a lockout: the connector's next assertion carries a new jti.
	next, err := ts.Token()
	if err != nil {
		t.Fatalf("mint second assertion: %v", err)
	}
	if err := heartbeatWith(h.ctx, other.Client(), other.URL, h.connectorID, next); err != nil {
		t.Fatalf("fresh assertion against the second replica: %v", err)
	}
}

// heartbeatWith sends one Heartbeat carrying exactly the assertion given, where
// the client interceptor would have minted a new one.
func heartbeatWith(ctx context.Context, hc connect.HTTPClient, url, connectorID, token string) error {
	cc := connectorv1connect.NewConnectorServiceClient(hc, url)
	req := connect.NewRequest(&cv1.HeartbeatRequest{ConnectorId: connectorID})
	req.Header().Set("Authorization", "Bearer "+token)
	_, err := cc.Heartbeat(ctx, req)
	return err
}

func (h *harness) workflowExists(name string) bool {
	var wf wfv1.Workflow
	return h.k8s.Get(h.ctx, types.NamespacedName{Namespace: targetNS, Name: name}, &wf) == nil
}

func (h *harness) mkRun(t *testing.T, commandID string) {
	t.Helper()
	run := dwstore.Run{OwnerID: ownerID, ConnectorID: h.connectorID, CommandID: commandID}
	if _, err := h.store.CreateRun(run); err != nil {
		t.Fatalf("CreateRun %s: %v", commandID, err)
	}
}

func (h *harness) getRun(t *testing.T, commandID string) dwstore.Run {
	t.Helper()
	runs, err := h.store.ListRuns(ownerID)
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	for _, r := range runs {
		if r.CommandID == commandID {
			return r
		}
	}
	t.Fatalf("no run for command %s", commandID)
	return dwstore.Run{}
}

func (h *harness) pendingContains(t *testing.T, commandID string) bool {
	t.Helper()
	pending, err := h.store.PendingCommands()
	if err != nil {
		t.Fatalf("PendingCommands: %v", err)
	}
	return slices.ContainsFunc(pending, func(p dwstore.PendingCommand) bool { return p.CommandID == commandID })
}

func buildScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, connectorv1alpha1.AddToScheme, argo.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("build scheme: %v", err)
		}
	}
	return scheme
}

func startEnvtest(t *testing.T, scheme *runtime.Scheme) *rest.Config {
	t.Helper()
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		CRDs: []*apiextensionsv1.CustomResourceDefinition{
			argoCRD("workflows", "workflow", "Workflow"),
			argoCRD("cronworkflows", "cronworkflow", "CronWorkflow"),
			argoCRD("workflowtemplates", "workflowtemplate", "WorkflowTemplate"),
		},
		Scheme: scheme,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	return cfg
}

// The real status reporter behind a real manager, wired as cmd/main.go wires it.
func startWatcher(
	t *testing.T, ctx context.Context, cfg *rest.Config, scheme *runtime.Scheme, k8s client.Client,
) channel.StatusReporter {
	t.Helper()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	watcher := &status.Watcher{Client: k8s}
	if err := watcher.SetupWithManager(mgr); err != nil {
		t.Fatalf("setup watcher: %v", err)
	}
	go func() { _ = mgr.Start(ctx) }()
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		t.Fatal("manager cache did not sync")
	}
	return watcher
}

func mkSecret(t *testing.T, ctx context.Context, k8s client.Client, token string) {
	t.Helper()
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "enrollment", Namespace: systemNS},
		Data:       map[string][]byte{connauth.EnrollmentTokenKey: []byte(token)},
	}
	if err := k8s.Create(ctx, sec); err != nil {
		t.Fatalf("create enrollment secret: %v", err)
	}
}

func mkConnectorConfig(t *testing.T, ctx context.Context, k8s client.Client, endpoint string) {
	t.Helper()
	cfg := &connectorv1alpha1.ConnectorConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: connectorv1alpha1.ConnectorConfigSpec{
			DagweaveEndpoint:    endpoint,
			EnrollmentSecretRef: corev1.SecretReference{Name: "enrollment", Namespace: systemNS},
			ClusterID:           clusterID,
		},
	}
	if err := k8s.Create(ctx, cfg); err != nil {
		t.Fatalf("create ConnectorConfig: %v", err)
	}
}

func mkArgoConnection(t *testing.T, ctx context.Context, k8s client.Client) {
	t.Helper()
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: instanceID, Namespace: systemNS},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:           instanceID,
			Namespaces:               []string{targetNS},
			EphemeralNamespacePrefix: nsPrefix,
			ArgoInstallScope:         dwstore.ArgoScopeCluster,
			TraceBackend:             dwstore.TraceBackendTempo,
			TraceBackendURL:          traceRoot,
			TraceBackendDatasource:   traceDatasource,
			Features: connectorv1alpha1.FeatureToggles{
				Submit: true, Status: true, EphemeralNamespaces: true,
			},
		},
	}
	if err := k8s.Create(ctx, conn); err != nil {
		t.Fatalf("create ArgoConnection: %v", err)
	}
}

func mkNamespace(t *testing.T, ctx context.Context, k8s client.Client, name string) {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := k8s.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

func setWorkflowSucceeded(t *testing.T, ctx context.Context, k8s client.Client, name string) {
	t.Helper()
	var wf wfv1.Workflow
	if err := k8s.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: name}, &wf); err != nil {
		t.Fatalf("get workflow %s: %v", name, err)
	}
	now := metav1.Now()
	wf.Status.Phase = wfv1.WorkflowSucceeded
	wf.Status.StartedAt = now
	wf.Status.FinishedAt = now
	wf.Status.Progress = wfv1.Progress("1/1")
	wf.Status.Nodes = wfv1.Nodes{
		"n1": {ID: "n1", Name: name, DisplayName: name, Phase: wfv1.NodeSucceeded},
	}
	if err := k8s.Status().Update(ctx, &wf); err != nil {
		t.Fatalf("update workflow status %s: %v", name, err)
	}
}

// Preserve-unknown-fields plus a status subresource, so envtest accepts Argo objects.
func argoCRD(plural, singular, kind string) *apiextensionsv1.CustomResourceDefinition {
	preserve := true
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: plural + ".argoproj.io"},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "argoproj.io",
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   plural,
				Singular: singular,
				Kind:     kind,
				ListKind: kind + "List",
			},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:    "v1alpha1",
				Served:  true,
				Storage: true,
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type:                   "object",
						XPreserveUnknownFields: &preserve,
					},
				},
				Subresources: &apiextensionsv1.CustomResourceSubresources{
					Status: &apiextensionsv1.CustomResourceSubresourceStatus{},
				},
			}},
		},
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// The Runner's ack check reports nowhere but its log, so the test reads that.
type logRecorder struct {
	mu   sync.Mutex
	msgs []string
}

func (r *logRecorder) record(msg string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, msg)
}

func (r *logRecorder) reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = nil
}

func (r *logRecorder) saw(substr string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.ContainsFunc(r.msgs, func(m string) bool { return strings.Contains(m, substr) })
}

func (r *logRecorder) Init(logr.RuntimeInfo)               {}
func (r *logRecorder) Enabled(int) bool                    { return true }
func (r *logRecorder) Info(_ int, msg string, _ ...any)    { r.record(msg) }
func (r *logRecorder) Error(_ error, msg string, _ ...any) { r.record(msg) }
func (r *logRecorder) WithValues(_ ...any) logr.LogSink    { return r }
func (r *logRecorder) WithName(_ string) logr.LogSink      { return r }

// End to end against a real apiserver: dagweave asks for a namespace, the
// connector creates one carrying the labels an operator recovers by, and a
// delete takes it away. Neither repo's own fakes are involved.
func (h *harness) ephemeralNamespaceRoundTrip(t *testing.T) {
	ack := h.awaitNamespace(t, "ns-create", &cv1.Command{Payload: &cv1.Command_EnsureNamespace{
		EnsureNamespace: &cv1.EnsureNamespace{
			Target:     &cv1.ResourceTarget{Namespace: ephemeralNS, ArgoInstanceId: instanceID},
			GroupId:    "grp1",
			TtlSeconds: 3600,
		},
	}})
	if !ack.GetOk() {
		t.Fatalf("the connector refused to create the namespace: %s", ack.GetError())
	}

	var ns corev1.Namespace
	if err := h.k8s.Get(h.ctx, client.ObjectKey{Name: ephemeralNS}, &ns); err != nil {
		t.Fatalf("the namespace was not created: %v", err)
	}
	if ns.Labels[ephemeralns.LabelOwner] == "" || ns.Labels[ephemeralns.LabelGroupID] != "grp1" {
		t.Errorf("the labels an operator selects on are missing: %v", ns.Labels)
	}
	if ns.Annotations[ephemeralns.AnnotationExpiresAt] == "" {
		t.Error("no deadline, so an offline connector would strand this namespace")
	}

	ack = h.awaitNamespace(t, "ns-delete", &cv1.Command{Payload: &cv1.Command_ReleaseNamespace{
		ReleaseNamespace: &cv1.ReleaseNamespace{
			Target: &cv1.ResourceTarget{Namespace: ephemeralNS, ArgoInstanceId: instanceID},
		},
	}})
	if !ack.GetOk() {
		t.Fatalf("the connector refused to delete the namespace it created: %s", ack.GetError())
	}
	// envtest runs no namespace controller, so the object stays Terminating forever.
	// That is exactly the stuck case, and the ack has to report it as unfinished.
	if !ack.GetTerminating() {
		t.Error("a namespace with nothing to finish its cleanup was reported as gone")
	}
}

// The prefix is what stands in for the resourceNames that `create` cannot have.
// dagweave naming something outside it has to come back refused, over the real wire.
func (h *harness) ephemeralNamespaceRefusedOutsidePrefix(t *testing.T) {
	ack := h.awaitNamespace(t, "ns-refuse", &cv1.Command{Payload: &cv1.Command_EnsureNamespace{
		EnsureNamespace: &cv1.EnsureNamespace{
			Target: &cv1.ResourceTarget{Namespace: "kube-public", ArgoInstanceId: instanceID},
		},
	}})
	if ack.GetOk() {
		t.Fatal("the connector created a namespace outside the prefix the operator authorised")
	}
	if !strings.Contains(ack.GetError(), nsPrefix) {
		t.Errorf("the refusal does not name the prefix: %q", ack.GetError())
	}
}

// The connector now pages ListResources and stamps a cursor on the reply. The
// dagweave on the other side of this test is one that predates both fields,
// because the proto mirror is only republished after this lands. So the case
// that matters is not that paging works, it is that the older side still gets
// the answer it always got.
func (h *harness) listResourcesAnswersAnOlderDagweave(t *testing.T) {
	names := []string{"listed-a", "listed-b", "listed-c"}
	for _, name := range names {
		mkWorkflowTemplate(t, h.ctx, h.k8s, name)
	}

	ch, release := h.dagweave.dispatcher.AwaitList(h.connectorID, "cmd-list")
	defer release()
	err := h.dagweave.dispatcher.Enqueue(h.connectorID, &cv1.Command{
		CommandId: "cmd-list",
		Payload: &cv1.Command_ListResources{ListResources: &cv1.ListResources{
			Target: &cv1.ResourceTarget{Namespace: targetNS, ArgoInstanceId: instanceID},
		}},
	})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	var res *cv1.ListResourcesResult
	select {
	case res = <-ch:
	case <-time.After(30 * time.Second):
		t.Fatal("no list result came back")
	}
	if res.GetError() != "" {
		t.Fatalf("the connector refused the listing: %s", res.GetError())
	}
	got := map[string]bool{}
	for _, it := range res.GetItems() {
		got[it.GetName()] = true
		if it.GetKind() != "WorkflowTemplate" || len(it.GetManifestYaml()) == 0 {
			t.Errorf("item %q came back as kind %q with %d manifest bytes",
				it.GetName(), it.GetKind(), len(it.GetManifestYaml()))
		}
	}
	for _, name := range names {
		if !got[name] {
			t.Errorf("%q is missing from the listing dagweave read: %v", name, got)
		}
	}
}

// Two fields are the whole change, and a field one side has and the other does
// not is the only way two generated copies of one tree can disagree. So this
// puts both new fields through the two repos' own generated code and does not
// trust that proto3 does what proto3 does.
func (h *harness) cursorFieldsSurviveAnOlderDagweave(t *testing.T) {
	// Request: an older dagweave writes no cursor, which has to read as the first page.
	out, err := proto.Marshal(&cv1.ListResources{
		Target: &cv1.ResourceTarget{Namespace: targetNS, ArgoInstanceId: instanceID},
	})
	if err != nil {
		t.Fatalf("marshal dagweave's ListResources: %v", err)
	}
	var req cv1.ListResources
	if err := proto.Unmarshal(out, &req); err != nil {
		t.Fatalf("the connector could not read dagweave's ListResources: %v", err)
	}
	if req.GetCursor() != "" {
		t.Errorf("cursor = %q, want empty: an unset field has to mean the first page", req.GetCursor())
	}
	if req.GetTarget().GetNamespace() != targetNS || req.GetTarget().GetArgoInstanceId() != instanceID {
		t.Errorf("target came through as %v", req.GetTarget())
	}

	// Reply: the connector fills next_cursor, which the older dagweave has no field for.
	for _, tc := range []struct {
		name string
		res  *cv1.ListResourcesResult
	}{
		{"a page with items", &cv1.ListResourcesResult{
			Items: []*cv1.ListResourcesResult_Item{{
				Kind: "WorkflowTemplate", Name: "listed-a", Namespace: targetNS,
				ManifestYaml: []byte("kind: WorkflowTemplate\n"),
			}},
			NextCursor: "a-cursor-the-other-side-cannot-read",
		}},
		{"a refusal", &cv1.ListResourcesResult{Error: "status feature disabled"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := proto.Marshal(tc.res)
			if err != nil {
				t.Fatalf("marshal the connector's result: %v", err)
			}
			var res cv1.ListResourcesResult
			if err := proto.Unmarshal(out, &res); err != nil {
				t.Fatalf("dagweave could not read a result carrying next_cursor: %v", err)
			}
			if res.GetError() != tc.res.GetError() {
				t.Errorf("error = %q, want %q", res.GetError(), tc.res.GetError())
			}
			if len(res.GetItems()) != len(tc.res.GetItems()) {
				t.Fatalf("got %d items, want %d", len(res.GetItems()), len(tc.res.GetItems()))
			}
			for i, want := range tc.res.GetItems() {
				got := res.GetItems()[i]
				if got.GetKind() != want.GetKind() || got.GetName() != want.GetName() ||
					got.GetNamespace() != want.GetNamespace() ||
					string(got.GetManifestYaml()) != string(want.GetManifestYaml()) {
					t.Errorf("item %d came through as %v, want %v", i, got, want)
				}
			}
		})
	}
}

func mkWorkflowTemplate(t *testing.T, ctx context.Context, k8s client.Client, name string) {
	t.Helper()
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "argoproj.io/v1alpha1",
		"kind":       "WorkflowTemplate",
		"metadata":   map[string]any{"name": name, "namespace": targetNS},
		"spec": map[string]any{
			"entrypoint": "main",
			"templates": []any{map[string]any{
				"name":      "main",
				"container": map[string]any{"image": "busybox"},
			}},
		},
	}}
	if err := k8s.Create(ctx, obj); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create WorkflowTemplate %s: %v", name, err)
	}
}

// awaitNamespace enqueues one namespace command and waits for the ack dagweave
// routes back, so the reply path is the real one too.
func (h *harness) awaitNamespace(t *testing.T, commandID string, cmd *cv1.Command) *cv1.NamespaceResult {
	t.Helper()
	cmd.CommandId = commandID
	ch, release := h.dagweave.dispatcher.AwaitNamespace(h.connectorID, commandID)
	defer release()
	if err := h.dagweave.dispatcher.Enqueue(h.connectorID, cmd); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	select {
	case ack := <-ch:
		return ack
	case <-time.After(30 * time.Second):
		t.Fatalf("no namespace ack for %s", commandID)
		return nil
	}
}
