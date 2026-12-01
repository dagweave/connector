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
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/channel"
	"github.com/dagweave/connector/internal/executor"
	"github.com/dagweave/connector/internal/mockdagweave"
)

const (
	targetNS    = "target-ns"
	targetNSB   = "target-ns-b"
	systemNS    = "connector-system"
	workflowNm  = "spine-wf"
	instanceID  = "argo-a"
	instanceIDB = "argo-b"
	clusterID   = "cluster-xyz"
	testVersion = "v9.9.9-test"
)

const spineWorkflowYAML = `apiVersion: argoproj.io/v1alpha1
kind: Workflow
metadata:
  name: spine-wf
spec:
  entrypoint: main
  templates:
  - name: main
    container:
      image: busybox
`

// TestChannelSpine is the end-to-end spine test: dagweave streams a
// SubmitWorkflow command down, the connector dispatches it against a real
// (envtest) apiserver, and reports status back. It proves
// author -> apply -> submit -> status-report over the outbound channel.
func TestChannelSpine(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	if err := argo.AddToScheme(scheme); err != nil {
		t.Fatalf("argo scheme: %v", err)
	}

	env := &envtest.Environment{
		// The connector's own CRDs (ConnectorConfig, ArgoConnection).
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		// The Argo Workflow CRD is added programmatically: the connector only
		// stores Workflow objects, so a preserve-unknown-fields CRD is enough for
		// the apiserver to accept the manifest the executor submits.
		CRDs:   []*apiextensionsv1.CustomResourceDefinition{argoWorkflowCRD()},
		Scheme: scheme,
	}

	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	k8s, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("build client: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// Namespaces the workflow and the enrollment secret live in.
	mkNamespace(t, ctx, k8s, targetNS)
	mkNamespace(t, ctx, k8s, targetNSB)
	mkNamespace(t, ctx, k8s, systemNS)

	// The enrollment Secret: the operator provisions the token and the connector
	// only reads it. Its keypair goes into an identity Secret of its own.
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "enrollment", Namespace: systemNS},
		Data:       map[string][]byte{"enrollment-token": []byte("one-time-token")},
	}
	if err := k8s.Create(ctx, secret); err != nil {
		t.Fatalf("create secret: %v", err)
	}

	// The mock dagweave backend, with one SubmitWorkflow command queued to stream
	// down as soon as the connector opens the Commands stream.
	svc := mockdagweave.NewService()
	server := httptest.NewServer(svc.Handler())
	t.Cleanup(server.Close)

	svc.EnqueueCommand(&connectorv1.Command{
		CommandId: "cmd-1",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: targetNS, ArgoInstanceId: instanceID},
				ManifestYaml: []byte(spineWorkflowYAML),
			},
		},
	})

	// The singleton ConnectorConfig points the connector at the mock.
	connectorCfg := &connectorv1alpha1.ConnectorConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: connectorv1alpha1.ConnectorConfigSpec{
			DagweaveEndpoint:    server.URL,
			EnrollmentSecretRef: corev1.SecretReference{Name: "enrollment", Namespace: systemNS},
			ClusterID:           clusterID,
		},
	}
	if err := k8s.Create(ctx, connectorCfg); err != nil {
		t.Fatalf("create ConnectorConfig: %v", err)
	}

	// The ArgoConnection the executor resolves the command's target to. It serves
	// the target namespace on the target instance with submit enabled, so the
	// dispatched SubmitWorkflow is allowed to mutate the cluster.
	argoConn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo-a", Namespace: systemNS},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: instanceID,
			Namespaces:     []string{targetNS},
			Features:       connectorv1alpha1.FeatureToggles{Submit: true, Status: true},
		},
	}
	if err := k8s.Create(ctx, argoConn); err != nil {
		t.Fatalf("create ArgoConnection: %v", err)
	}

	// A second ArgoConnection so the heartbeat's served_instances reports more
	// than one serving instance. It needs no queued command; it only exercises
	// the topology mapping.
	argoConnB := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo-b", Namespace: systemNS},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: instanceIDB,
			Namespaces:     []string{targetNSB},
			Features:       connectorv1alpha1.FeatureToggles{Submit: true},
		},
	}
	if err := k8s.Create(ctx, argoConnB); err != nil {
		t.Fatalf("create ArgoConnection B: %v", err)
	}

	// Run the Runner directly against the envtest client and the mock, using the
	// mock server's HTTP client so the connector reaches the httptest listener.
	runner := &channel.Runner{
		Client:            k8s,
		Executor:          executor.New(k8s, executor.NewClientResolver(k8s)),
		HTTPClient:        server.Client(),
		Version:           testVersion,
		HeartbeatInterval: 100 * time.Millisecond,
		BackoffBase:       10 * time.Millisecond,
		BackoffMax:        100 * time.Millisecond,
	}
	runDone := make(chan error, 1)
	go func() { runDone <- runner.Start(ctx) }()
	// A cleanup rather than a tail block, so a failed assertion still gets here: server.Close runs before the ctx cleanup and blocks on the streams the Runner still holds open.
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-runDone:
			if err != nil {
				t.Errorf("Runner.Start returned error: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("Runner.Start did not return after ctx cancel")
		}
	})

	// (a) enrollment succeeded and carried the configured cluster id and a
	// non-empty connector version.
	waitFor(t, "enrollment recorded", func() bool { return len(svc.Enrollments()) >= 1 })
	enrollReq := svc.Enrollments()[0]
	if got := enrollReq.GetEnrollmentToken(); got != "one-time-token" {
		t.Fatalf("enrollment carried token %q, want one-time-token", got)
	}
	if got := enrollReq.GetClusterId(); got != clusterID {
		t.Fatalf("enrollment carried clusterID %q, want %q", got, clusterID)
	}
	if got := enrollReq.GetConnectorVersion(); got == "" {
		t.Fatal("enrollment carried empty connector version, want non-empty")
	} else if got != testVersion {
		t.Fatalf("enrollment carried version %q, want %q", got, testVersion)
	}

	// (a2) the Runner wrote the enrolled identity back to the ConnectorConfig
	// status.
	waitFor(t, "enrollment status written back", func() bool {
		var got connectorv1alpha1.ConnectorConfig
		if err := k8s.Get(ctx, types.NamespacedName{Name: "cluster"}, &got); err != nil {
			return false
		}
		return got.Status.Enrolled && got.Status.ConnectorID != "" && got.Status.ConnectorVersion == testVersion
	})

	// (b)+(c) the command was received, dispatched, and the Workflow CR now
	// exists in the target namespace.
	waitFor(t, "workflow created in target namespace", func() bool {
		wf := &unstructured.Unstructured{}
		wf.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "Workflow"})
		err := k8s.Get(ctx, types.NamespacedName{Namespace: targetNS, Name: workflowNm}, wf)
		return err == nil
	})

	// (d) a StatusUpdate was reported back and recorded by the mock, correlated
	// to the command that produced it.
	waitFor(t, "status update reported", func() bool {
		return len(updatesFor(svc, "cmd-1")) >= 1
	})
	// (d2) and the command was receipted, which is what keeps it on dagweave's queue until it lands.
	if !receipted(svc, "cmd-1") {
		t.Fatal("no command receipt for cmd-1, so dagweave has only its own Send to go on")
	}
	reported := updatesFor(svc, "cmd-1")[0]
	if reported.GetWorkflowRef().GetName() != workflowNm {
		t.Fatalf("status workflowRef name = %q, want %q", reported.GetWorkflowRef().GetName(), workflowNm)
	}
	if reported.GetWorkflowRef().GetNamespace() != targetNS {
		t.Fatalf("status workflowRef namespace = %q, want %q", reported.GetWorkflowRef().GetNamespace(), targetNS)
	}
	if reported.GetWorkflowRef().GetArgoInstanceId() != instanceID {
		t.Fatalf("status workflowRef instance = %q, want %q", reported.GetWorkflowRef().GetArgoInstanceId(), instanceID)
	}

	// (f) a redelivered submit starts no second run and reports no failure.
	assertRedeliveryIsHarmless(t, ctx, svc, k8s)

	// (g) the upload variant is routed by the channel and answers on its own result.
	assertUploadIsRoutedAndRefused(t, svc)

	// (h) the fetch variant is routed, and a Runner with no reader promises none.
	assertFetchIsRoutedAndRefused(t, svc)
	assertNoArtifactBytesPromised(t, svc)

	// (i) the renew variant is routed, and a Runner with no signer promises none.
	assertRenewIsRoutedAndRefused(t, svc)

	// (e) a Heartbeat reported served_instances reflecting both ArgoConnections:
	// one entry per connection carrying its argo instance id, target
	// namespace, and derived health.
	want := map[string]*connectorv1.ServedInstance{
		instanceID:  {ArgoInstanceId: instanceID, Namespace: targetNS, Healthy: true},
		instanceIDB: {ArgoInstanceId: instanceIDB, Namespace: targetNSB, Healthy: true},
	}
	waitFor(t, "heartbeat reports both served instances", func() bool {
		for _, hb := range svc.Heartbeats() {
			if servedMatches(hb.GetServedInstances(), want) {
				return true
			}
		}
		return false
	})
}

// assertRedeliveryIsHarmless sends cmd-1 down the live stream a second time and
// holds both halves of what that has to cost. dagweave's queue is at-least-once
// and its Delivered is best-effort, so a replica that dies between the send and
// the delete leaves the command to come round again. Naming the Workflow after
// the run stops the second run; it does not stop the
// second report, and the report is the harmful half. A dispatch error here comes
// back as Phase=ERROR keyed by command_id, which dagweave patches onto the run the
// first delivery already bound. ERROR is terminal there: it emails the user
// about a run that is fine and releases the namespace under a live Workflow.
// So the redelivery has to answer with the same workflow_ref and phase the first
// delivery answered with, and there has to be exactly one Workflow at the end.
func assertRedeliveryIsHarmless(t *testing.T, ctx context.Context, svc *mockdagweave.Service, k8s client.Client) {
	t.Helper()

	svc.EnqueueCommand(&connectorv1.Command{
		CommandId: "cmd-1",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: targetNS, ArgoInstanceId: instanceID},
				ManifestYaml: []byte(spineWorkflowYAML),
			},
		},
	})
	waitFor(t, "the redelivered submit reported back", func() bool {
		return len(updatesFor(svc, "cmd-1")) >= 2
	})

	got := updatesFor(svc, "cmd-1")
	for i, su := range got {
		if su.GetPhase() == connectorv1.WorkflowPhase_WORKFLOW_PHASE_ERROR {
			t.Fatalf("delivery %d of cmd-1 reported ERROR %q, which dagweave records as a terminal failure of a healthy run",
				i+1, su.GetMessage())
		}
		if su.GetPhase() != connectorv1.WorkflowPhase_WORKFLOW_PHASE_PENDING {
			t.Fatalf("delivery %d of cmd-1 reported phase %v, want PENDING", i+1, su.GetPhase())
		}
	}

	first, second := got[0].GetWorkflowRef(), got[1].GetWorkflowRef()
	if first.GetUid() == "" {
		t.Fatal("the first delivery reported an empty uid, so the comparison below would hold for the wrong reason")
	}
	if second.GetUid() != first.GetUid() {
		t.Fatalf("the redelivery reported uid %q, want the started Workflow's %q", second.GetUid(), first.GetUid())
	}
	if second.GetName() != first.GetName() || second.GetNamespace() != first.GetNamespace() {
		t.Fatalf("the redelivery reported %s/%s, want %s/%s",
			second.GetNamespace(), second.GetName(), first.GetNamespace(), first.GetName())
	}

	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{Group: "argoproj.io", Version: "v1alpha1", Kind: "WorkflowList"})
	if err := k8s.List(ctx, list, client.InNamespace(targetNS)); err != nil {
		t.Fatalf("list workflows: %v", err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("the redelivered submit left %d Workflows in %s, want 1", len(list.Items), targetNS)
	}
}

// assertUploadIsRoutedAndRefused sends an UploadRunArtifact down the live stream
// and holds two things at once. The channel has to route the variant itself: fall
// through to the executor instead and the command lands on a path that decodes
// manifests, which this one carries none of, and dagweave gets an ERROR phase
// against a workflow that does not exist rather than an answer it can read. And
// this Runner has no uploader wired, which is what a stock install is, so the
// answer has to be a refusal naming the feature rather than anything reaching an
// object store.
func assertUploadIsRoutedAndRefused(t *testing.T, svc *mockdagweave.Service) {
	t.Helper()

	svc.EnqueueCommand(&connectorv1.Command{
		CommandId: "cmd-upload",
		Payload: &connectorv1.Command_UploadRunArtifact{
			UploadRunArtifact: &connectorv1.UploadRunArtifact{
				Target:   &connectorv1.ResourceTarget{Namespace: targetNS, ArgoInstanceId: instanceID},
				Filename: "seed.csv",
				Content:  []byte("id\n1\n"),
			},
		},
	})
	waitFor(t, "the upload command was answered", func() bool {
		return len(updatesFor(svc, "cmd-upload")) >= 1
	})

	got := updatesFor(svc, "cmd-upload")[0]
	res := got.GetUploadRunArtifactResult()
	if res == nil {
		t.Fatalf("cmd-upload was answered with %+v, which carries no upload_run_artifact_result; "+
			"the channel did not route the variant and it fell through to the executor", got)
	}
	if res.GetOk() {
		t.Fatal("a connector with no uploader wired reported a successful upload")
	}
	if !strings.Contains(res.GetError(), "not enabled") {
		t.Errorf("the refusal was %q; it has to say the feature is not enabled", res.GetError())
	}
}

// assertFetchIsRoutedAndRefused sends a FetchArtifact down the live stream. What
// is being proved is the routing: an unrouted variant does not sit there, it
// falls through to the executor and comes back as a phase error on a status
// update, which is a run failure appearing out of a read nobody ran a run for.
// This Runner wires no reader, so the answer has to be a refusal on the fetch's
// own result field.
func assertFetchIsRoutedAndRefused(t *testing.T, svc *mockdagweave.Service) {
	t.Helper()

	svc.EnqueueCommand(&connectorv1.Command{
		CommandId: "cmd-fetch",
		Payload: &connectorv1.Command_FetchArtifact{
			FetchArtifact: &connectorv1.FetchArtifact{
				Target:   &connectorv1.ResourceTarget{Namespace: targetNS, ArgoInstanceId: instanceID},
				S3Bucket: "reports",
				S3Key:    "runs/1/report.html",
				MaxBytes: 20 << 20,
			},
		},
	})
	waitFor(t, "the fetch command was answered", func() bool {
		return len(updatesFor(svc, "cmd-fetch")) >= 1
	})

	got := updatesFor(svc, "cmd-fetch")[0]
	res := got.GetFetchArtifactResult()
	if res == nil {
		t.Fatalf("cmd-fetch was answered with %+v, which carries no fetch_artifact_result; "+
			"the channel did not route the variant and it fell through to the executor", got)
	}
	if res.GetOk() || len(res.GetContent()) != 0 {
		t.Fatal("a connector with no reader wired handed over artifact bytes")
	}
	if !strings.Contains(res.GetError(), "not enabled") {
		t.Errorf("the refusal was %q; it has to say the feature is not enabled", res.GetError())
	}
}

// assertNoArtifactBytesPromised checks the capability flag against the same
// Runner, which has no reader. dagweave decides whether to send a fetch at all
// from this flag, so a build that would refuse every one has to say so when the
// stream opens rather than after a command and a timeout.
func assertNoArtifactBytesPromised(t *testing.T, svc *mockdagweave.Service) {
	t.Helper()

	streams := svc.CommandStreams()
	if len(streams) == 0 {
		t.Fatal("no Commands stream was opened, so nothing promised anything")
	}
	for i, s := range streams {
		if s.GetServesArtifactBytes() {
			t.Errorf("stream %d promised to serve artifact bytes with no reader wired", i)
		}
		// The receipt promise rides the same message, so a flag added beside it must not have displaced it.
		if !s.GetAcksCommands() {
			t.Errorf("stream %d stopped promising receipts", i)
		}
	}
}

// updatesFor returns the StatusUpdates the mock recorded for one command id, in
// arrival order, so a redelivery's report can be compared with the original's.
// Receipts are left out: they say the command arrived and carry none of the
// workflow fields these comparisons are about. See receipted for those.
func updatesFor(svc *mockdagweave.Service, commandID string) []*connectorv1.StatusUpdate {
	var out []*connectorv1.StatusUpdate
	for _, su := range svc.StatusUpdates() {
		if su.GetCommandId() == commandID && su.GetCommandReceipt() == nil {
			out = append(out, su)
		}
	}
	return out
}

// receipted reports whether the connector acknowledged receiving a command.
func receipted(svc *mockdagweave.Service, commandID string) bool {
	for _, su := range svc.StatusUpdates() {
		if su.GetCommandId() == commandID && su.GetCommandReceipt() != nil {
			return true
		}
	}
	return false
}

// servedMatches reports whether got contains exactly one entry per expected
// argo instance id, each with the wanted namespace and health.
func servedMatches(got []*connectorv1.ServedInstance, want map[string]*connectorv1.ServedInstance) bool {
	if len(got) != len(want) {
		return false
	}
	for _, si := range got {
		w, ok := want[si.GetArgoInstanceId()]
		if !ok || si.GetNamespace() != w.GetNamespace() || si.GetHealthy() != w.GetHealthy() {
			return false
		}
	}
	return true
}

// waitFor polls cond up to a fixed deadline, failing the test if it never holds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

func mkNamespace(t *testing.T, ctx context.Context, c client.Client, name string) {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := c.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

// argoWorkflowCRD is a minimal, preserve-unknown-fields CRD for
// argoproj.io/v1alpha1 Workflow so envtest's apiserver accepts the Workflow the
// executor submits without pulling in Argo's full (large) CRD schema.
func argoWorkflowCRD() *apiextensionsv1.CustomResourceDefinition {
	preserve := true
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "workflows.argoproj.io"},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: "argoproj.io",
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:     "workflows",
				Singular:   "workflow",
				Kind:       "Workflow",
				ListKind:   "WorkflowList",
				ShortNames: []string{"wf"},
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
			}},
		},
	}
}

// assertRenewIsRoutedAndRefused is the fetch check for RenewArtifactLink: an
// unrouted variant would come back as a run error, and this Runner wires no
// signer, so it must not promise renewals either.
func assertRenewIsRoutedAndRefused(t *testing.T, svc *mockdagweave.Service) {
	t.Helper()

	svc.EnqueueCommand(&connectorv1.Command{
		CommandId: "cmd-renew",
		Payload: &connectorv1.Command_RenewArtifactLink{
			RenewArtifactLink: &connectorv1.RenewArtifactLink{
				Target:   &connectorv1.ResourceTarget{Namespace: targetNS, ArgoInstanceId: instanceID},
				S3Bucket: "reports",
				S3Key:    "runs/1/report.html",
			},
		},
	})
	waitFor(t, "the renew command was answered", func() bool {
		return len(updatesFor(svc, "cmd-renew")) >= 1
	})
	res := updatesFor(svc, "cmd-renew")[0].GetRenewArtifactLinkResult()
	if res == nil {
		t.Fatal("cmd-renew was answered without a renew_artifact_link_result; the channel did not route the variant")
	}
	if res.GetOk() || res.GetUrl() != "" || !strings.Contains(res.GetError(), "not enabled") {
		t.Errorf("a connector with no signer answered %+v", res)
	}
	for i, s := range svc.CommandStreams() {
		if s.GetRenewsArtifactLinks() {
			t.Errorf("stream %d promised to renew links with no signer wired", i)
		}
	}
}
