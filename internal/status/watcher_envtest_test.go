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

package status

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
)

// fakeReader is a canned OffloadReader: it returns fixed nodes regardless of the
// uid/version, standing in for a real Postgres round-trip in the envtest.
type fakeReader struct{ nodes wfv1.Nodes }

func (r fakeReader) ReadNodes(context.Context, string, string) (wfv1.Nodes, error) {
	return r.nodes, nil
}

// TestStatusWatch exercises the real controller-runtime watch end to end against
// an envtest apiserver: it drives an Argo Workflow through Pending -> Running ->
// Succeeded and asserts the mapped StatusUpdates land on the sink in order, that
// the status feature gate suppresses reporting, and that offloaded node status is
// read back and merged.
func TestStatusWatch(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, connectorv1alpha1.AddToScheme, argo.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("build scheme: %v", err)
		}
	}

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		CRDs: []*apiextensionsv1.CustomResourceDefinition{
			argoStatusCRD("workflows", "workflow", "Workflow"),
			argoStatusCRD("cronworkflows", "cronworkflow", "CronWorkflow"),
		},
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

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	sink := &fakeSink{}
	w := &Watcher{
		Client: k8s,
		// Inject a fake offload reader so the offload scenario needs no real DB.
		OffloadFactory: func(context.Context, map[string][]byte) (OffloadReader, error) {
			return fakeReader{nodes: wfv1.Nodes{
				"off-1": {ID: "off-1", Name: "offloaded", DisplayName: "offloaded", Phase: wfv1.NodeSucceeded, Message: "from-db"},
			}}, nil
		},
	}
	if err := w.SetupWithManager(mgr); err != nil {
		t.Fatalf("setup watcher: %v", err)
	}
	// Capture the sink directly (production captures it via ReportDispatch).
	w.setSink(sink)

	go func() { _ = mgr.Start(ctx) }()
	if !mgr.GetCache().WaitForCacheSync(ctx) {
		t.Fatal("cache did not sync")
	}

	t.Run("phase transitions stream in order", func(t *testing.T) {
		const ns, name = "svc-enabled", "wf-ok"
		mkNamespace(t, ctx, k8s, ns)
		mkArgoConnection(t, ctx, k8s, "conn-a", "argo-a", ns, true, nil)

		uid := mkWorkflow(t, ctx, k8s, ns, name)
		w.rememberCommand(uid, "cmd-1")

		// Pending.
		setWorkflowStatus(t, ctx, k8s, ns, name, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowPending
			s.Message = "queued"
		})
		waitForPhase(t, sink, name, connectorv1.WorkflowPhase_WORKFLOW_PHASE_PENDING)

		// Running, with nodes.
		setWorkflowStatus(t, ctx, k8s, ns, name, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowRunning
			s.StartedAt = metav1.Now()
			s.Progress = wfv1.Progress("1/2")
			s.Nodes = wfv1.Nodes{
				"n1": {ID: "n1", Name: name, DisplayName: name, Phase: wfv1.NodeRunning},
			}
		})
		waitForPhase(t, sink, name, connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING)

		// Succeeded, terminal.
		setWorkflowStatus(t, ctx, k8s, ns, name, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowSucceeded
			s.FinishedAt = metav1.Now()
			s.Nodes = wfv1.Nodes{
				"n1": {ID: "n1", Name: name, DisplayName: name, Phase: wfv1.NodeSucceeded, Message: "ok"},
			}
		})
		waitForPhase(t, sink, name, connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED)

		// Ordering: first Pending precedes first Running precedes first Succeeded.
		ups := updatesFor(sink, name)
		iP := firstPhaseIndex(ups, connectorv1.WorkflowPhase_WORKFLOW_PHASE_PENDING)
		iR := firstPhaseIndex(ups, connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING)
		iS := firstPhaseIndex(ups, connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED)
		if iP < 0 || iR <= iP || iS <= iR {
			t.Fatalf("phase ordering wrong: pending=%d running=%d succeeded=%d", iP, iR, iS)
		}

		// The terminal update carries the mapped node, the correlated command id,
		// and the workflow ref with the connection's argo instance id.
		last := ups[len(ups)-1]
		if last.GetCommandId() != "cmd-1" {
			t.Errorf("commandId = %q, want cmd-1", last.GetCommandId())
		}
		if last.GetWorkflowRef().GetArgoInstanceId() != "argo-a" || last.GetWorkflowRef().GetUid() != uid {
			t.Errorf("workflowRef = %+v", last.GetWorkflowRef())
		}
		if len(last.GetNodes()) != 1 || last.GetNodes()[0].GetId() != "n1" ||
			last.GetNodes()[0].GetPhase() != connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED {
			t.Errorf("terminal nodes = %+v", last.GetNodes())
		}
	})

	t.Run("status feature gate suppresses reporting", func(t *testing.T) {
		const ns, name = "svc-gated", "wf-gated"
		mkNamespace(t, ctx, k8s, ns)
		conn := mkArgoConnection(t, ctx, k8s, "conn-b", "argo-b", ns, false, nil)

		mkWorkflow(t, ctx, k8s, ns, name)
		setWorkflowStatus(t, ctx, k8s, ns, name, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowSucceeded
		})

		// With status disabled, no update for this workflow may appear.
		time.Sleep(1500 * time.Millisecond)
		if got := updatesFor(sink, name); len(got) != 0 {
			t.Fatalf("gated workflow produced %d updates, want 0", len(got))
		}

		// Flip the gate on and re-trigger a reconcile; updates must now flow,
		// proving the gate was the only thing suppressing them.
		conn.Spec.Features.Status = true
		if err := k8s.Update(ctx, conn); err != nil {
			t.Fatalf("enable status feature: %v", err)
		}
		bumpWorkflow(t, ctx, k8s, ns, name)
		waitForPhase(t, sink, name, connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED)
	})

	t.Run("offloaded node status is read back and merged", func(t *testing.T) {
		const ns, name = "svc-offload", "wf-offloaded"
		mkNamespace(t, ctx, k8s, ns)
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "offload", Namespace: ns},
			Data:       map[string][]byte{"dsn": []byte("postgres://ignored")},
		}
		if err := k8s.Create(ctx, secret); err != nil {
			t.Fatalf("create offload secret: %v", err)
		}
		mkArgoConnection(t, ctx, k8s, "conn-c", "argo-c", ns, true,
			&corev1.SecretReference{Name: "offload", Namespace: ns})

		mkWorkflow(t, ctx, k8s, ns, name)
		// Node status offloaded: inline nodes empty, offload version set.
		setWorkflowStatus(t, ctx, k8s, ns, name, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowRunning
			s.OffloadNodeStatusVersion = "v-hash-1"
		})

		waitFor(t, "offloaded nodes merged", func() bool {
			for _, su := range updatesFor(sink, name) {
				if len(su.GetNodes()) == 1 && su.GetNodes()[0].GetId() == "off-1" &&
					su.GetNodes()[0].GetMessage() == "from-db" {
					return true
				}
			}
			return false
		})
	})

	t.Run("a CronWorkflow is never reported as a run", func(t *testing.T) {
		const ns, cron, wf = "svc-cron", "nightly", "nightly-1"
		mkNamespace(t, ctx, k8s, ns)
		mkArgoConnection(t, ctx, k8s, "conn-cron", "argo-cron", ns, true, nil)

		// Stopped is what stopStrategy leaves behind, and it must not go up as ERROR.
		cwf := &wfv1.CronWorkflow{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: cron}}
		if err := k8s.Create(ctx, cwf); err != nil {
			t.Fatalf("create cronworkflow: %v", err)
		}
		cwf.Status.Phase = wfv1.StoppedPhase
		if err := k8s.Status().Update(ctx, cwf); err != nil {
			t.Fatalf("stop cronworkflow: %v", err)
		}

		mkWorkflow(t, ctx, k8s, ns, wf)
		setWorkflowStatus(t, ctx, k8s, ns, wf, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowSucceeded
		})
		waitForPhase(t, sink, wf, connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED)
		time.Sleep(1500 * time.Millisecond)
		if got := updatesFor(sink, cron); len(got) != 0 {
			t.Fatalf("the schedule itself produced %d updates, want 0: %+v", len(got), got)
		}
	})

	t.Run("resync on reconnect re-reports served workflows on the new sink", func(t *testing.T) {
		// A served workflow already at a terminal phase, the stuck-run case resync
		// heals: its terminal transition may have been lost while the previous
		// stream was down. resync must re-report it regardless of phase.
		const servedNS, servedWF = "svc-resync", "wf-resync"
		mkNamespace(t, ctx, k8s, servedNS)
		mkArgoConnection(t, ctx, k8s, "conn-resync", "argo-resync", servedNS, true, nil)
		mkWorkflow(t, ctx, k8s, servedNS, servedWF)
		setWorkflowStatus(t, ctx, k8s, servedNS, servedWF, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowSucceeded
			s.FinishedAt = metav1.Now()
		})
		// Wait for the live watch to see the terminal object so it is in the cache
		// that resync's List reads from.
		waitForPhase(t, sink, servedWF, connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED)

		// An unserved workflow: no ArgoConnection covers its namespace, so neither
		// the live watch nor resync may report it.
		const unservedNS, unservedWF = "svc-unserved", "wf-unserved"
		mkNamespace(t, ctx, k8s, unservedNS)
		mkWorkflow(t, ctx, k8s, unservedNS, unservedWF)
		setWorkflowStatus(t, ctx, k8s, unservedNS, unservedWF, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowSucceeded
		})

		// Simulate a channel reconnect: the Runner hands the Watcher a fresh sink.
		sinkB := &fakeSink{}
		w.OnSessionEstablished(ctx, sinkB)

		// resync must re-send the terminal served workflow on the new sink...
		waitForPhase(t, sinkB, servedWF, connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED)
		// ...and never the unserved one (gated out by connectionFor).
		if got := updatesFor(sinkB, unservedWF); len(got) != 0 {
			t.Fatalf("resync re-reported unserved workflow %d times, want 0", len(got))
		}
	})
}

// --- test helpers ---

func mkNamespace(t *testing.T, ctx context.Context, c client.Client, name string) {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := c.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

func mkArgoConnection(t *testing.T, ctx context.Context, c client.Client, name, instance, ns string, statusOn bool, offload *corev1.SecretReference) *connectorv1alpha1.ArgoConnection {
	t.Helper()
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:     instance,
			Namespaces:         []string{ns},
			Features:           connectorv1alpha1.FeatureToggles{Status: statusOn},
			DatabaseOffloadRef: offload,
		},
	}
	if err := c.Create(ctx, conn); err != nil {
		t.Fatalf("create ArgoConnection %s: %v", name, err)
	}
	return conn
}

// mkWorkflow creates a bare Workflow and returns its assigned uid.
func mkWorkflow(t *testing.T, ctx context.Context, c client.Client, ns, name string) string {
	t.Helper()
	wf := &wfv1.Workflow{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	if err := c.Create(ctx, wf); err != nil {
		t.Fatalf("create workflow %s: %v", name, err)
	}
	return string(wf.UID)
}

func setWorkflowStatus(t *testing.T, ctx context.Context, c client.Client, ns, name string, mutate func(*wfv1.WorkflowStatus)) {
	t.Helper()
	var wf wfv1.Workflow
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &wf); err != nil {
		t.Fatalf("get workflow %s: %v", name, err)
	}
	mutate(&wf.Status)
	if err := c.Status().Update(ctx, &wf); err != nil {
		t.Fatalf("update workflow status %s: %v", name, err)
	}
}

// bumpWorkflow makes a metadata change to re-trigger a reconcile.
func bumpWorkflow(t *testing.T, ctx context.Context, c client.Client, ns, name string) {
	t.Helper()
	var wf wfv1.Workflow
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &wf); err != nil {
		t.Fatalf("get workflow %s: %v", name, err)
	}
	if wf.Labels == nil {
		wf.Labels = map[string]string{}
	}
	wf.Labels["bump"] = "1"
	if err := c.Update(ctx, &wf); err != nil {
		t.Fatalf("bump workflow %s: %v", name, err)
	}
}

func updatesFor(sink *fakeSink, name string) []*connectorv1.StatusUpdate {
	var out []*connectorv1.StatusUpdate
	for _, su := range sink.snapshot() {
		if su.GetWorkflowRef().GetName() == name {
			out = append(out, su)
		}
	}
	return out
}

func firstPhaseIndex(ups []*connectorv1.StatusUpdate, phase connectorv1.WorkflowPhase) int {
	for i, su := range ups {
		if su.GetPhase() == phase {
			return i
		}
	}
	return -1
}

func waitForPhase(t *testing.T, sink *fakeSink, name string, phase connectorv1.WorkflowPhase) {
	t.Helper()
	waitFor(t, "phase "+phase.String()+" for "+name, func() bool {
		return firstPhaseIndex(updatesFor(sink, name), phase) >= 0
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", what)
}

// argoStatusCRD builds a minimal preserve-unknown-fields CRD for an argoproj.io
// kind with the status subresource enabled, so envtest's apiserver accepts the
// object and honours .status subresource updates.
func argoStatusCRD(plural, singular, kind string) *apiextensionsv1.CustomResourceDefinition {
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
