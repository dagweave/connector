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
	"cmp"
	"context"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	metricsclient "k8s.io/metrics/pkg/client/clientset/versioned"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/artifacts"
	"github.com/dagweave/connector/internal/channel"
	"github.com/dagweave/connector/internal/mockdagweave"
)

// TestIdleCostFollowsRunningWorkflows checks what the connector costs the API
// server between reconnects while nothing in the cluster changes. All of it is
// on timers: a version and tracing scan per connection per heartbeat, and a
// Secret read on every reconcile of a running workflow.
//
// The heartbeats are real and the window is four of them. The test plays the
// workqueue on a simulated clock, since waiting two real minutes for the
// requeues would make the test impractical. The window may cost one PodMetrics
// read per running pod per usage interval, and nothing else.
func TestIdleCostFollowsRunningWorkflows(t *testing.T) {
	const (
		systemNS = "connector-system"
		finished = 40
		running  = 3
		window   = 2 * time.Minute
		// Two minutes of heartbeats at the default 30s.
		beats = 4
		// The most often a running pod's usage is worth reading.
		usageEvery = 30 * time.Second
	)
	served := []string{"team-a", "team-b"}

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
		CRDs:                  []*apiextensionsv1.CustomResourceDefinition{argoStatusCRD("workflows", "workflow", "Workflow")},
		Scheme:                scheme,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	mkNamespace(t, ctx, admin, systemNS)
	for _, ns := range served {
		mkNamespace(t, ctx, admin, ns)
		mustCreate(t, ctx, admin, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "artifact-repo", Namespace: ns},
			Data:       map[string][]byte{"endpoint": []byte("s3.example.test"), "bucket": []byte("runs")},
		})
		mustCreate(t, ctx, admin, &connectorv1alpha1.ArgoConnection{
			ObjectMeta: metav1.ObjectMeta{Name: "argo", Namespace: ns},
			Spec: connectorv1alpha1.ArgoConnectionSpec{
				ArgoInstanceID:  ns,
				Namespaces:      []string{ns},
				Features:        connectorv1alpha1.FeatureToggles{Status: true, Artifacts: true},
				ArtifactRepoRef: &corev1.SecretReference{Name: "artifact-repo", Namespace: ns},
			},
		})
	}
	var runningPods []string
	for i := range finished + running {
		ns := served[i%len(served)]
		name := fmt.Sprintf("wf-%d", i)
		mkWorkflow(t, ctx, admin, ns, name)
		isRunning := i >= finished
		setWorkflowStatus(t, ctx, admin, ns, name, func(s *wfv1.WorkflowStatus) {
			s.Phase = wfv1.WorkflowSucceeded
			if isRunning {
				s.Phase = wfv1.WorkflowRunning
			}
			s.Nodes = wfv1.Nodes{name: {ID: name, Name: name, Phase: wfv1.NodeSucceeded}}
		})
		// podGC has taken most finished workflows' pods; a few are still there.
		if isRunning || i < 5 {
			mustCreate(t, ctx, admin, &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:        name + "-pod",
					Namespace:   ns,
					Labels:      map[string]string{WorkflowPodLabel: name},
					Annotations: map[string]string{annotationNodeID: name},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{
					{Name: "wait", Image: "quay.io/argoproj/argoexec:v4.0.1"},
					{Name: mainContainerName, Image: "busybox"},
				}},
			})
			if isRunning {
				runningPods = append(runningPods, ns+"/"+name+"-pod")
			}
		}
	}

	svc := mockdagweave.NewService()
	server := httptest.NewServer(svc.Handler())
	t.Cleanup(server.Close)
	mustCreate(t, ctx, admin, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "enrollment", Namespace: systemNS},
		Data:       map[string][]byte{"enrollment-token": []byte("one-time-token")},
	})
	mustCreate(t, ctx, admin, &connectorv1alpha1.ConnectorConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: connectorv1alpha1.ConnectorConfigSpec{
			DagweaveEndpoint:    server.URL,
			EnrollmentSecretRef: corev1.SecretReference{Name: "enrollment", Namespace: systemNS},
			ClusterID:           "idle",
		},
	})

	// Every request the connector makes goes through this config, PodMetrics and discovery included.
	reqs := &requestLog{}
	counted := rest.CopyConfig(cfg)
	counted.Wrap(reqs.RoundTrip)
	byNamespace := map[string]cache.Config{}
	for _, ns := range served {
		byNamespace[ns] = cache.Config{}
	}
	mgr, err := ctrl.NewManager(counted, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		Client:     client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}}}},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&wfv1.Workflow{}: {Namespaces: byNamespace},
			&corev1.Pod{}:    PodCache(byNamespace),
		}},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	metrics, err := metricsclient.NewForConfig(counted)
	if err != nil {
		t.Fatalf("metrics client: %v", err)
	}
	disco, err := discovery.NewDiscoveryClientForConfig(counted)
	if err != nil {
		t.Fatalf("discovery client: %v", err)
	}
	var sim time.Time
	w := &Watcher{
		Client:    mgr.GetClient(),
		APIReader: mgr.GetAPIReader(),
		Metrics:   metrics,
		Artifacts: &artifacts.Resolver{},
	}
	// No controller: the test is the workqueue, so the requeues run on its clock.
	w.init()
	w.now = func() time.Time { return sim }
	sim = time.Now()
	go func() { _ = mgr.Start(ctx) }()

	runner := &channel.Runner{
		Client:            mgr.GetClient(),
		Reader:            mgr.GetAPIReader(),
		TargetNamespaces:  served,
		Discovery:         disco,
		HTTPClient:        server.Client(),
		Reporter:          w,
		HeartbeatInterval: time.Second,
	}
	runDone := make(chan struct{})
	go func() { _ = runner.Start(ctx); close(runDone) }()
	// Registered after server.Close, so it runs first and the Runner lets go of its streams.
	t.Cleanup(func() {
		cancel()
		select {
		case <-runDone:
		case <-time.After(5 * time.Second):
			t.Error("Runner.Start did not return after ctx cancel")
		}
	})

	total := finished + running
	waitFor(t, "the first sync of every served workflow", func() bool {
		return len(svc.Heartbeats()) >= 1 && len(svc.StatusUpdates()) >= total
	})
	// The controller's own first pass, whose results say when each workflow comes back.
	type due struct {
		req reconcile.Request
		at  time.Duration
	}
	var queue []due
	for i := range total {
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: served[i%len(served)], Name: fmt.Sprintf("wf-%d", i)}}
		res, err := w.reconcileWorkflow(ctx, req)
		if err != nil {
			t.Fatalf("first reconcile of %s: %v", req, err)
		}
		if res.RequeueAfter > 0 {
			queue = append(queue, due{req, res.RequeueAfter})
		}
	}

	// The window opens as a heartbeat lands, so none of the next four is half inside it.
	h0 := len(svc.Heartbeats())
	for len(svc.Heartbeats()) == h0 {
		time.Sleep(time.Millisecond)
	}
	h0 = len(svc.Heartbeats())
	start := reqs.mark()
	origin := sim
	for len(queue) > 0 {
		slices.SortFunc(queue, func(a, b due) int { return cmp.Compare(a.at, b.at) })
		next := queue[0]
		queue = queue[1:]
		if next.at > window {
			break
		}
		sim = origin.Add(next.at)
		res, err := w.reconcileWorkflow(ctx, next.req)
		if err != nil {
			t.Fatalf("requeued reconcile of %s: %v", next.req, err)
		}
		if res.RequeueAfter > 0 {
			queue = append(queue, due{next.req, next.at + res.RequeueAfter})
		}
	}
	for len(svc.Heartbeats()) < h0+beats {
		time.Sleep(time.Millisecond)
	}
	idle := reqs.since(start)
	if n := len(svc.CommandStreams()); n != 1 {
		t.Fatalf("the session reconnected %d times in the window, so this is not an idle count", n-1)
	}

	assertIdleCost(t, idle, runningPods, window, usageEvery)
}

// assertIdleCost allows an idle window PodMetrics reads of running pods, at
// most one per pod per usageEvery, and nothing else.
func assertIdleCost(t *testing.T, idle, runningPods []string, window, usageEvery time.Duration) {
	t.Helper()
	byKind := map[string]int{}
	var podMetrics, other []string
	for _, r := range idle {
		if strings.Contains(r, "/apis/metrics.k8s.io/") {
			podMetrics = append(podMetrics, r)
			continue
		}
		other = append(other, r)
		byKind[requestKind(r)]++
	}
	t.Logf("%s idle over 2 connections, 40 finished and 3 running workflows: %d API requests, %d of them PodMetrics reads; the rest %v",
		window, len(idle), len(podMetrics), byKind)
	if len(other) > 0 {
		t.Errorf("an idle window sent %d requests besides PodMetrics, want none:\n%s", len(other), strings.Join(other, "\n"))
	}
	perPod := map[string]int{}
	for _, r := range podMetrics {
		_, path, _ := strings.Cut(r, " ")
		path, _, _ = strings.Cut(path, "?")
		parts := strings.Split(path, "/")
		key := parts[len(parts)-3] + "/" + parts[len(parts)-1]
		if !slices.Contains(runningPods, key) {
			t.Errorf("PodMetrics read for %s, which is no running workflow's pod", key)
		}
		perPod[key]++
	}
	limit := int(window / usageEvery)
	for pod, n := range perPod {
		if n > limit {
			t.Errorf("PodMetrics read %d times for %s in %s, want at most %d, one per %s", n, pod, window, limit, usageEvery)
		}
	}
}

// requestKind names a request by verb and resource, without namespace or name.
func requestKind(r string) string {
	verb, path, _ := strings.Cut(r, " ")
	path, query, _ := strings.Cut(path, "?")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if i := slices.Index(parts, "namespaces"); i >= 0 && i+2 < len(parts) {
		parts = append(parts[:i], parts[i+2:]...)
	}
	kind := verb + " " + strings.Join(parts, "/")
	if strings.Contains(query, "labelSelector") {
		kind += " (list)"
	}
	return kind
}

func mustCreate(t *testing.T, ctx context.Context, c client.Client, obj client.Object) {
	t.Helper()
	if err := c.Create(ctx, obj); err != nil {
		t.Fatalf("create %T %s: %v", obj, obj.GetName(), err)
	}
}
