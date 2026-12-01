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
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	metricsfake "k8s.io/metrics/pkg/client/clientset/versioned/fake"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
)

// requestLog records every request the connector's own client sends.
type requestLog struct {
	mu   sync.Mutex
	seen []string
}

func (l *requestLog) RoundTrip(next http.RoundTripper) http.RoundTripper {
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		l.mu.Lock()
		l.seen = append(l.seen, req.Method+" "+req.URL.Path+"?"+req.URL.RawQuery)
		l.mu.Unlock()
		return next.RoundTrip(req)
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func (l *requestLog) since(mark int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.seen[mark:]...)
}

func (l *requestLog) mark() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.seen)
}

// TestReconnectCostFollowsRunningWorkflows is what one reconnect costs the API
// server. A cluster with a few hundred finished workflows and a session that
// drops every 50 seconds would otherwise do one pod list per workflow per
// reconnect, 37,000 an hour for 15 live pods. Here N finished workflows and a
// few running ones are re-reported the way a reconnect does it, and the pods
// must come from the informer: no pod request at all, PodMetrics only for the
// running workflows' pods, and nothing ever in a namespace the connector does
// not serve. Once dagweave has acknowledged a session, the next reconnect sends
// only the running workflows.
func TestReconnectCostFollowsRunningWorkflows(t *testing.T) {
	const (
		served, unserved = "served", "unserved"
		finished         = 40
		running          = 3
	)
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

	mkNamespace(t, ctx, admin, served)
	mkNamespace(t, ctx, admin, unserved)
	mkArgoConnection(t, ctx, admin, "conn", "argo", served, true, nil)
	var runningPods []string
	for _, ns := range []string{served, unserved} {
		for i := range finished + running {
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
				mkArgoPod(t, ctx, admin, ns, name)
				if isRunning && ns == served {
					runningPods = append(runningPods, name+"-pod")
				}
			}
		}
	}

	reqs := &requestLog{}
	counted := rest.CopyConfig(cfg)
	counted.Wrap(reqs.RoundTrip)
	byNamespace := map[string]cache.Config{served: {}}
	mgr, err := ctrl.NewManager(counted, ctrl.Options{
		Scheme:     scheme,
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		Cache: cache.Options{ByObject: map[client.Object]cache.ByObject{
			&wfv1.Workflow{}: {Namespaces: byNamespace},
			&corev1.Pod{}:    PodCache(byNamespace),
		}},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	metrics := metricsfake.NewSimpleClientset()
	var metricsMu sync.Mutex
	var metricsGets []string
	metrics.PrependReactor("get", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		metricsMu.Lock()
		metricsGets = append(metricsGets, a.GetNamespace()+"/"+a.(k8stesting.GetAction).GetName())
		metricsMu.Unlock()
		return false, nil, nil
	})
	sink := &fakeSink{}
	w := &Watcher{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader(), Metrics: metrics}
	if err := w.SetupWithManager(mgr); err != nil {
		t.Fatalf("setup watcher: %v", err)
	}
	w.setSink(sink)
	go func() { _ = mgr.Start(ctx) }()

	total := finished + running
	waitFor(t, "the first report of every served workflow", func() bool { return len(sink.snapshot()) >= total })

	start := reqs.mark()
	metricsMu.Lock()
	metricsGets = nil
	metricsMu.Unlock()
	// The first session died without an ack, so nothing it sent is confirmed.
	w.SessionClosed(false)
	before := len(sink.snapshot())
	w.OnSessionEstablished(ctx, sink)
	waitFor(t, "the reconnect to re-report every served workflow", func() bool {
		return len(sink.snapshot()) >= before+total
	})

	// This session is acknowledged, so the next reconnect sends the running workflows and nothing else.
	for _, u := range sink.snapshot() {
		w.StatusSent(u)
	}
	w.SessionClosed(true)
	before = len(sink.snapshot())
	w.OnSessionEstablished(ctx, sink)
	waitFor(t, "the running workflows to be re-reported", func() bool { return len(sink.snapshot()) >= before+running })
	time.Sleep(time.Second)
	resent := sink.snapshot()[before:]
	t.Logf("a reconnect after an acknowledged session over %d finished and %d running workflows sent %d status updates", finished, running, len(resent))
	for _, u := range resent {
		if u.GetPhase() != connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING {
			t.Errorf("reconnect re-sent %s at %v, which dagweave already acknowledged", u.GetWorkflowRef().GetName(), u.GetPhase())
		}
	}
	if len(resent) != running {
		t.Errorf("reconnect sent %d updates, want %d, one per running workflow", len(resent), running)
	}

	var podReqs []string
	for _, r := range reqs.since(start) {
		if strings.Contains(r, "/pods") {
			podReqs = append(podReqs, r)
		}
	}
	t.Logf("one reconnect over %d finished and %d running workflows: %d pod requests to the API server", finished, running, len(podReqs))
	if len(podReqs) != 0 {
		t.Errorf("a reconnect sent %d pod requests, want 0 (the informer has them):\n%s", len(podReqs), strings.Join(podReqs, "\n"))
	}
	metricsMu.Lock()
	gets := append([]string(nil), metricsGets...)
	metricsMu.Unlock()
	for _, g := range gets {
		if !strings.HasPrefix(g, served+"/") || !slices.Contains(runningPods, strings.TrimPrefix(g, served+"/")) {
			t.Errorf("PodMetrics get for %s, which is no running workflow's pod", g)
		}
	}
	for _, r := range reqs.since(0) {
		if strings.Contains(r, "/namespaces/"+unserved+"/") {
			t.Errorf("request outside the served namespaces: %s", r)
		}
	}
}

// mkArgoPod makes the pod Argo would run for a workflow's one node.
func mkArgoPod(t *testing.T, ctx context.Context, c client.Client, ns, workflow string) {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        workflow + "-pod",
			Namespace:   ns,
			Labels:      map[string]string{WorkflowPodLabel: workflow},
			Annotations: map[string]string{annotationNodeID: workflow},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: mainContainerName, Image: "busybox"}}},
	}
	if err := c.Create(ctx, pod); err != nil {
		t.Fatalf("create pod %s/%s: %v", ns, pod.Name, err)
	}
}
