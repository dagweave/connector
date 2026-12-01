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

package channel

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/discovery"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// refusesPods is a cluster where the chart never granted core pods: every list
// comes back Forbidden. Both version routes go through one, so this is the whole
// of what an install with the status feature off looks like to this file.
type refusesPods struct{ client.Reader }

func (refusesPods) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("no RBAC"))
}

// versionMetricBody is the controller's own exposition of argo_workflows_version,
// labels in the alphabetical order the Prometheus exporter emits.
const versionMetricBody = `# HELP argo_workflows_k8s_request_total Number of API requests sent to the Kubernetes API
# TYPE argo_workflows_k8s_request_total counter
argo_workflows_k8s_request_total{kind="workflows",verb="List"} 12
# HELP argo_workflows_version Build metadata for this Controller
# TYPE argo_workflows_version counter
argo_workflows_version{build_date="2025-07-15T09:00:00Z",compiler="gc",git_commit="0d2e1b4",git_tag="v3.7.1",git_tree_state="clean",go_version="go1.24.4",platform="linux/amd64",version="v3.7.1"} 1
`

// preMetricBody is what a controller older than v3.6.0 serves: its own metrics,
// and no version among them.
const preMetricBody = `# HELP argo_workflows_count Number of workflows currently accessible by the controller
# TYPE argo_workflows_count gauge
argo_workflows_count{status="Running"} 3
argo_workflows_error_count 0
`

// controllerPod builds a workflow-controller pod pointed at addr, labelled the
// way Argo's own manifests label it.
func controllerPod(t *testing.T, namespace, name, addr string) *corev1.Pod {
	t.Helper()
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split %q: %v", addr, err)
	}
	port, err := strconv.ParseInt(portStr, 10, 32)
	if err != nil {
		t.Fatalf("port %q: %v", portStr, err)
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{"app": controllerAppName},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name:  controllerAppName,
			Image: "quay.io/argoproj/workflow-controller:v3.7.1",
			Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: int32(port)}},
		}}},
		Status: corev1.PodStatus{PodIP: host},
	}
}

// serveMetrics starts a metrics endpoint under a self-signed certificate, as
// Argo's controller does by default, and returns its host:port.
func serveMetrics(t *testing.T, body string) string {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse %q: %v", srv.URL, err)
	}
	return u.Host
}

// legacyWorkflowPod is the pod shape Argo has always built: an argoexec init
// container and an argoexec wait container around the user's main.
func legacyWorkflowPod(namespace, name, tag string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{workflowLabel: "score-daily"},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "init", Image: "quay.io/argoproj/argoexec:" + tag}},
			Containers: []corev1.Container{
				{Name: "main", Image: "ghcr.io/acme/features:2026.07.28"},
				{Name: "wait", Image: "quay.io/argoproj/argoexec:" + tag},
			},
		},
	}
}

// TestArgoVersionComesFromTheControllersOwnMetric proves the controller's
// argo_workflows_version metric is asked first and believed over the image tag.
// The workflow pod carries a different tag, so a result of v3.7.1
// can only have come from the metric.
func TestArgoVersionComesFromTheControllersOwnMetric(t *testing.T) {
	addr := serveMetrics(t, versionMetricBody)
	c := fake.NewClientBuilder().WithObjects(
		controllerPod(t, "argo", "workflow-controller-0", addr),
		legacyWorkflowPod("argo", "score-daily-abc", "v4.0.7"),
	).Build()

	got, source := argoVersionFor(context.Background(), c, metricsScrapeClient(), "argo", nil)
	if got != "v3.7.1" {
		t.Errorf("version = %q, want v3.7.1 off the controller metric", got)
	}
	if source != versionSourceControllerMetric {
		t.Errorf("source = %q, want %q", source, versionSourceControllerMetric)
	}
}

// TestArgoVersionSurvivesInitLessPods is the Argo 4.1 shape. The init-less
// layout schedules zero init containers and replaces wait with supervisor, and
// for a data or resource template it schedules no executor container at all,
// leaving the argoexec image named only on the volume mounted into main. Both
// still have to answer, because a version that disappears on 4.1 is worthless.
func TestArgoVersionSurvivesInitLessPods(t *testing.T) {
	argoexec := "quay.io/argoproj/argoexec:v4.1.0"
	binVolume := corev1.Volume{
		Name:         "argoexec-bin",
		VolumeSource: corev1.VolumeSource{Image: &corev1.ImageVolumeSource{Reference: argoexec}},
	}

	supervisorPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "score-daily-xyz", Namespace: "supervised",
			Labels: map[string]string{workflowLabel: "score-daily"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{
				{Name: "supervisor", Image: argoexec},
				{Name: "main", Image: "ghcr.io/acme/features:2026.07.28"},
			},
			Volumes: []corev1.Volume{binVolume},
		},
	}
	// A data or resource-without-logs template: no init container, no supervisor.
	noExecutorPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "fetch-rows-xyz", Namespace: "bare",
			Labels: map[string]string{workflowLabel: "fetch-rows"},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "ghcr.io/acme/features:2026.07.28"}},
			Volumes:    []corev1.Volume{binVolume},
		},
	}

	c := fake.NewClientBuilder().WithObjects(supervisorPod, noExecutorPod).Build()
	for _, namespace := range []string{"supervised", "bare"} {
		got, source := argoVersionFor(context.Background(), c, metricsScrapeClient(), namespace, nil)
		if got != "v4.1.0" {
			t.Errorf("%s: version = %q, want v4.1.0", namespace, got)
		}
		if source != versionSourceImageTag {
			t.Errorf("%s: source = %q, want %q", namespace, source, versionSourceImageTag)
		}
	}

	// The supervisor container answers on its own, without leaning on the volume.
	bare := supervisorPod.DeepCopy()
	bare.Spec.Volumes = nil
	only := fake.NewClientBuilder().WithObjects(bare).Build()
	if got := executorImageVersion(context.Background(), only, "supervised"); got != "v4.1.0" {
		t.Errorf("supervisor container alone = %q, want v4.1.0", got)
	}
}

// TestArgoVersionDatesAControllerWithNoVersionMetric covers the one claim made
// without a number. The version metric has shipped since v3.6.0, so a controller
// that answers in full and does not serve it is older than that.
func TestArgoVersionDatesAControllerWithNoVersionMetric(t *testing.T) {
	addr := serveMetrics(t, preMetricBody)
	c := fake.NewClientBuilder().WithObjects(
		controllerPod(t, "argo", "workflow-controller-0", addr),
	).Build()

	got, source := argoVersionFor(context.Background(), c, metricsScrapeClient(), "argo", nil)
	if got != "" {
		t.Errorf("version = %q, want empty: pre-metric is a bound, not a number", got)
	}
	if source != versionSourcePreMetric {
		t.Errorf("source = %q, want %q", source, versionSourcePreMetric)
	}
}

// TestPreMetricNeverOutranksARealTag checks the ordering: an old controller that
// still tags its images properly gets an exact version, not just the bound.
func TestPreMetricNeverOutranksARealTag(t *testing.T) {
	addr := serveMetrics(t, preMetricBody)
	c := fake.NewClientBuilder().WithObjects(
		controllerPod(t, "argo", "workflow-controller-0", addr),
		legacyWorkflowPod("argo", "score-daily-abc", "v3.5.11"),
	).Build()

	got, source := argoVersionFor(context.Background(), c, metricsScrapeClient(), "argo", nil)
	if got != "v3.5.11" || source != versionSourceImageTag {
		t.Errorf("got (%q, %q), want (v3.5.11, %q)", got, source, versionSourceImageTag)
	}
}

// TestStandbyReplicaIsUnknownNotOld pins the difference between a controller
// that has no version metric and one that is not the leader. Argo's
// standby replicas answer 200 with an empty body, and reading that as an old
// install would tell a user running 4.1 that they are not.
func TestStandbyReplicaIsUnknownNotOld(t *testing.T) {
	addr := serveMetrics(t, "")
	c := fake.NewClientBuilder().WithObjects(
		controllerPod(t, "argo", "workflow-controller-0", addr),
	).Build()

	got, source := argoVersionFor(context.Background(), c, metricsScrapeClient(), "argo", nil)
	if got != "" || source != "" {
		t.Errorf("got (%q, %q), want no verdict at all", got, source)
	}
}

// TestArgoVersionRefusesToGuess covers every route failing at once: no
// controller answers, and the images are mirrored under a name that is not
// argoexec. Nothing is the only correct answer.
func TestArgoVersionRefusesToGuess(t *testing.T) {
	mirrored := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "score-daily-abc", Namespace: "argo",
			Labels: map[string]string{workflowLabel: "score-daily"},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{
			{Name: "main", Image: "ghcr.io/acme/features:2026.07.28"},
			{Name: "wait", Image: "registry.internal/platform/argo-executor@sha256:deadbeef"},
		}},
	}
	c := fake.NewClientBuilder().WithObjects(mirrored).Build()

	for name, tc := range map[string]struct {
		reader    client.Reader
		namespace string
	}{
		"mirrored images, no controller": {c, "argo"},
		"nothing has run":                {c, "empty-ns"},
		"no reader":                      {nil, "argo"},
		"no namespace":                   {c, ""},
		// An install with status off holds no core pods grant, and this still answers.
		"pods refused": {refusesPods{c}, "argo"},
	} {
		got, source := argoVersionFor(context.Background(), tc.reader, metricsScrapeClient(), tc.namespace, nil)
		if got != "" || source != "" {
			t.Errorf("%s: got (%q, %q), want no verdict", name, got, source)
		}
	}
}

// TestControllerPodsRefuseAnAmbiguousCluster covers two Argo installs in one
// cluster, neither in the namespace being asked about. Picking one would report
// its version for the other install, so nothing is picked.
func TestControllerPodsRefuseAnAmbiguousCluster(t *testing.T) {
	c := fake.NewClientBuilder().WithObjects(
		controllerPod(t, "argo-a", "workflow-controller-a", "10.0.0.1:9090"),
		controllerPod(t, "argo-b", "workflow-controller-b", "10.0.0.2:9090"),
	).Build()

	if pods := controllerPodsFor(context.Background(), c, "runs", nil); pods != nil {
		t.Errorf("controllerPodsFor = %v, want nothing on an ambiguous cluster", pods)
	}
	// Asked about a namespace that holds one of them, that one answers.
	pods := controllerPodsFor(context.Background(), c, "argo-a", nil)
	if len(pods) != 1 || pods[0].Namespace != "argo-a" {
		t.Errorf("controllerPodsFor(argo-a) = %v, want the local controller", pods)
	}
}

// namespacedGrantsOnly is a targetNamespaces install seen from the connector's
// own ServiceAccount: the chart wrote the pods rule as a Role in each named
// namespace and nothing cluster-scoped, so a list that names a namespace is
// answered and one that does not is Forbidden. It counts the refusals, so a test
// can say the connector stopped asking rather than only that it learned nothing.
type namespacedGrantsOnly struct {
	client.Reader
	refused int
}

func (n *namespacedGrantsOnly) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var o client.ListOptions
	for _, opt := range opts {
		opt.ApplyToList(&o)
	}
	if _, pods := list.(*corev1.PodList); pods && o.Namespace == "" {
		n.refused++
		return apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "",
			errors.New("cannot list resource pods in API group at the cluster scope"))
	}
	return n.Reader.List(ctx, list, opts...)
}

// TestVersionScanSkipsTheClusterListATargetNamespacesInstallCannotGrant covers the
// refused list the status gate does not reach, because it happens with status on.
// The controller sits outside the served namespaces, which is what sends
// controllerPodsFor to its cluster-scoped fallback, and the reader refuses that
// list the way the install does.
//
// The two rows differ only in the served set, and the served set is the whole of
// what the connector can know about the shape it was installed in. The cluster-wide
// row is the before state measured on this same harness: two refusals, one per
// entry in controllerSelectors, on every beat. It is kept because
// a genuinely cluster-wide install holds that grant and the fallback is
// right there.
//
// The controller behind the refused list serves a real v3.7.1, so a scan that
// reached it would say so. Both rows report v4.0.7 off the argoexec image tag
// instead: that route is namespaced, it answers under either shape, and skipping
// the cluster list must not cost it.
func TestVersionScanSkipsTheClusterListATargetNamespacesInstallCannotGrant(t *testing.T) {
	addr := serveMetrics(t, versionMetricBody)
	for _, tc := range []struct {
		name        string
		served      []string
		wantRefused int
	}{
		{"cluster-wide install asks and is answered elsewhere", nil, len(controllerSelectors)},
		{"targetNamespaces install does not ask", []string{"team-a", "team-b"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := fake.NewClientBuilder().WithObjects(
				controllerPod(t, "argo", "workflow-controller-0", addr),
				legacyWorkflowPod("team-a", "score-daily-def", "v4.0.7"),
			).Build()
			r := &namespacedGrantsOnly{Reader: inner}

			got, source := argoVersionFor(context.Background(), r, metricsScrapeClient(), "team-a", tc.served)
			if r.refused != tc.wantRefused {
				t.Errorf("refused cluster-scoped pod lists = %d, want %d", r.refused, tc.wantRefused)
			}
			if got != "v4.0.7" || source != versionSourceImageTag {
				t.Errorf("got (%q, %q), want (v4.0.7, %s) off the namespaced route", got, source, versionSourceImageTag)
			}
		})
	}
}

// TestVersionFromMetricsIsNotFooledByGoVersion pins the label parse. go_version
// ends in the same characters as version, so an unanchored match reads the Go
// toolchain as the Argo release.
func TestVersionFromMetricsIsNotFooledByGoVersion(t *testing.T) {
	if got := versionFromMetrics(versionMetricBody); got != "v3.7.1" {
		t.Errorf("versionFromMetrics = %q, want v3.7.1", got)
	}
	if got := versionFromMetrics(preMetricBody); got != "" {
		t.Errorf("pre-metric body = %q, want empty", got)
	}
	// Only go_version present: there is no build version to read.
	only := `argo_workflows_version{go_version="go1.24.4"} 1`
	if got := versionFromMetrics(only); got != "" {
		t.Errorf("go_version alone = %q, want empty", got)
	}
}

// TestMetricsPortFollowsTheControllersOwnPod covers an install that moved the
// metrics port off 9090.
func TestMetricsPortFollowsTheControllersOwnPod(t *testing.T) {
	pod := controllerPod(t, "argo", "workflow-controller-0", "10.0.0.1:9111")
	if got := metricsPort(pod); got != 9111 {
		t.Errorf("metricsPort = %d, want 9111", got)
	}
	unnamed := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: controllerAppName}}}}
	if got := metricsPort(unnamed); got != controllerMetricsPortDefault {
		t.Errorf("metricsPort = %d, want the %d default", got, controllerMetricsPortDefault)
	}
}

// TestExecutorTagRefusesToGuess covers the references a version cannot reliably
// be read from. Reporting nothing is right here; reporting a guess would gate
// authoring controls on a version the cluster may not be running.
func TestExecutorTagRefusesToGuess(t *testing.T) {
	cases := map[string]string{
		"quay.io/argoproj/argoexec:v4.1.0":            "v4.1.0",
		"quay.io/argoproj/argoexec:v4.0.7-linux":      "v4.0.7",
		"registry.internal/mirror/argoexec:v3.5.8":    "v3.5.8",
		"quay.io/argoproj/argoexec:latest":            "",
		"quay.io/argoproj/argoexec@sha256:deadbeef":   "",
		"quay.io/argoproj/argoexec:v4.0.7@sha256:abc": "v4.0.7",
		"ghcr.io/acme/features:2026.07.28":            "",
		"argoexec":                                    "",
		"":                                            "",
	}
	for in, want := range cases {
		if got := executorTag(in); got != want {
			t.Errorf("executorTag(%q) = %q, want %q", in, got, want)
		}
	}
}

// fakeDiscovery answers ServerVersion and ServerGroups, standing in for the API
// server's /version and /apis.
type fakeDiscovery struct {
	info      *version.Info
	err       error
	groups    *metav1.APIGroupList
	groupsErr error
}

func (f fakeDiscovery) ServerVersion() (*version.Info, error) { return f.info, f.err }

func (f fakeDiscovery) ServerGroups() (*metav1.APIGroupList, error) {
	return f.groups, f.groupsErr
}

// apiGroup builds the discovery entry for one group, preferring the first
// version the way the API server nominates its own.
func apiGroup(name string, versions ...string) *metav1.APIGroupList {
	g := metav1.APIGroup{Name: name}
	for _, v := range versions {
		g.Versions = append(g.Versions, metav1.GroupVersionForDiscovery{GroupVersion: name + "/" + v, Version: v})
	}
	if len(g.Versions) > 0 {
		g.PreferredVersion = g.Versions[0]
	}
	return &metav1.APIGroupList{Groups: []metav1.APIGroup{g}}
}

// TestDraAPIVersionComesFromDiscovery covers the distinction the cluster verdict
// turns on: a group nobody could read and a group the server does not serve are
// different answers, and only the second is a no.
func TestDraAPIVersionComesFromDiscovery(t *testing.T) {
	cases := []struct {
		name      string
		discovery discovery.ServerGroupsInterface
		version   string
		state     connectorv1.DraApiState
	}{
		{
			name:      "stock 1.34 cluster serves v1",
			discovery: fakeDiscovery{groups: apiGroup(draAPIGroup, "v1")},
			version:   "v1",
			state:     connectorv1.DraApiState_DRA_API_STATE_SERVED,
		},
		{
			name:      "operator turned the beta API on",
			discovery: fakeDiscovery{groups: apiGroup(draAPIGroup, "v1beta2", "v1beta1")},
			version:   "v1beta2",
			state:     connectorv1.DraApiState_DRA_API_STATE_SERVED,
		},
		{
			name:      "the server's preferred version wins",
			discovery: fakeDiscovery{groups: apiGroup(draAPIGroup, "v1", "v1beta1")},
			version:   "v1",
			state:     connectorv1.DraApiState_DRA_API_STATE_SERVED,
		},
		{
			name:      "switched off with runtime-config",
			discovery: fakeDiscovery{groups: apiGroup("batch", "v1")},
			state:     connectorv1.DraApiState_DRA_API_STATE_ABSENT,
		},
		{
			name:      "discovery refused",
			discovery: fakeDiscovery{groupsErr: errors.New("connection refused")},
			state:     connectorv1.DraApiState_DRA_API_STATE_UNSPECIFIED,
		},
		{
			name:  "no discovery client wired",
			state: connectorv1.DraApiState_DRA_API_STATE_UNSPECIFIED,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotVersion, gotState := draAPI(tc.discovery)
			if gotVersion != tc.version || gotState != tc.state {
				t.Errorf("draAPI = (%q, %v), want (%q, %v)", gotVersion, gotState, tc.version, tc.state)
			}
		})
	}
}

// TestKubernetesVersionComesFromTheAPIServer covers the half podResources needs
// independently of Argo: pod-level resources want a gate that is only on by
// default from 1.34.
func TestKubernetesVersionComesFromTheAPIServer(t *testing.T) {
	if got := kubernetesVersion(fakeDiscovery{info: &version.Info{GitVersion: "v1.34.1"}}); got != "v1.34.1" {
		t.Errorf("kubernetesVersion = %q, want v1.34.1", got)
	}
	if got := kubernetesVersion(fakeDiscovery{err: errors.New("forbidden")}); got != "" {
		t.Errorf("failed discovery = %q, want empty", got)
	}
	if got := kubernetesVersion(nil); got != "" {
		t.Errorf("nil discovery = %q, want empty", got)
	}
}
