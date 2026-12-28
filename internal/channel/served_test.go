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
	"testing"

	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/features"
)

// TestServedInstancesReportsTraceURLTemplate covers the heartbeat carrying the
// operator's trace deep-link template, which is the only way dagweave learns it:
// nothing else in the protocol describes the operator's OTel backend.
func TestServedInstancesReportsTraceURLTemplate(t *testing.T) {
	const tmpl = "https://jaeger.example.test/search?service=argo&tags=%7B%22node_id%22%3A%22{nodeId}%22%7D"

	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	traced := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "traced", Namespace: "argo"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:   "inst-traced",
			Namespaces:       []string{"argo"},
			TraceURLTemplate: tmpl,
		},
	}
	untraced := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "untraced", Namespace: "argo-b"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "inst-untraced",
			Namespaces:     []string{"argo-b"},
		},
	}
	r := &Runner{Client: fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(traced, untraced).Build()}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	byID := map[string]string{}
	for _, si := range got {
		byID[si.GetArgoInstanceId()] = si.GetTraceUrlTemplate()
	}
	if byID["inst-traced"] != tmpl {
		t.Errorf("traced instance reported template %q, want %q", byID["inst-traced"], tmpl)
	}
	if byID["inst-untraced"] != "" {
		t.Errorf("untraced instance reported template %q, want empty", byID["inst-untraced"])
	}
}

// The heartbeat carries the toggles the connector will enforce for an instance, so
// dagweave can say a feature is off before a run runs into it. Every feature the
// connector knows is sent with an explicit value: dagweave reads a name it did not
// receive as "not reported", so an off feature has to arrive as one it did.
func TestServedInstancesReportsFeatureToggles(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "logs-off", Namespace: "argo"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "inst-logs-off",
			Namespaces:     []string{"argo"},
			Features: connectorv1alpha1.FeatureToggles{
				Submit: true, Status: true, Logs: false, Artifacts: true,
			},
		},
	}
	r := &Runner{Client: fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(conn).Build()}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("served instances = %d, want 1", len(got))
	}
	reported := map[string]bool{}
	for _, f := range got[0].GetFeatures() {
		reported[f.GetName()] = f.GetEnabled()
	}
	// Every feature the connector knows, so silence about one is never ambiguous.
	if len(reported) != len(features.All)+4 {
		t.Fatalf("reported %d features %v, want all %d plus adoptedRunLogs, podEvents, archive and podLogs", len(reported), reported, len(features.All))
	}
	for _, name := range []string{podEventsFeature, archiveFeature, podLogsFeature} {
		if enabled, ok := reported[name]; !ok || enabled {
			t.Errorf("%s reported as %v (present %v), want an explicit false with no reader and no argo-server URL", name, enabled, ok)
		}
	}
	if enabled, ok := reported[adoptedRunLogsFeature]; !ok || enabled {
		t.Errorf("adoptedRunLogs reported as %v (present %v), want an explicit false when the chart did not say", enabled, ok)
	}
	for _, f := range features.All {
		if _, ok := reported[string(f)]; !ok {
			t.Errorf("feature %q missing from the report", f)
		}
	}
	if enabled, ok := reported[string(features.Logs)]; !ok || enabled {
		t.Errorf("logs reported as %v (present %v), want an explicit false", enabled, ok)
	}
	if !reported[string(features.Submit)] {
		t.Error("submit reported off, want on")
	}
	// The names are the chart's values.yaml keys, which is what the UI quotes back.
	if !reported[string(features.Artifacts)] || reported[string(features.RunIdentity)] {
		t.Errorf("toggles did not survive the trip: %v", reported)
	}
}

// podEvents needs the status grant and a reader; archive needs the status grant and an argo-server URL.
func TestServedInstancesReportPodEventsAndArchive(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	mk := func(status bool) *connectorv1alpha1.ArgoConnection {
		return &connectorv1alpha1.ArgoConnection{
			ObjectMeta: metav1.ObjectMeta{Name: "c", Namespace: "argo"},
			Spec: connectorv1alpha1.ArgoConnectionSpec{
				ArgoInstanceID: "i", Namespaces: []string{"argo"},
				Features: connectorv1alpha1.FeatureToggles{Status: status},
			},
		}
	}
	for _, status := range []bool{true, false} {
		c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(mk(status)).Build()
		r := &Runner{Client: c, Reader: c, Archive: &fakeArchive{}}
		got, err := r.servedInstances(context.Background())
		if err != nil {
			t.Fatalf("servedInstances: %v", err)
		}
		for _, f := range got[0].GetFeatures() {
			if (f.GetName() == podEventsFeature || f.GetName() == archiveFeature) && f.GetEnabled() != status {
				t.Errorf("status=%v: %s reported as %v", status, f.GetName(), f.GetEnabled())
			}
		}
	}
}

// dagweave reads a missing adoptedRunLogs as an older chart, so every instance carries it.
func TestServedInstancesReportAdoptedRunLogs(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	a := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "a", Namespace: "argo"},
		Spec:       connectorv1alpha1.ArgoConnectionSpec{ArgoInstanceID: "inst-a", Namespaces: []string{"argo"}},
	}
	b := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "argo"},
		Spec:       connectorv1alpha1.ArgoConnectionSpec{ArgoInstanceID: "inst-b", Namespaces: []string{"team-a"}},
	}
	r := &Runner{
		Client:         fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(a, b).Build(),
		AdoptedRunLogs: true,
	}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("served instances = %d, want 2", len(got))
	}
	for _, si := range got {
		on := false
		for _, f := range si.GetFeatures() {
			on = on || (f.GetName() == adoptedRunLogsFeature && f.GetEnabled())
		}
		if !on {
			t.Errorf("instance %s did not report adoptedRunLogs on: %v", si.GetArgoInstanceId(), si.GetFeatures())
		}
	}
}

// The named trace backend is the operator's whole configuration for run links:
// dagweave writes the query from it, so a root that arrives without the name of
// the UI buys nothing. All three fields have to survive the trip.
func TestServedInstancesReportsTraceBackend(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	jaeger := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "jaeger", Namespace: "argo"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:  "inst-jaeger",
			Namespaces:      []string{"argo"},
			TraceBackend:    traceBackendJaeger,
			TraceBackendURL: "https://jaeger.example.test",
		},
	}
	tempo := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "tempo", Namespace: "argo-b"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:         "inst-tempo",
			Namespaces:             []string{"argo-b"},
			TraceBackend:           traceBackendTempo,
			TraceBackendURL:        "https://grafana.example.test",
			TraceBackendDatasource: "tempo-prod",
		},
	}
	r := &Runner{Client: fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(jaeger, tempo).Build()}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	byID := map[string]*connectorv1.ServedInstance{}
	for _, si := range got {
		byID[si.GetArgoInstanceId()] = si
	}
	if b := byID["inst-jaeger"]; b.GetTraceBackend() != connectorv1.TraceBackend_TRACE_BACKEND_JAEGER ||
		b.GetTraceBackendUrl() != jaeger.Spec.TraceBackendURL {
		t.Errorf("jaeger reported backend %v root %q, want JAEGER and %q",
			b.GetTraceBackend(), b.GetTraceBackendUrl(), jaeger.Spec.TraceBackendURL)
	}
	if b := byID["inst-tempo"]; b.GetTraceBackend() != connectorv1.TraceBackend_TRACE_BACKEND_TEMPO ||
		b.GetTraceBackendUrl() != tempo.Spec.TraceBackendURL ||
		b.GetTraceBackendDatasource() != tempo.Spec.TraceBackendDatasource {
		t.Errorf("tempo reported backend %v root %q datasource %q, want TEMPO, %q and %q",
			b.GetTraceBackend(), b.GetTraceBackendUrl(), b.GetTraceBackendDatasource(),
			tempo.Spec.TraceBackendURL, tempo.Spec.TraceBackendDatasource)
	}
}

// A connection that names no backend is the default install, and it has to
// arrive as one. dagweave builds links from what it is sent, so a backend
// invented here would put a dead link on every run in a cluster nobody
// configured tracing for.
func TestServedInstancesWithoutTraceBackendReportsNone(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	plain := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "plain", Namespace: "argo"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "inst-plain",
			Namespaces:     []string{"argo"},
		},
	}
	r := &Runner{Client: fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(plain).Build()}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("served instances = %d, want 1", len(got))
	}
	if b := got[0].GetTraceBackend(); b != connectorv1.TraceBackend_TRACE_BACKEND_UNSPECIFIED {
		t.Errorf("backend = %v, want unspecified", b)
	}
	if root, ds := got[0].GetTraceBackendUrl(), got[0].GetTraceBackendDatasource(); root != "" || ds != "" {
		t.Errorf("root = %q datasource = %q, want both empty", root, ds)
	}
}

// Tempo needs a Grafana datasource uid, and an operator who left it out still
// gets reported as having named Tempo. dagweave declines to link a Tempo with no
// datasource, and it can only decline over something it was told about: blank
// the backend here and the connection looks like one with no tracing set up.
func TestServedInstancesReportsTempoWithoutDatasource(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "tempo-nods", Namespace: "argo"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:  "inst-tempo-nods",
			Namespaces:      []string{"argo"},
			TraceBackend:    traceBackendTempo,
			TraceBackendURL: "https://grafana.example.test",
		},
	}
	r := &Runner{Client: fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(conn).Build()}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	if b := got[0].GetTraceBackend(); b != connectorv1.TraceBackend_TRACE_BACKEND_TEMPO {
		t.Errorf("backend = %v, want TEMPO reported as configured", b)
	}
	if ds := got[0].GetTraceBackendDatasource(); ds != "" {
		t.Errorf("datasource = %q, want the empty one the operator left", ds)
	}
	// No template is written here either: the connector reports, dagweave links.
	if tmpl := got[0].GetTraceUrlTemplate(); tmpl != "" {
		t.Errorf("trace template = %q, want the connector to derive none", tmpl)
	}
}

// podListCounter answers pod lists off an inner Reader and counts them, so a test
// can say the heartbeat did not ask rather than only that it learned nothing. Pod
// lists only: tracingState reads workflows through this same Reader.
type podListCounter struct {
	client.Reader
	podLists int
}

func (c *podListCounter) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		c.podLists++
	}
	return c.Reader.List(ctx, list, opts...)
}

// TestVersionScanDoesNotAskWhenStatusIsOff ties the heartbeat's Argo version scan
// to the feature that grants what it reads. Both routes go through core pods, and
// the chart installs that rule only under features.status, so leaving the scan
// ungated has the connector issuing a list it will be refused, once per connection
// per beat, for as long as the install runs.
//
// The two rows are one cluster and one pod with only the toggle moved, so the half
// that asserts nothing was asked is asserted against a fixture that hands over
// v4.1.0 the moment the flag flips. A scan with nothing to find would pass it for
// the wrong reason.
func TestVersionScanDoesNotAskWhenStatusIsOff(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	for _, tc := range []struct {
		name    string
		status  bool
		version string
		source  string
		asks    bool
	}{
		{"status on", true, "v4.1.0", versionSourceImageTag, true},
		{"status off", false, "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := &connectorv1alpha1.ArgoConnection{
				ObjectMeta: metav1.ObjectMeta{Name: "argo", Namespace: "argo"},
				Spec: connectorv1alpha1.ArgoConnectionSpec{
					ArgoInstanceID: "inst-argo",
					Namespaces:     []string{"argo"},
					// Every other feature on, so status is the only thing that can answer for it.
					Features: connectorv1alpha1.FeatureToggles{
						Submit: true, Logs: true, Artifacts: true, Status: tc.status,
					},
				},
			}
			pods := &podListCounter{Reader: fakeclient.NewClientBuilder().
				WithObjects(legacyWorkflowPod("argo", "score-daily-abc", "v4.1.0")).Build()}
			r := &Runner{
				Client:       fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(conn).Build(),
				Reader:       pods,
				ScrapeClient: metricsScrapeClient(),
			}

			got, err := r.servedInstances(context.Background())
			if err != nil {
				t.Fatalf("servedInstances: %v", err)
			}
			if len(got) != 1 {
				t.Fatalf("served instances = %d, want 1", len(got))
			}
			if v, s := got[0].GetArgoVersion(), got[0].GetArgoVersionSource(); v != tc.version || s != tc.source {
				t.Errorf("heartbeat reported (%q, %q), want (%q, %q)", v, s, tc.version, tc.source)
			}
			switch {
			case tc.asks && pods.podLists == 0:
				t.Error("the heartbeat listed no pods with status on, so this fixture never scans " +
					"and the status-off row below is asserting against a version nobody could find")
			case !tc.asks && pods.podLists > 0:
				t.Errorf("the heartbeat issued %d pod list(s) for a connection with status off; the "+
					"chart grants core pods only under features.status, so each one is a Forbidden "+
					"in the customer's cluster on every beat", pods.podLists)
			}
		})
	}
}

// TestVersionScanIsReusedBetweenBeats holds the heartbeat to one version scan
// per connection per scanTTL. Scanning on every beat would cost the API
// server a pod list per connection every 30 seconds for an answer that changes
// only with an Argo upgrade. A changed spec is scanned again straight away.
func TestVersionScanIsReusedBetweenBeats(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo", Namespace: "argo", Generation: 1},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "inst-argo",
			Namespaces:     []string{"argo"},
			Features:       connectorv1alpha1.FeatureToggles{Status: true},
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(conn).Build()
	pods := &podListCounter{Reader: fakeclient.NewClientBuilder().
		WithObjects(legacyWorkflowPod("argo", "score-daily-abc", "v4.1.0")).Build()}
	r := &Runner{Client: c, Reader: pods, ScrapeClient: metricsScrapeClient(), TargetNamespaces: []string{"argo"}}
	ctx := context.Background()

	beat := func(what string, wantLists bool) {
		t.Helper()
		before := pods.podLists
		got, err := r.servedInstances(ctx)
		if err != nil {
			t.Fatalf("%s: servedInstances: %v", what, err)
		}
		if v := got[0].GetArgoVersion(); v != "v4.1.0" {
			t.Errorf("%s: version %q, want v4.1.0 whether scanned or reused", what, v)
		}
		if listed := pods.podLists > before; listed != wantLists {
			t.Errorf("%s: listed pods = %v, want %v", what, listed, wantLists)
		}
	}
	beat("first beat", true)
	beat("second beat", false)

	var live connectorv1alpha1.ArgoConnection
	if err := c.Get(ctx, client.ObjectKeyFromObject(conn), &live); err != nil {
		t.Fatalf("get connection: %v", err)
	}
	live.Generation++
	live.Spec.TraceBackend = "tempo"
	if err := c.Update(ctx, &live); err != nil {
		t.Fatalf("update connection: %v", err)
	}
	beat("beat after a spec change", true)
	beat("beat after that", false)

	for k, s := range r.scans {
		s.at = s.at.Add(-scanTTL)
		r.scans[k] = s
	}
	beat("beat once the scan is scanTTL old", true)
}

// A connection serves every namespace in its list, so the heartbeat has to name
// each one: dagweave refuses a run in a namespace it was never told about.
func TestServedInstancesReportsEveryNamespace(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "two", Namespace: "argo"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:   "inst-two",
			Namespaces:       []string{"a", "b"},
			ArgoInstallScope: "cluster",
			TraceURLTemplate: "https://jaeger.example.test/{traceId}",
			TraceBackendURL:  "https://jaeger.example.test",
			TraceBackend:     traceBackendJaeger,
			Features:         connectorv1alpha1.FeatureToggles{Submit: true, Artifacts: true},
		},
	}
	r := &Runner{Client: fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(conn).Build()}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("served instances = %d, want 2", len(got))
	}
	if a, b := got[0].GetNamespace(), got[1].GetNamespace(); a != "a" || b != "b" {
		t.Errorf("namespaces = %q, %q, want a, b", a, b)
	}
	if id := got[0].GetArgoInstanceId(); id != "inst-two" {
		t.Errorf("instance id = %q, want inst-two", id)
	}
	levelled := proto.Clone(got[1]).(*connectorv1.ServedInstance)
	levelled.Namespace = got[0].GetNamespace()
	if !proto.Equal(got[0], levelled) {
		t.Errorf("entries differ in more than namespace:\n%v\n%v", got[0], got[1])
	}
}

func TestServedInstancesWithoutNamespacesReportsOneEmpty(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "none", Namespace: "argo"},
		Spec:       connectorv1alpha1.ArgoConnectionSpec{ArgoInstanceID: "inst-none"},
	}
	r := &Runner{Client: fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(conn).Build()}

	got, err := r.servedInstances(context.Background())
	if err != nil {
		t.Fatalf("servedInstances: %v", err)
	}
	if len(got) != 1 || got[0].GetNamespace() != "" || got[0].GetArgoInstanceId() != "inst-none" {
		t.Fatalf("served instances = %v, want one for inst-none with an empty namespace", got)
	}
}

// The version scan belongs to the connection, so a second namespace costs no
// further pod lists.
func TestServedInstancesScansOncePerConnection(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	beat := func(namespaces ...string) ([]*connectorv1.ServedInstance, int) {
		t.Helper()
		conn := &connectorv1alpha1.ArgoConnection{
			ObjectMeta: metav1.ObjectMeta{Name: "argo", Namespace: "argo"},
			Spec: connectorv1alpha1.ArgoConnectionSpec{
				ArgoInstanceID: "inst-argo",
				Namespaces:     namespaces,
				Features:       connectorv1alpha1.FeatureToggles{Status: true},
			},
		}
		pods := &podListCounter{Reader: fakeclient.NewClientBuilder().
			WithObjects(legacyWorkflowPod("a", "score-daily-abc", "v4.1.0")).Build()}
		r := &Runner{
			Client:       fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(conn).Build(),
			Reader:       pods,
			ScrapeClient: metricsScrapeClient(),
		}
		got, err := r.servedInstances(context.Background())
		if err != nil {
			t.Fatalf("servedInstances: %v", err)
		}
		return got, pods.podLists
	}

	_, oneLists := beat("a")
	got, twoLists := beat("a", "b")
	if oneLists == 0 || twoLists != oneLists {
		t.Errorf("pod lists = %d for two namespaces, %d for one, want equal and above zero", twoLists, oneLists)
	}
	if len(got) != 2 {
		t.Fatalf("served instances = %d, want 2", len(got))
	}
	for _, si := range got {
		if v := si.GetArgoVersion(); v != "v4.1.0" {
			t.Errorf("namespace %q: version %q, want v4.1.0", si.GetNamespace(), v)
		}
	}
}
