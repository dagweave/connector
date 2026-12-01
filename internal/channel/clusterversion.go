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
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/discovery"
	"sigs.k8s.io/controller-runtime/pkg/client"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

const (
	// executorImageRepo is the image Argo's controller gives the executor
	// containers of every pod it creates.
	executorImageRepo = "argoexec"

	// workflowLabel selects the pods Argo made, so a sample never picks up a pod
	// this connector did not cause.
	workflowLabel = "workflows.argoproj.io/workflow"

	// versionScanLimit caps one page of pod metadata per namespace. The tag is
	// the same on every pod the controller made, so the first hit answers it.
	versionScanLimit = 20

	// controllerAppName is what Argo names its controller, in both the label
	// value and the container name.
	controllerAppName = "workflow-controller"
)

// How the version was established, reported alongside it so dagweave can weigh
// the answer rather than treat every route as equally sure.
const (
	// versionSourceControllerMetric is the controller's own argo_workflows_version
	// metric: Argo stating its build, so it is believed over anything else.
	versionSourceControllerMetric = "controller-metric"

	// versionSourceImageTag is the argoexec image tag on a pod Argo built, only
	// as true as the operator's image tagging.
	versionSourceImageTag = "image-tag"

	// versionSourcePreMetric means a controller answered in full and served no
	// version metric. Argo has emitted that metric since v3.6.0, so the
	// controller is older than that. It carries a bound, not a version.
	versionSourcePreMetric = "pre-metric"
)

const (
	// controllerMetricsPortName is the name Argo's own manifests give the
	// controller's metrics port; 9090 is upstream's default when it is unnamed.
	controllerMetricsPortName    = "metrics"
	controllerMetricsPortDefault = 9090

	// controllerScrapeTimeout bounds one controller's scrape, and versionScanBudget
	// bounds every scrape on a heartbeat together. dagweave's online view keys on
	// heartbeat recency, so a cluster that black-holes the metrics port has to cost
	// a fixed slice of one beat however many connections and replicas it has.
	// Whatever the budget cuts short reports no version, the same as a controller
	// we could not reach.
	controllerScrapeTimeout = 2 * time.Second
	versionScanBudget       = 5 * time.Second

	// controllerMetricsLimit caps the body read. A busy controller's /metrics is
	// large, and a truncated read cannot support the pre-metric conclusion.
	controllerMetricsLimit = 8 << 20
)

// controllerSelectors find the workflow-controller pod. Argo's own manifests
// label it app=workflow-controller; argo-helm uses the standard component label.
var controllerSelectors = []client.MatchingLabels{
	{"app": controllerAppName},
	{"app.kubernetes.io/component": controllerAppName},
}

// semverTag matches the release tags Argo publishes. A digest pin, a floating
// tag or a mirror that renames the image all fail this and yield no verdict.
// A prerelease reads as its release core, so an rc
// of 4.1 compares as 4.1.
var semverTag = regexp.MustCompile(`^v\d+\.\d+\.\d+`)

// versionMetricLine pulls the build version out of the controller's version
// metric. The label is anchored to a brace or comma so go_version, which ends in
// the same characters, cannot be mistaken for it.
var versionMetricLine = regexp.MustCompile(`^argo_workflows_version\{.*[{,]version="([^"]*)"`)

// argoVersionFor reports the Argo Workflows version serving a namespace, and how
// it was established.
//
// The controller publishes its own build as the argo_workflows_version metric,
// on by default since v3.6.0, so that is asked first and believed over anything
// else. Reaching it costs a request to the controller pod's metrics port, which
// a locked-down cluster may refuse; when it does, the argoexec image tag on a
// pod Argo built answers instead, at the mercy of the operator's image tagging.
//
// An empty version is never "old". The one claim made without a number is the
// pre-metric verdict, and that is only reached after a controller answered in
// full and served no version metric.
//
// The pods grant behind both routes is the status feature's, so servedInstances
// asks only for a connection that has it on. An install with status off reports
// no version, and issues no list it would be refused to find that out.
//
// targetNamespaces is the connector's own served set, empty when it serves every
// namespace. It says which pod lists this install holds a grant for; see
// controllerPodsFor.
func argoVersionFor(ctx context.Context, r client.Reader, hc *http.Client, namespace string, targetNamespaces []string) (string, string) {
	if r == nil || namespace == "" {
		return "", ""
	}
	version, source := controllerMetricVersion(ctx, r, hc, namespace, targetNamespaces)
	if source == versionSourceControllerMetric {
		return version, source
	}
	if v := executorImageVersion(ctx, r, namespace); v != "" {
		return v, versionSourceImageTag
	}
	// Either the pre-metric bound or no verdict; neither carries a number.
	return "", source
}

// controllerMetricVersion scrapes the workflow-controller serving a namespace and
// reads its version metric. It returns the pre-metric source when a controller
// answered in full without that metric, and no source when none answered.
//
// A standby replica answers with an empty body, so Argo's own metrics being
// present is what marks this as the replica that would have carried a version.
func controllerMetricVersion(ctx context.Context, r client.Reader, hc *http.Client, namespace string, targetNamespaces []string) (string, string) {
	if hc == nil {
		return "", ""
	}
	pods := controllerPodsFor(ctx, r, namespace, targetNamespaces)
	for i := range pods {
		body, ok := scrapeMetrics(ctx, hc, &pods[i])
		if !ok {
			continue
		}
		if v := versionFromMetrics(body); v != "" {
			return v, versionSourceControllerMetric
		}
		if servesArgoMetrics(body) {
			return "", versionSourcePreMetric
		}
	}
	return "", ""
}

// controllerPodsFor finds the controller pods serving a namespace: the ones in
// that namespace for a namespaced install, otherwise the cluster's only
// controller. Controllers in several namespaces are ambiguous, and picking one
// would report a version for an install that is not this one, so that yields
// nothing and the image tag answers instead.
//
// The cluster-wide half of that only runs where the install granted it. A
// non-empty targetNamespaces means the chart wrote the pods rule as a Role in
// each named namespace and put nothing cluster-scoped in the manager
// ClusterRole, so asking anyway earns a Forbidden per selector per beat and
// never an answer. The version then comes from the argoexec image tag, which is
// namespaced and still readable.
func controllerPodsFor(ctx context.Context, r client.Reader, namespace string, targetNamespaces []string) []corev1.Pod {
	var cluster []corev1.Pod
	for _, sel := range controllerSelectors {
		var local corev1.PodList
		if err := r.List(ctx, &local, client.InNamespace(namespace), sel); err == nil {
			if found := dialablePods(local.Items); len(found) > 0 {
				return found
			}
		}
		if len(targetNamespaces) > 0 {
			continue
		}
		var all corev1.PodList
		if err := r.List(ctx, &all, sel); err == nil {
			// argo-helm sets both selectors, so stop at the first that matches.
			if found := dialablePods(all.Items); len(found) > 0 {
				cluster = found
				break
			}
		}
	}
	for _, pod := range cluster {
		if pod.Namespace != cluster[0].Namespace {
			return nil
		}
	}
	return cluster
}

// dialablePods keeps the pods that have an address to dial.
func dialablePods(pods []corev1.Pod) []corev1.Pod {
	out := make([]corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if pod.Status.PodIP != "" {
			out = append(out, pod)
		}
	}
	return out
}

// scrapeMetrics reads one controller's metrics endpoint. Argo serves that port
// with TLS by default under a certificate it regenerates on every start, so
// there is nothing to pin: https is tried without verification, then plaintext
// for an install that turned TLS off. A truncated body is refused, since a
// missing version metric would then be an artefact of the cap.
func scrapeMetrics(ctx context.Context, hc *http.Client, pod *corev1.Pod) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, controllerScrapeTimeout)
	defer cancel()
	addr := net.JoinHostPort(pod.Status.PodIP, strconv.Itoa(metricsPort(pod)))
	for _, scheme := range []string{"https", "http"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, scheme+"://"+addr+"/metrics", nil)
		if err != nil {
			continue
		}
		resp, err := hc.Do(req)
		if err != nil {
			continue
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, controllerMetricsLimit+1))
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || len(body) > controllerMetricsLimit {
			continue
		}
		return string(body), true
	}
	return "", false
}

// metricsPort reads the controller's metrics port off its own pod, so an install
// that moved it is still reachable.
func metricsPort(pod *corev1.Pod) int {
	for _, c := range pod.Spec.Containers {
		for _, p := range c.Ports {
			if p.Name == controllerMetricsPortName && p.ContainerPort > 0 {
				return int(p.ContainerPort)
			}
		}
	}
	return controllerMetricsPortDefault
}

// versionFromMetrics pulls the build version out of a Prometheus exposition body.
func versionFromMetrics(body string) string {
	for line := range strings.SplitSeq(body, "\n") {
		if m := versionMetricLine.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
			return m[1]
		}
	}
	return ""
}

// servesArgoMetrics reports whether a body carries Argo's own controller metrics,
// which is what separates a real controller from a standby's empty reply or from
// some other workload that happened to answer on the port.
func servesArgoMetrics(body string) bool {
	for line := range strings.SplitSeq(body, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "argo_workflows_") {
			return true
		}
	}
	return false
}

// executorImageVersion reads the Argo version off the argoexec image on a pod
// Argo built. An executor container carries it in every pod layout: init and
// wait in the legacy layout, supervisor in Argo 4.1's init-less layout. An
// init-less pod that runs no executor container at all still names the image on
// the argoexec-bin volume it mounts into main, so that is read too.
//
// An empty return is no verdict, never "old". Nothing has run in the namespace
// yet, or the operator mirrored or digest-pinned the executor image.
func executorImageVersion(ctx context.Context, r client.Reader, namespace string) string {
	var list corev1.PodList
	if err := r.List(ctx, &list,
		client.InNamespace(namespace),
		client.HasLabels{workflowLabel},
		client.Limit(versionScanLimit),
	); err != nil {
		return ""
	}
	for i := range list.Items {
		pod := &list.Items[i]
		containers := append(append([]corev1.Container{}, pod.Spec.InitContainers...), pod.Spec.Containers...)
		for _, c := range containers {
			if v := executorTag(c.Image); v != "" {
				return v
			}
		}
		for _, vol := range pod.Spec.Volumes {
			if vol.Image == nil {
				continue
			}
			if v := executorTag(vol.Image.Reference); v != "" {
				return v
			}
		}
	}
	return ""
}

// executorTag pulls a release tag off an argoexec image reference, ignoring the
// registry and any digest. Anything that is not a plain semver tag returns "".
func executorTag(image string) string {
	repo, tag, ok := strings.Cut(image, ":")
	if !ok || !strings.Contains(repo, executorImageRepo) {
		return ""
	}
	// A digest-pinned reference has no version to read.
	tag, _, _ = strings.Cut(tag, "@")
	// Normalised to the release core, so a variant suffix still compares cleanly.
	return semverTag.FindString(tag)
}

// metricsScrapeClient dials the controller's metrics port. Verification is off
// because Argo serves it under a self-signed certificate regenerated on every
// start, so there is nothing to trust; the reply is a version string, and no
// credential is sent to earn one.
func metricsScrapeClient() *http.Client {
	return &http.Client{
		Timeout: controllerScrapeTimeout,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // self-signed by design, read-only, no credentials sent
		},
	}
}

// clusterDiscovery is the slice of the discovery client the heartbeat reads:
// the API server's own version, and the group list behind resource.k8s.io.
// Both are open to any authenticated client under system:discovery, so neither
// costs a grant.
type clusterDiscovery interface {
	discovery.ServerVersionInterface
	discovery.ServerGroupsInterface
}

// kubernetesVersion asks the API server for its own version. podResources needs
// this independently of Argo: pod-level resources want the PodLevelResources
// gate, which is only on by default from 1.34.
func kubernetesVersion(d discovery.ServerVersionInterface) string {
	if d == nil {
		return ""
	}
	info, err := d.ServerVersion()
	if err != nil || info == nil {
		return ""
	}
	return info.GitVersion
}

// draAPIGroup is the API group a device claim lives in. The
// DynamicResourceAllocation gate is what registers it, so the group's presence
// answers for the gate, which nothing else reports.
const draAPIGroup = "resource.k8s.io"

// draAPI reports which version of resource.k8s.io the cluster serves, read off
// the same discovery client as the Kubernetes version and on the same beat.
//
// The state comes back beside the version because an empty version has to mean
// "not read". A call that failed and a group the server does not serve are
// different answers, and dagweave warns on only one of them.
//
// Where the server serves several versions it names a preferred one, and that
// is what gets reported: v1 wherever v1 is on.
func draAPI(d discovery.ServerGroupsInterface) (string, connectorv1.DraApiState) {
	if d == nil {
		return "", connectorv1.DraApiState_DRA_API_STATE_UNSPECIFIED
	}
	groups, err := d.ServerGroups()
	if err != nil || groups == nil {
		return "", connectorv1.DraApiState_DRA_API_STATE_UNSPECIFIED
	}
	for _, g := range groups.Groups {
		if g.Name != draAPIGroup {
			continue
		}
		if g.PreferredVersion.Version != "" {
			return g.PreferredVersion.Version, connectorv1.DraApiState_DRA_API_STATE_SERVED
		}
		if len(g.Versions) > 0 {
			return g.Versions[0].Version, connectorv1.DraApiState_DRA_API_STATE_SERVED
		}
	}
	return "", connectorv1.DraApiState_DRA_API_STATE_ABSENT
}
