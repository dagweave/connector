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

// Hosted logs for runs dagweave did not start: which pods Vector keeps, the
// labels dagweave reads them back by, and the hint the heartbeat carries.
package chart

import (
	"reflect"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// vectorTransform parses one transforms block out of the rendered Vector config.
func vectorTransform(t *testing.T, out, what, name string) map[string]any {
	t.Helper()

	var cfg struct {
		Transforms map[string]map[string]any `json:"transforms"`
	}
	if err := yaml.Unmarshal([]byte(vectorConfig(t, out, what)), &cfg); err != nil {
		t.Fatalf("the Vector config rendered by %s is not YAML: %v", what, err)
	}
	tr, ok := cfg.Transforms[name]
	if !ok {
		t.Fatalf("the Vector config rendered by %s has no transforms.%s", what, name)
	}
	return tr
}

func hostedRender(t *testing.T, what string, sets ...string) string {
	t.Helper()
	out, stderr, err := renderOrRefusal(t, append(append([]string{}, hostedValues...), sets...)...)
	if err != nil {
		t.Fatalf("%s must render: %v\n%s", what, err, stderr)
	}
	return out
}

// An adopted pod ships only from a namespace a rendered ArgoConnection serves; elsewhere no run exists to read it.
func TestHostedLogsKeepAdoptedPodsInServedNamespaces(t *testing.T) {
	out := hostedRender(t, "hosted mode serving two namespaces", "--set", "argoConnection.namespaces={argo,team-a}")

	got, _ := vectorTransform(t, out, "hosted mode", "dagweave_filter")["condition"].(string)
	const want = `.workflow != "" || (.argo_workflow != "" && includes(["argo","team-a"], .namespace))`
	if got != want {
		t.Errorf("dagweave_filter condition = %q, want %q", got, want)
	}
}

// A targetNamespaces entry with its own features gets its own ArgoConnection, so its adopted runs exist too.
func TestHostedLogsKeepAdoptedPodsInAPerNamespaceConnection(t *testing.T) {
	out := hostedRender(t, "a per-namespace connection", valuesFile(t, perNamespaceValues+`
  - name: batch
    features: {status: true, submit: false, logs: true}
`)...)

	got, _ := vectorTransform(t, out, "a per-namespace connection", "dagweave_filter")["condition"].(string)
	// reporting keeps logs off, so the source never tails it; listing it here costs nothing.
	if !strings.Contains(got, `includes(["argo","reporting","batch"], .namespace)`) {
		t.Errorf("dagweave_filter condition = %q, want argo, reporting and batch as the served namespaces", got)
	}
}

// With no ArgoConnection rendered the chart cannot know what is served, so only the source's bound applies.
func TestHostedLogsWithoutARenderedConnectionFollowTheSource(t *testing.T) {
	out := hostedRender(t, "no ArgoConnection", "--set", "argoConnection.create=false", "--set", "targetNamespaces={argo}")

	got, _ := vectorTransform(t, out, "no ArgoConnection", "dagweave_filter")["condition"].(string)
	if got != `.workflow != "" || .argo_workflow != ""` {
		t.Errorf("dagweave_filter condition = %q, want no namespace list of its own", got)
	}
	sel, _ := vectorSource(t, out, "no ArgoConnection")[namespaceSelector].(string)
	if sel != "kubernetes.io/metadata.name in (argo)" {
		t.Errorf("%s = %q; the source bound is what keeps adopted pods in argo now", namespaceSelector, sel)
	}
}

// A pod with only one of the two dagweave labels must not land in a run dagweave started.
func TestHostedRemapOnlyNamesARunForBothDagweaveLabels(t *testing.T) {
	out := hostedRender(t, "hosted mode")

	src, _ := vectorTransform(t, out, "hosted mode", "argo_meta")["source"].(string)
	for _, line := range []string{
		`owner = string(.kubernetes.pod_labels."dagweave.io/owner-id") ?? ""`,
		`.workflow = string(.kubernetes.pod_labels."dagweave.io/workflow-id") ?? ""`,
		`if owner == "" { .workflow = "" }`,
		`.argo_workflow = string(.kubernetes.pod_labels."workflows.argoproj.io/workflow") ?? ""`,
		`.namespace = .kubernetes.pod_namespace`,
	} {
		if !strings.Contains(src, line) {
			t.Errorf("argo_meta source lacks %q:\n%s", line, src)
		}
	}
}

// dagweave reads a dispatched run by workflow and an adopted one by argo_workflow and namespace.
func TestHostedStreamLabels(t *testing.T) {
	out := hostedRender(t, "hosted mode")

	labels, _ := vectorSink(t, out, "hosted mode")["labels"].(map[string]any)
	want := map[string]any{
		"workflow":      "{{ workflow }}",
		"argo_workflow": "{{ argo_workflow }}",
		"namespace":     "{{ namespace }}",
		"node":          "{{ node }}",
		"container":     "{{ container }}",
	}
	if !reflect.DeepEqual(labels, want) {
		t.Errorf("hosted stream labels = %v, want %v", labels, want)
	}
}

// Only hosted mode tells the manager that Vector ships adopted pods.
func TestAdoptedRunLogsHintFollowsHostedMode(t *testing.T) {
	has := func(sets []string) bool {
		for _, c := range pod(t, sets, "connector").Containers {
			for _, e := range c.Env {
				if e.Name == "ADOPTED_RUN_LOGS" {
					return e.Value == "true"
				}
			}
		}
		return false
	}
	if !has(hostedValues) {
		t.Error("hosted mode renders no ADOPTED_RUN_LOGS=true on the manager; dagweave would tell every reader to upgrade")
	}
	own := []string{"--set", "features.logs=true", "--set", "logs.sink.type=loki",
		"--set", "logs.sink.loki.endpoint=http://loki:3100"}
	if has(own) {
		t.Error("a user-owned Loki renders ADOPTED_RUN_LOGS; nothing reaches dagweave to read back")
	}
}

// logs.adoptedNamespaces stands in for the served namespaces when the chart
// renders no ArgoConnection, and does nothing otherwise.
func TestHostedLogsFollowAdoptedNamespacesWhenNoConnectionIsRendered(t *testing.T) {
	const named = "no ArgoConnection, adopted namespaces named"
	out := hostedRender(t, named, "--set", "argoConnection.create=false",
		"--set", "logs.adoptedNamespaces={team-a,team-b}")
	got, _ := vectorTransform(t, out, named, "dagweave_filter")["condition"].(string)
	const want = `.workflow != "" || (.argo_workflow != "" && includes(["team-a","team-b"], .namespace))`
	if got != want {
		t.Errorf("dagweave_filter condition = %q, want %q", got, want)
	}

	const rendered = "a rendered ArgoConnection and adopted namespaces"
	out = hostedRender(t, rendered, "--set", "argoConnection.namespaces={argo}",
		"--set", "logs.adoptedNamespaces={team-a}")
	got, _ = vectorTransform(t, out, rendered, "dagweave_filter")["condition"].(string)
	if !strings.Contains(got, `includes(["argo"], .namespace)`) || strings.Contains(got, "team-a") {
		t.Errorf("dagweave_filter condition = %q, want the ArgoConnection namespaces to win", got)
	}
}
