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

// Renders the chart and asserts how far the Vector source can reach. The pod
// label selector is an existence check anything can satisfy by wearing the
// label, so the namespace bound is what keeps a pod in someone else's namespace
// off this team's log bill. extra_namespace_label_selector is the name Vector
// 0.48.0 gives that option; it rejects the config outright if it is misspelled.
package chart

import (
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// vectorSource parses the sources.argo_pods block out of the rendered config.
// Reading the keys is the only way to assert that one of them is absent.
func vectorSource(t *testing.T, out, what string) map[string]any {
	t.Helper()

	var cfg struct {
		Sources map[string]map[string]any `json:"sources"`
	}
	if err := yaml.Unmarshal([]byte(vectorConfig(t, out, what)), &cfg); err != nil {
		t.Fatalf("the Vector config rendered by %s is not YAML: %v", what, err)
	}
	source, ok := cfg.Sources["argo_pods"]
	if !ok {
		t.Fatalf("the Vector config rendered by %s has no sources.argo_pods", what)
	}
	return source
}

const namespaceSelector = "extra_namespace_label_selector"

// Named namespaces bound the source to exactly those. The selector reads the
// label the API server stamps on every namespace itself, so no install has to
// go and label namespaces it does not own.
func TestTargetNamespacesBoundTheLogSource(t *testing.T) {
	out, stderr, err := renderOrRefusal(t,
		"--set", "features.logs=true",
		"--set", "targetNamespaces={argo,team-data}",
	)
	if err != nil {
		t.Fatalf("named namespaces must render: %v\n%s", err, stderr)
	}

	const want = "kubernetes.io/metadata.name in (argo,team-data)"
	got, _ := vectorSource(t, out, "named namespaces")[namespaceSelector].(string)
	if got != want {
		t.Errorf("%s = %q, want %q; a pod in any other namespace is tailed and counted against this tenant",
			namespaceSelector, got, want)
	}
}

// The order of the list is the order the operator wrote, and every entry is in
// the selector. A dropped name is a namespace whose logs stop arriving, which
// looks like a broken collector and not a values mistake.
func TestEveryTargetNamespaceReachesTheSelector(t *testing.T) {
	out, stderr, err := renderOrRefusal(t,
		"--set", "features.logs=true",
		"--set", "targetNamespaces={argo,team-data,team-ml}",
	)
	if err != nil {
		t.Fatalf("named namespaces must render: %v\n%s", err, stderr)
	}

	got, _ := vectorSource(t, out, "three namespaces")[namespaceSelector].(string)
	for _, ns := range []string{"argo", "team-data", "team-ml"} {
		if !strings.Contains(got, ns) {
			t.Errorf("%s = %q, missing %q", namespaceSelector, got, ns)
		}
	}
}

// An empty targetNamespaces reads every namespace, and renders no selector at
// all instead of one that matches nothing. That is the same reach the feature
// rules take in this mode, and features.ephemeralNamespaces depends on it: those
// namespaces do not exist when helm runs, so a list could never name them.
func TestEmptyTargetNamespacesLeaveTheLogSourceUnbounded(t *testing.T) {
	for _, tc := range []struct {
		name string
		sets []string
	}{
		{"the chart default", nil},
		{"ephemeral namespaces", []string{"--set", "features.ephemeralNamespaces=true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, stderr, err := renderOrRefusal(t, append([]string{"--set", "features.logs=true"}, tc.sets...)...)
			if err != nil {
				t.Fatalf("%s must render: %v\n%s", tc.name, err, stderr)
			}

			if got, found := vectorSource(t, out, tc.name)[namespaceSelector]; found {
				t.Errorf("%s = %v with no namespaces named; nothing bounds it, so it must not be written",
					namespaceSelector, got)
			}
		})
	}
}

// A namespace whose own features turn logs off is left out of the source, so
// its pods are never tailed.
func TestANamespaceWithLogsOffLeavesTheLogSource(t *testing.T) {
	out, stderr, err := renderOrRefusal(t, valuesFile(t, perNamespaceValues)...)
	if err != nil {
		t.Fatalf("per-namespace features must render: %v\n%s", err, stderr)
	}
	const want = "kubernetes.io/metadata.name in (argo)"
	if got, _ := vectorSource(t, out, "reporting with logs off")[namespaceSelector].(string); got != want {
		t.Errorf("%s = %q, want %q", namespaceSelector, got, want)
	}
}

// Vector is one DaemonSet, so a namespace cannot turn logs on under a chart that
// has them off. Rendering it would promise logs nothing ships.
func TestANamespaceCannotTurnLogsOnAlone(t *testing.T) {
	msg := renderErr(t, append(valuesFile(t, "targetNamespaces: [{name: argo, features: {logs: true}}]\n"),
		"--set", "features.logs=false")...)
	if !strings.Contains(msg, "features.logs is off") {
		t.Errorf("refusal does not name the conflict:\n%s", msg)
	}
}
