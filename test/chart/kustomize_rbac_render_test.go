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

// config/rbac cannot be feature-gated. controller-gen builds role.yaml from the
// +kubebuilder:rbac markers in the Go source and has no way to make a rule
// conditional on a Helm value, so the kustomize path installs every rule the code
// might ever need whatever is turned on. The chart gates each one, and the chart
// is what operators install; docs/security.md carries that decision.
//
// What is checkable is the bound underneath it: kustomize may install the chart's
// rules unconditionally, and it may not install a rule the chart would never
// grant at all. Without this, a marker added in Go widens the kustomize path and
// nothing notices. Rendering the chart and diffing rule by rule catches it by
// hand; this makes `make test` catch it.
package chart

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// grant is one verb on one resource at one scope, which is the unit RBAC actually
// answers questions in. Rules are collapsed to these because controller-gen groups
// resources that share a verb set and the chart does not, so the two files disagree
// on shape while granting exactly the same thing.
type grant struct {
	apiGroup string
	resource string
	verb     string
	cluster  bool
}

func (g grant) String() string {
	scope := "namespaced"
	if g.cluster {
		scope = "cluster-wide"
	}
	group := g.apiGroup
	if group == "" {
		group = "core"
	}
	return group + "/" + g.resource + " " + g.verb + " (" + scope + ")"
}

// grantsOf expands one rule set. resourceNames rules are dropped and not
// expanded: a rule pinned to a name grants strictly less than the same rule
// without one, and treating it as cover would let an unrestricted kustomize rule
// pass against a chart rule pinned to a single object.
func grantsOf(rules []rbacv1.PolicyRule, cluster bool, into map[grant]bool) {
	for _, rule := range rules {
		if len(rule.ResourceNames) > 0 {
			continue
		}
		for _, group := range rule.APIGroups {
			for _, resource := range rule.Resources {
				for _, verb := range rule.Verbs {
					into[grant{apiGroup: group, resource: resource, verb: verb, cluster: cluster}] = true
				}
			}
		}
	}
}

// chartGrants is everything the connector's own ServiceAccount can reach with
// every feature on and targetNamespaces empty, which is the widest install the
// chart can produce and therefore the ceiling role.yaml is measured against.
func chartGrants(t *testing.T) map[grant]bool {
	t.Helper()

	clusterRoles := map[string][]rbacv1.PolicyRule{}
	roles := map[string][]rbacv1.PolicyRule{}
	var bindings []binding

	sets := []string{
		"--set", "features.submit=true", "--set", "features.status=true",
		"--set", "features.logs=true", "--set", "features.artifacts=true",
		"--set", "features.artifactUploads=true", "--set", "features.sources=true",
		"--set", "features.clusterWorkflowTemplates=true",
		"--set", "features.ephemeralNamespaces=true",
		"--set", "selfUpdate.enabled=true",
	}
	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader([]byte(renderRaw(t, sets...))))
	for {
		var doc binding
		switch err := dec.Decode(&doc); {
		case err == io.EOF:
			out := map[grant]bool{}
			for _, b := range bindings {
				if !slices.ContainsFunc(b.Subjects, func(s rbacv1.Subject) bool {
					return s.Kind == "ServiceAccount" && s.Name == "connector"
				}) {
					continue
				}
				if b.RoleRef.Kind == "ClusterRole" {
					// A ClusterRole reached through a RoleBinding is a namespaced grant.
					grantsOf(clusterRoles[b.RoleRef.Name], b.Kind == "ClusterRoleBinding", out)
					continue
				}
				grantsOf(roles[b.Metadata.Namespace+"/"+b.RoleRef.Name], false, out)
			}
			return out
		case err != nil:
			t.Fatalf("decode the chart render: %v", err)
		}
		switch doc.Kind {
		case "ClusterRole":
			clusterRoles[doc.Metadata.Name] = doc.Rules
		case "Role":
			roles[doc.Metadata.Namespace+"/"+doc.Metadata.Name] = doc.Rules
		case "ClusterRoleBinding", "RoleBinding":
			bindings = append(bindings, doc)
		}
	}
}

// kustomizeGrants reads the generated manager role. Both of its documents reach
// the manager's ServiceAccount: role_binding.yaml is a ClusterRoleBinding onto the
// ClusterRole, namespaced_role_binding.yaml a RoleBinding onto the Role.
func kustomizeGrants(t *testing.T) map[grant]bool {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatalf("read config/rbac/role.yaml: %v", err)
	}

	out := map[grant]bool{}
	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader(raw))
	for {
		var doc binding
		switch err := dec.Decode(&doc); {
		case err == io.EOF:
			if len(out) == 0 {
				t.Fatal("config/rbac/role.yaml parsed to no grants at all, so this test proves nothing")
			}
			return out
		case err != nil:
			t.Fatalf("decode config/rbac/role.yaml: %v", err)
		}
		grantsOf(doc.Rules, doc.Kind == "ClusterRole", out)
	}
}

// TestKustomizeGrantsNothingTheChartWouldNot is the bound. Every rule generated
// into config/rbac has to be one the chart is willing to grant somewhere, so the
// kustomize path stays the chart's rules ungated and does not become a second,
// wider permission set nobody reviews. A marker added to the Go source for a
// capability the chart never exposes fails here.
//
// A namespaced kustomize grant is covered by a chart grant at either scope, since
// cluster-wide is the wider of the two. Namespace names are not compared:
// role.yaml writes connector-system because controller-gen needs a literal, and
// the chart writes .Release.Namespace, which is the same namespace under
// kustomize's own namespace setting.
func TestKustomizeGrantsNothingTheChartWouldNot(t *testing.T) {
	chart := chartGrants(t)

	var extra []string
	for g := range kustomizeGrants(t) {
		if chart[g] {
			continue
		}
		if !g.cluster && chart[grant{apiGroup: g.apiGroup, resource: g.resource, verb: g.verb, cluster: true}] {
			continue
		}
		extra = append(extra, g.String())
	}
	slices.Sort(extra)

	if len(extra) > 0 {
		t.Errorf("config/rbac/role.yaml grants %v, and no chart install grants that at that scope. "+
			"kustomize is allowed to install the chart's rules without the feature gates, and is not "+
			"allowed to hold a permission the chart would never hand out: fix the +kubebuilder:rbac "+
			"marker that produced it, or add the rule to the chart behind the feature that needs it",
			strings.Join(extra, ", "))
	}
}

// TestChartGatesWhatKustomizeCannot is the gap itself, asserted as a property
// and not written down as a list. Turning every feature off has to strip the
// chart back past what role.yaml holds, because that gap is why the chart is the
// documented install path and config/rbac is a scaffold. If it ever stopped being
// true, the chart would have picked up an ungated rule.
func TestChartGatesWhatKustomizeCannot(t *testing.T) {
	off := []string{
		"--set", "features.submit=false", "--set", "features.status=false",
		"--set", "features.logs=false", "--set", "features.artifacts=false",
		"--set", "features.artifactUploads=false", "--set", "features.sources=false",
		"--set", "selfUpdate.enabled=false",
	}

	stripped := map[grant]bool{}
	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader([]byte(renderRaw(t, off...))))
	for {
		var doc binding
		if err := dec.Decode(&doc); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("decode the features-off render: %v", err)
		}
		if doc.Kind == "ClusterRole" || doc.Kind == "Role" {
			grantsOf(doc.Rules, doc.Kind == "ClusterRole", stripped)
		}
	}

	var kept []string
	for _, g := range []grant{
		{apiGroup: "", resource: "secrets", verb: "get", cluster: true},
		{apiGroup: "", resource: "configmaps", verb: "list", cluster: true},
		{apiGroup: "", resource: "pods", verb: "list", cluster: true},
		{apiGroup: "argoproj.io", resource: "workflows", verb: "create", cluster: true},
		{apiGroup: "metrics.k8s.io", resource: "pods", verb: "get", cluster: true},
	} {
		if stripped[g] {
			kept = append(kept, g.String())
		}
	}

	if len(kept) > 0 {
		t.Errorf("with every feature off the chart still grants %v. Those are the rules config/rbac "+
			"holds unconditionally because controller-gen cannot gate them, and the chart gating them "+
			"is the reason that is tolerable", strings.Join(kept, ", "))
	}
}
