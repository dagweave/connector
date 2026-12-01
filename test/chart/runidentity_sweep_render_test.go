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

// The run-identity sweep lists ServiceAccounts, and the chart never binds this
// connector cluster-wide. That makes the sweep's scope a property of the chart
// and not of the Go code: the flag has to name the namespaces the RoleBindings
// landed in, and no configuration may ever grant the list wider.
package chart

import (
	"bytes"
	"io"
	"slices"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// binding is the part of a rendered RoleBinding or ClusterRoleBinding read here.
type binding struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	RoleRef  rbacv1.RoleRef   `json:"roleRef"`
	Subjects []rbacv1.Subject `json:"subjects"`
	Rules    []rbacv1.PolicyRule
}

// runIdentityValues turns the feature on with one template on the menu.
var runIdentityValues = []string{
	"--set", "features.runIdentity=true",
	"--set", "runIdentity.templates[0].id=read-cm",
	"--set", "runIdentity.templates[0].label=Read a ConfigMap",
	"--set", "runIdentity.templates[0].rules[0].apiGroups[0]=",
	"--set", "runIdentity.templates[0].rules[0].resources[0]=configmaps",
	"--set", "runIdentity.templates[0].rules[0].verbs[0]=get",
}

// withMenu is runIdentityValues plus the sets a shape adds to it.
func withMenu(sets ...string) []string {
	return append(slices.Clone(runIdentityValues), sets...)
}

// listsServiceAccounts reports whether any rule covers a core serviceaccounts list.
func listsServiceAccounts(rules []rbacv1.PolicyRule) bool {
	for _, rule := range rules {
		if !slices.Contains(rule.APIGroups, "") || !slices.Contains(rule.Resources, "serviceaccounts") {
			continue
		}
		if slices.Contains(rule.Verbs, "list") || slices.Contains(rule.Verbs, "*") {
			return true
		}
	}
	return false
}

// serviceAccountListScopes resolves every binding that reaches the connector's
// ServiceAccount and returns the scope of each one that can list ServiceAccounts.
// A ClusterRoleBinding comes back as the empty string, which is cluster scope.
func serviceAccountListScopes(t *testing.T, sets ...string) []string {
	t.Helper()

	clusterRoles := map[string][]rbacv1.PolicyRule{}
	roles := map[string][]rbacv1.PolicyRule{}
	var bindings []binding

	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader([]byte(renderRaw(t, sets...))))
	for {
		var doc binding
		switch err := dec.Decode(&doc); {
		case err == io.EOF:
			return scopesOf(bindings, clusterRoles, roles)
		case err != nil:
			t.Fatalf("decode the render of %s: %v", strings.Join(sets, " "), err)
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

// scopesOf is the resolution half, split out so the decode loop stays readable.
func scopesOf(bindings []binding, clusterRoles, roles map[string][]rbacv1.PolicyRule) []string {
	var scopes []string
	for _, b := range bindings {
		if !slices.ContainsFunc(b.Subjects, func(s rbacv1.Subject) bool {
			return s.Kind == "ServiceAccount" && s.Name == "connector"
		}) {
			continue
		}
		rules := roles[b.Metadata.Namespace+"/"+b.RoleRef.Name]
		if b.RoleRef.Kind == "ClusterRole" {
			rules = clusterRoles[b.RoleRef.Name]
		}
		if !listsServiceAccounts(rules) {
			continue
		}
		if b.Kind == "ClusterRoleBinding" {
			scopes = append(scopes, "")
			continue
		}
		scopes = append(scopes, b.Metadata.Namespace)
	}
	slices.Sort(scopes)
	return scopes
}

// TestNoConfigurationListsServiceAccountsClusterWide is the premise the sweep's
// bound now rests on. The chart offers no ClusterRoleBinding for run identity on
// purpose, so an unbounded ServiceAccount list is Forbidden on every install
// this chart can produce, not merely on the default one.
func TestNoConfigurationListsServiceAccountsClusterWide(t *testing.T) {
	everyFeature := []string{
		"--set", "features.submit=true", "--set", "features.status=true",
		"--set", "features.logs=true", "--set", "features.artifacts=true",
		"--set", "features.sources=true", "--set", "features.clusterWorkflowTemplates=true",
		"--set", "features.ephemeralNamespaces=true",
	}
	shapes := map[string][]string{
		"default":              nil,
		"every feature":        everyFeature,
		"runIdentity, no menu": {"--set", "features.runIdentity=true"},
		"one namespace":        withMenu("--set", "runIdentity.namespaces={argo}"),
		"three namespaces":     withMenu("--set", "runIdentity.namespaces={argo,ci,team-a}"),
		"plus targetNamespaces": withMenu(
			"--set", "runIdentity.namespaces={argo}",
			"--set", "targetNamespaces={argo}",
		),
		"plus ephemeral": withMenu(
			"--set", "runIdentity.namespaces={argo}",
			"--set", "features.ephemeralNamespaces=true",
		),
		"byo service account": withMenu(
			"--set", "runIdentity.namespaces={argo}",
			"--set", "serviceAccount.create=false",
			"--set", "serviceAccount.name=connector",
		),
		"every feature plus menu": withMenu(
			append(slices.Clone(everyFeature), "--set", "runIdentity.namespaces={argo}")...,
		),
	}

	for name, sets := range shapes {
		t.Run(name, func(t *testing.T) {
			for _, scope := range serviceAccountListScopes(t, sets...) {
				if scope == "" {
					t.Error("a ClusterRoleBinding grants the connector list on serviceaccounts cluster-wide. " +
						"The sweep's namespace bound exists because no configuration did that, and this one does")
				}
			}
		})
	}
}

// TestSweepFlagNamesExactlyTheBoundNamespaces is the other half. The flag has to
// agree with the RoleBindings the same render produced, since a namespace on one
// side and not the other is either a Forbidden list or an orphan nobody reaps.
func TestSweepFlagNamesExactlyTheBoundNamespaces(t *testing.T) {
	for _, want := range [][]string{{"argo"}, {"argo", "ci", "team-a"}} {
		t.Run(strings.Join(want, ","), func(t *testing.T) {
			sets := append(slices.Clone(runIdentityValues),
				"--set", "runIdentity.namespaces={"+strings.Join(want, ",")+"}")

			flag := "--run-identity-namespaces=" + strings.Join(want, ",")
			if out := renderRaw(t, sets...); !strings.Contains(out, flag) {
				t.Errorf("the render does not pass %s, so the sweep does not know where it may look", flag)
			}
			if got := serviceAccountListScopes(t, sets...); !slices.Equal(got, want) {
				t.Errorf("RoleBindings landed in %v but the flag names %v; one of those namespaces is "+
					"either a Forbidden list or an orphan nobody reaps", got, want)
			}
		})
	}
}

// TestStockInstallPassesNoSweepFlag keeps the pass off where nothing granted it.
// runIdentity.namespaces alone installs no RoleBinding, so it must not turn the
// sweep on either: the whole RBAC block hangs off the template menu.
func TestStockInstallPassesNoSweepFlag(t *testing.T) {
	shapes := map[string][]string{
		"default":                nil,
		"feature on, menu empty": {"--set", "features.runIdentity=true"},
		"namespaces, menu empty": {"--set", "runIdentity.namespaces={argo}"},
	}

	for name, sets := range shapes {
		t.Run(name, func(t *testing.T) {
			if strings.Contains(renderRaw(t, sets...), "--run-identity-namespaces") {
				t.Error("the manager is told to sweep namespaces this install granted it nothing in, " +
					"so every pass would be Forbidden")
			}
		})
	}
}
