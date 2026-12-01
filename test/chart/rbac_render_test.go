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

// Renders the chart and asserts which feature each RBAC rule hangs off. A
// rule-to-feature map is a promise to the operator installing this, and the
// only thing that can check it is a render: the templates carry no types and
// the Go RBAC markers are one flat role with no conditions in them.
package chart

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// chartDir is this package's path to the chart; go test runs in the package dir.
const chartDir = "../../charts/connector"

// The values the chart's own guards demand before it will render at all. The tag
// is one of them from 0.6.0: a checkout carries no appVersion, so nothing names a
// build unless the caller does. See image_render_test.go.
var requiredValues = []string{
	"--set", "connectorConfig.dagweaveEndpoint=https://api.dagweave.example",
	"--set-string", "enrollment.token=example-token",
	"--set", "image.tag=v0.0.0-test",
	// Named, because helm run inside a pod takes the pod's namespace instead of this one.
	"--namespace", releaseNamespace,
}

// releaseNamespace is what these tests mean by "the release namespace", and it is
// helm's own default so a laptop rendered here before anyone passed the flag.
const releaseNamespace = "default"

// helmEnv is this process's environment with every route to an apiserver taken
// out: the two variables client-go reads to decide it is inside a cluster, and
// the kubeconfig it reads everywhere else. These tests render a chart and must
// not reach a cluster, which a pod and a developer's current context both offer
// whether asked or not: under helm 3 `helm install --dry-run=client` still
// checks the cluster for a conflicting object, so the answer depends on which
// context was last selected. os.DevNull is a readable empty kubeconfig, so a helm
// that wants a cluster is refused and not pointed at a real one.
func helmEnv() []string {
	out := []string{"KUBECONFIG=" + os.DevNull}
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "KUBERNETES_SERVICE_HOST=") || strings.HasPrefix(kv, "KUBERNETES_SERVICE_PORT") {
			continue
		}
		if strings.HasPrefix(kv, "KUBECONFIG=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}

// role is the part of a rendered ClusterRole or Role these tests read.
type role struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Rules []rbacv1.PolicyRule `json:"rules"`
}

// render runs helm template and returns every ClusterRole and Role in it.
//
// A missing helm is a failure and not a skip, the same way the source and
// contract suites treat a missing docker or a missing dagweave: a skip here
// reports a pass for a rule-to-feature map nothing looked at.
func render(t *testing.T, sets ...string) []role {
	t.Helper()

	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	if _, err := exec.LookPath(helm); err != nil {
		t.Fatalf("helm is not on PATH (%v); the nix devshell provides it, or set HELM", err)
	}

	args := append([]string{"template", "connector", chartDir}, requiredValues...)
	args = append(args, sets...)
	cmd := exec.Command(helm, args...) //nolint:gosec // G204: args are this file's own literals
	cmd.Env = helmEnv()
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			stderr = exitErr.Stderr
		}
		t.Fatalf("helm template %s: %v\n%s", strings.Join(sets, " "), err, stderr)
	}

	var roles []role
	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader(out))
	for {
		var doc role
		switch err := dec.Decode(&doc); {
		case err == io.EOF:
			return roles
		case err != nil:
			t.Fatalf("decode the render of %s: %v", strings.Join(sets, " "), err)
		}
		if doc.Kind == "ClusterRole" || doc.Kind == "Role" {
			roles = append(roles, doc)
		}
	}
}

// readsCorePods reports whether the named role reads core pods. A delete grant is
// not a read: submit holds one for retrying a run, and only status reads. Not
// finding the role at all is a failure and not a false: every "no such grant"
// assertion below would otherwise pass on a render that produced nothing.
func readsCorePods(t *testing.T, roles []role, name string) bool {
	t.Helper()
	for _, r := range roles {
		if r.Metadata.Name != name {
			continue
		}
		for _, rule := range r.Rules {
			reads := slices.Contains(rule.Verbs, "get") || slices.Contains(rule.Verbs, "list") ||
				slices.Contains(rule.Verbs, "watch")
			if slices.Contains(rule.APIGroups, "") && slices.Contains(rule.Resources, "pods") && reads {
				return true
			}
		}
		return false
	}
	names := make([]string, 0, len(roles))
	for _, r := range roles {
		names = append(names, r.Metadata.Name)
	}
	t.Fatalf("no role named %q in the render; found %v", name, names)
	return false
}

// crdRuleVerbs returns the verbs the named role grants over one of the
// connector's own CRD resources, sorted. Resources match by exact name, so a
// /status rule never stands in for the spec rule the caller asked for.
func crdRuleVerbs(t *testing.T, roles []role, name, resource string) []string {
	t.Helper()
	for _, r := range roles {
		if r.Metadata.Name != name {
			continue
		}
		for _, rule := range r.Rules {
			if slices.Contains(rule.APIGroups, "connector.dagweave.com") && slices.Contains(rule.Resources, resource) {
				verbs := slices.Clone(rule.Verbs)
				slices.Sort(verbs)
				return verbs
			}
		}
		t.Fatalf("role %q grants nothing over %q", name, resource)
	}
	names := make([]string, 0, len(roles))
	for _, r := range roles {
		names = append(names, r.Metadata.Name)
	}
	t.Fatalf("no role named %q in the render; found %v", name, names)
	return nil
}

// TestOwnCRDGrantIsReadOnly holds the manager to get, list and watch on its own
// two CRDs. No feature flag gates this rule, which is why the shapes below are
// worth rendering: nothing in values.yaml moves it, so the four write verbs
// cannot creep back in behind targetNamespaces or features.status. The /status
// rule is checked in the same pass, because a render that produced no rules at
// all would otherwise read as a pass.
func TestOwnCRDGrantIsReadOnly(t *testing.T) {
	shapes := map[string][]string{
		"default":          nil,
		"targetNamespaces": {"--set", "targetNamespaces={argo}"},
		"status=false":     {"--set", "features.status=false"},
	}
	readOnly := []string{"get", "list", "watch"}

	for name, sets := range shapes {
		t.Run(name, func(t *testing.T) {
			roles := render(t, sets...)
			for _, resource := range []string{"argoconnections", "connectorconfigs"} {
				if got := crdRuleVerbs(t, roles, "connector-manager", resource); !slices.Equal(got, readOnly) {
					t.Errorf("%s verbs = %v, want %v; a write on the spec lets a connection widen its own features, "+
						"which internal/executor refuses to apply", resource, got, readOnly)
				}
			}
			for _, resource := range []string{"argoconnections/status", "connectorconfigs/status"} {
				got := crdRuleVerbs(t, roles, "connector-manager", resource)
				if !slices.Contains(got, "update") || !slices.Contains(got, "patch") {
					t.Errorf("%s verbs = %v, want update and patch; the controllers and the channel Runner "+
						"write every field they own through this subresource", resource, got)
				}
			}
		})
	}
}

// secretRule returns the rule the named role grants over core secrets.
func secretRule(t *testing.T, roles []role, name string) rbacv1.PolicyRule {
	t.Helper()
	for _, r := range roles {
		if r.Metadata.Name != name {
			continue
		}
		for _, rule := range r.Rules {
			if slices.Contains(rule.APIGroups, "") && slices.Contains(rule.Resources, "secrets") {
				return rule
			}
		}
		t.Fatalf("role %q grants nothing over core secrets", name)
	}
	names := make([]string, 0, len(roles))
	for _, r := range roles {
		names = append(names, r.Metadata.Name)
	}
	t.Fatalf("no role named %q in the render; found %v", name, names)
	return rbacv1.PolicyRule{}
}

// enrollmentRules splits the enrollment Role's Secret rules into the one pinned to name and the rest.
func enrollmentRules(t *testing.T, roles []role, name string) (pinned rbacv1.PolicyRule, unpinned []rbacv1.PolicyRule) {
	t.Helper()
	r, ok := findRole(roles, "connector-enrollment")
	if !ok {
		t.Fatal("no connector-enrollment Role in the render")
	}
	found := false
	for _, rule := range r.Rules {
		if !slices.Contains(rule.Resources, "secrets") {
			continue
		}
		switch {
		case len(rule.ResourceNames) == 0:
			unpinned = append(unpinned, rule)
		case slices.Equal(rule.ResourceNames, []string{name}):
			pinned, found = rule, true
		}
	}
	if !found {
		t.Fatalf("connector-enrollment has no Secret rule pinned to %q", name)
	}
	return pinned, unpinned
}

// The token Secret is read-only; the identity Secret gets get and update by name; create alone goes unpinned.
func TestEnrollmentSecretGrantIsPinnedToOneSecret(t *testing.T) {
	shapes := map[string]struct {
		sets []string
		want string
	}{
		"default":          {nil, "connector-enrollment"},
		"secretName":       {[]string{"--set", "enrollment.secretName=byo-enrollment"}, "byo-enrollment"},
		"create=false":     {[]string{"--set", "enrollment.create=false"}, "connector-enrollment"},
		"targetNamespaces": {[]string{"--set", "targetNamespaces={argo}"}, "connector-enrollment"},
	}

	for name, shape := range shapes {
		t.Run(name, func(t *testing.T) {
			roles := render(t, shape.sets...)
			token, unpinned := enrollmentRules(t, roles, shape.want)
			if !slices.Equal(token.Verbs, []string{"get"}) {
				t.Errorf("token Secret verbs = %v, want [get]; the connector must never write the Secret "+
					"a user's secret tool owns", token.Verbs)
			}
			identity, _ := enrollmentRules(t, roles, "connector-identity")
			verbs := slices.Clone(identity.Verbs)
			slices.Sort(verbs)
			if !slices.Equal(verbs, []string{"get", "update"}) {
				t.Errorf("identity Secret verbs = %v, want [get update]", verbs)
			}
			if len(unpinned) != 1 || !slices.Equal(unpinned[0].Verbs, []string{"create"}) {
				t.Errorf("unpinned Secret rules = %v, want one granting create alone; list or watch "+
					"would hand over every Secret in the namespace", unpinned)
			}
			if got := secretNamespaces(roles, "connector-enrollment"); !slices.Equal(got, []string{"default"}) {
				t.Errorf("the enrollment Role renders at %v, want only the release namespace", got)
			}
		})
	}
}

// findRole returns the named role from a render, or false when nothing rendered it.
func findRole(roles []role, name string) (role, bool) {
	for _, r := range roles {
		if r.Metadata.Name == name {
			return r, true
		}
	}
	return role{}, false
}

// TestSourcesSecretGrantStaysListOnlyInTheReleaseNamespace pins the widest Secret
// grant the chart installs into its own namespace. It cannot be narrowed to the
// labelled Secrets: resourceNames is the only scoping RBAC has, and a rule that
// carries it forbids the label-selector list internal/source/reader.go performs
// instead of restricting it. That was measured against a live apiserver;
// docs/security.md records the result and why the selector in reader.go is the
// control instead. So what is left to hold is the blast radius: one verb, one
// namespace, and a Role and not a ClusterRole. list plus get would let a caller
// name the enrollment Secret, and watch would stream it.
func TestSourcesSecretGrantStaysListOnlyInTheReleaseNamespace(t *testing.T) {
	if _, found := findRole(render(t, "--set", "features.sources=false"), "connector-sources"); found {
		t.Error("features.sources=false still renders connector-sources; the grant is not on the feature")
	}

	r, found := findRole(render(t, "--set", "features.sources=true"), "connector-sources")
	if !found {
		t.Fatal("features.sources=true renders no connector-sources Role, so no source read can resolve its Secret")
	}
	if r.Kind != "Role" {
		t.Errorf("kind = %s, want Role; a ClusterRole here lists Secrets in every namespace", r.Kind)
	}
	if r.Metadata.Namespace != "default" {
		t.Errorf("namespace = %q, want the release namespace; source Secrets live beside the connector",
			r.Metadata.Namespace)
	}

	rule := secretRule(t, render(t, "--set", "features.sources=true"), "connector-sources")
	if !slices.Equal(rule.Verbs, []string{"list"}) {
		t.Errorf("verbs = %v, want [list]; reader.go resolves by label selector and needs nothing else, "+
			"and every extra verb here widens what a bug in that resolution can reach", rule.Verbs)
	}
}

// TestCorePodsGrantFollowsTheStatusFeature pins the gate to the feature whose
// code actually reads pods. Each pair renders the same values twice with only
// features.status moved, so the "not granted" half is asserted against a render
// that hands it over the moment the flag flips. The logs=true pair is the one
// that fails if the gate goes back to features.logs.
func TestCorePodsGrantFollowsTheStatusFeature(t *testing.T) {
	for _, logs := range []string{"true", "false"} {
		t.Run("logs="+logs, func(t *testing.T) {
			off := render(t, "--set", "features.status=false", "--set", "features.logs="+logs)
			if readsCorePods(t, off, "connector-manager") {
				t.Errorf("features.status=false features.logs=%s: the manager ClusterRole still "+
					"reads core pods, so the grant is not on the status feature", logs)
			}

			on := render(t, "--set", "features.status=true", "--set", "features.logs="+logs)
			if !readsCorePods(t, on, "connector-manager") {
				t.Errorf("features.status=true features.logs=%s: the manager ClusterRole does not "+
					"read core pods, so status cannot join a workflow's pods to its nodes", logs)
			}
		})
	}
}

// TestPodDeleteGrantFollowsTheSubmitFeature pins what retrying a run needs: delete
// on core pods, nothing wider, and only while submit is on.
func TestPodDeleteGrantFollowsTheSubmitFeature(t *testing.T) {
	verbs := func(roles []role) [][]string {
		var out [][]string
		for _, r := range roles {
			if r.Metadata.Name != "connector-manager" {
				continue
			}
			for _, rule := range r.Rules {
				if slices.Contains(rule.APIGroups, "") && slices.Contains(rule.Resources, "pods") &&
					!slices.Contains(rule.Verbs, "list") {
					out = append(out, rule.Verbs)
				}
			}
		}
		return out
	}
	on := verbs(render(t, "--set", "features.submit=true"))
	if len(on) != 1 || !slices.Equal(on[0], []string{"delete"}) {
		t.Errorf("features.submit=true: pod rules besides the status read = %v, want exactly [delete]", on)
	}
	if off := verbs(render(t, "--set", "features.submit=false")); len(off) != 0 {
		t.Errorf("features.submit=false: pod rules besides the status read = %v, want none", off)
	}
}

// grantsSecrets reports whether the named role grants anything over core secrets.
// Unlike secretRule it answers false and does not fail, because below it is used
// on a shape where the rule is meant to be absent.
func grantsSecrets(t *testing.T, roles []role, name string) bool {
	t.Helper()
	for _, r := range roles {
		if r.Metadata.Name != name {
			continue
		}
		for _, rule := range r.Rules {
			if slices.Contains(rule.APIGroups, "") && slices.Contains(rule.Resources, "secrets") {
				return true
			}
		}
		return false
	}
	// No manager ClusterRole at all is the no-workload-rules shape, and it grants nothing.
	return false
}

// TestArtifactUploadsCarriesItsOwnSecretGrant is the chart half of keeping the
// write off the read's flag. artifactUploads has to bring the artifactRepoRef
// read with it, because an operator who wants uploads and not the artifacts panel
// would otherwise install a feature whose credentials the connector cannot fetch,
// and every upload would fail on a Secret it was never allowed to see.
//
// The pair that matters is the middle one: gate the rule on artifacts alone and
// artifacts=false + artifactUploads=true renders no Secret grant at all.
func TestArtifactUploadsCarriesItsOwnSecretGrant(t *testing.T) {
	shapes := map[string]struct {
		sets []string
		want bool
	}{
		"neither":      {[]string{"--set", "features.artifacts=false", "--set", "features.artifactUploads=false"}, false},
		"uploads only": {[]string{"--set", "features.artifacts=false", "--set", "features.artifactUploads=true"}, true},
		"reads only":   {[]string{"--set", "features.artifacts=true", "--set", "features.artifactUploads=false"}, true},
		"both":         {[]string{"--set", "features.artifacts=true", "--set", "features.artifactUploads=true"}, true},
	}
	for name, shape := range shapes {
		t.Run(name, func(t *testing.T) {
			sets := append(slices.Clone(shape.sets), "--set", "features.submit=false", "--set", "features.status=false")
			if got := grantsSecrets(t, render(t, sets...), "connector-manager"); got != shape.want {
				t.Errorf("the manager ClusterRole grants secrets = %v, want %v; with %v the connector %s",
					got, shape.want, shape.sets,
					map[bool]string{true: "cannot read the artifactRepoRef Secret it needs",
						false: "holds a Secret grant no enabled feature uses"}[shape.want])
			}
		})
	}
}

// TestArtifactUploadsIsOffOnAStockInstall pins the default. The whole argument
// for a separate flag collapses if it ships on.
func TestArtifactUploadsIsOffOnAStockInstall(t *testing.T) {
	if grantsSecrets(t, render(t, "--set", "features.artifacts=false"), "connector-manager") {
		t.Error("a default install with artifacts off still grants secrets, so artifactUploads is not off by default")
	}
}

// TestNarrowingCorePodsLeavesVectorReadingThem is why turning status off is
// survivable for a logs install. Vector discovers pods under its own
// ClusterRole, so the manager losing core pods costs per-node resource detail
// and the heartbeat's Argo version, and no log bytes.
func TestNarrowingCorePodsLeavesVectorReadingThem(t *testing.T) {
	roles := render(t, "--set", "features.status=false", "--set", "features.logs=true")
	if readsCorePods(t, roles, "connector-manager") {
		t.Error("the manager ClusterRole reads core pods with features.status=false")
	}
	if !readsCorePods(t, roles, "connector-vector") {
		t.Error("the Vector ClusterRole does not read core pods, so kubernetes_logs finds nothing")
	}
}

// secretNamespaces returns every namespace where a role of this name grants
// something over core secrets, sorted. A ClusterRole answers with the empty
// string, so the caller can tell cluster scope from a namespace called nothing.
// Roles of one name render once per namespace, which is why this collects rather
// than returning the first hit the way secretRule does.
func secretNamespaces(roles []role, name string) []string {
	out := []string{}
	for _, r := range roles {
		if r.Metadata.Name != name {
			continue
		}
		for _, rule := range r.Rules {
			if slices.Contains(rule.APIGroups, "") && slices.Contains(rule.Resources, "secrets") {
				out = append(out, r.Metadata.Namespace)
				break
			}
		}
	}
	slices.Sort(out)
	return out
}

// TestArtifactsSecretGrantStaysGetOnlyAndMovesWithTargetNamespaces pins the two
// properties _helpers.tpl argues for this rule. The verb set is the argument: on
// a stock install the chart names no Secret, so it cannot pin resourceNames and
// one verb is the whole of the narrowing. get reaches a Secret the caller can
// already name; list or watch would hand back every Secret in reach in one call.
// TestArtifactsSecretGrantIsPinnedToTheNamedSecrets covers the install that does
// name them.
//
// Placement is the other half. targetNamespaces empty leaves it cluster-scoped,
// so it reaches a Secret of any name in any namespace. Name namespaces and it
// renders into those and no others, in particular not into the release
// namespace, unless that namespace is on the list.
func TestArtifactsSecretGrantStaysGetOnlyAndMovesWithTargetNamespaces(t *testing.T) {
	rule := secretRule(t, render(t), "connector-manager")
	if !slices.Equal(rule.Verbs, []string{"get"}) {
		t.Errorf("verbs = %v, want [get]; the two artifact Secrets are fetched by the name the "+
			"ArgoConnection gives, so list or watch buys the connector nothing and hands a bug "+
			"in it every Secret in the cluster at once", rule.Verbs)
	}

	if got := secretNamespaces(render(t), "connector-manager"); !slices.Equal(got, []string{""}) {
		t.Errorf("with targetNamespaces empty the manager Secret grant renders at %v, want cluster scope", got)
	}

	named := render(t, "--set", "targetNamespaces={argo,team-a}")
	if grantsSecrets(t, named, "connector-manager") {
		t.Error("targetNamespaces is set and the manager ClusterRole still grants secrets; " +
			"naming namespaces is supposed to leave no cluster-scoped Secret rule at all")
	}
	if got := secretNamespaces(named, "connector-workloads"); !slices.Equal(got, []string{"argo", "team-a"}) {
		t.Errorf("the artifacts get renders into %v, want [argo team-a]; the release namespace is "+
			"not on the list, so the keypair is out of this rule's reach", got)
	}

	withRelease := render(t, "--set", "targetNamespaces={argo,default}")
	if got := secretNamespaces(withRelease, "connector-workloads"); !slices.Equal(got, []string{"argo", "default"}) {
		t.Errorf("naming the release namespace renders the artifacts get at %v, want [argo default]; "+
			"that install puts the rule back beside the keypair", got)
	}
}

// TestTheConnectorCanAlwaysReadItsOwnKeypair holds the sentence docs/security.md
// states, so the chart cannot drift away from it. There is no values shape that
// takes the enrollment Secret out of the connector's reach: enrollment-rbac.yaml
// is ungated, and get plus update on the identity Secret is what the connector
// needs to save a keypair on first start and load it after. Turning artifacts off
// removes every cluster-scoped Secret rule and changes nothing here, because the
// keypair is not what that rule exposes.
func TestTheConnectorCanAlwaysReadItsOwnKeypair(t *testing.T) {
	features := []string{"submit", "status", "logs", "artifacts", "artifactUploads", "sources"}
	allOff := make([]string, 0, 2*len(features))
	for _, f := range features {
		allOff = append(allOff, "--set", "features."+f+"=false")
	}
	shapes := map[string][]string{
		"stock":                 {},
		"no cluster-wide get":   {"--set", "features.artifacts=false", "--set", "features.artifactUploads=false"},
		"namespaces named":      {"--set", "targetNamespaces={argo}"},
		"every feature off":     allOff,
		"operator's own Secret": {"--set", "enrollment.create=false"},
	}
	for name, sets := range shapes {
		t.Run(name, func(t *testing.T) {
			roles := render(t, sets...)
			rule, _ := enrollmentRules(t, roles, "connector-identity")
			if !slices.Contains(rule.Verbs, "get") {
				t.Errorf("verbs = %v, and none of them is get; the connector cannot load the private "+
					"key it signs assertions with", rule.Verbs)
			}
			if got := secretNamespaces(roles, "connector-enrollment"); !slices.Equal(got, []string{"default"}) {
				t.Errorf("the enrollment grant renders at %v, want the release namespace", got)
			}
		})
	}
}

// valuesFile writes body to a values file and returns the -f flag pair for it.
// A targetNamespaces entry with features is a map inside a list, which --set
// can spell but nobody can read back.
func valuesFile(t *testing.T, body string) []string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return []string{"-f", p}
}

// The design partner's shape: submit and artifacts in argo, status alone in reporting.
const perNamespaceValues = `
targetNamespaces:
  - argo
  - name: reporting
    features: {status: true, submit: false, logs: false, artifacts: false}
`

// roleIn returns the connector-workloads Role in ns, and false when none rendered there.
func roleIn(roles []role, ns string) (role, bool) {
	for _, r := range roles {
		if r.Kind == "Role" && r.Metadata.Name == "connector-workloads" && r.Metadata.Namespace == ns {
			return r, true
		}
	}
	return role{}, false
}

// argoVerbs returns the verbs a role grants on Argo workflows, sorted.
func argoVerbs(r role) []string {
	for _, rule := range r.Rules {
		if slices.Contains(rule.APIGroups, "argoproj.io") && slices.Contains(rule.Resources, "workflows") {
			verbs := slices.Clone(rule.Verbs)
			slices.Sort(verbs)
			return verbs
		}
	}
	return nil
}

// Create on workflows in a namespace reads every Secret in it through a pod, so a
// namespace that only wants its runs watched must get no create there at all.
func TestPerNamespaceFeaturesCutThatNamespacesRole(t *testing.T) {
	roles := render(t, valuesFile(t, perNamespaceValues)...)

	argo, ok := roleIn(roles, "argo")
	if !ok {
		t.Fatal("no workloads Role in argo")
	}
	if !slices.Contains(argoVerbs(argo), "create") {
		t.Errorf("argo workflow verbs = %v; a plain name takes the top-level map, which has submit on", argoVerbs(argo))
	}
	if !grantsSecrets(t, []role{argo}, "connector-workloads") {
		t.Error("argo lost the artifacts Secret get it takes from the top-level map")
	}

	reporting, ok := roleIn(roles, "reporting")
	if !ok {
		t.Fatal("no workloads Role in reporting, so status there is denied")
	}
	if got := argoVerbs(reporting); !slices.Equal(got, []string{"get", "list", "watch"}) {
		t.Errorf("reporting workflow verbs = %v, want [get list watch]; create there reads every Secret in reporting", got)
	}
	if grantsSecrets(t, []role{reporting}, "connector-workloads") {
		t.Error("reporting has artifacts off and still grants secrets")
	}
	if !readsCorePods(t, []role{reporting}, "connector-workloads") {
		t.Error("reporting has status on and cannot list pods")
	}

	if grantsSecrets(t, roles, "connector-manager") || argoVerbs(roleNamed(t, roles, "connector-manager")) != nil {
		t.Error("the manager ClusterRole holds workload rules while targetNamespaces is set")
	}
}

// roleNamed is findRole that fails when nothing rendered the name.
func roleNamed(t *testing.T, roles []role, name string) role {
	t.Helper()
	r, ok := findRole(roles, name)
	if !ok {
		t.Fatalf("no role named %q in the render", name)
	}
	return r
}

// An entry whose features grant nothing gets no Role, not an empty one.
func TestANamespaceWhoseFeaturesGrantNothingGetsNoRole(t *testing.T) {
	roles := render(t, valuesFile(t, `
targetNamespaces:
  - argo
  - name: quiet
    features: {status: false, submit: false, logs: false, artifacts: false}
`)...)
	if _, ok := roleIn(roles, "quiet"); ok {
		t.Error("a namespace with every per-namespace feature off still got a workloads Role")
	}
	if _, ok := roleIn(roles, "argo"); !ok {
		t.Error("argo lost its Role")
	}
}

// Plain names and {name} entries with no features both take the top-level map, and
// each Role holds exactly the rules the ClusterRole holds when the list is empty.
// That is the whole back-compat promise for existing values.
func TestPlainNamesTakeTheTopLevelFeatures(t *testing.T) {
	plain := renderRaw(t, "--set", "targetNamespaces={argo,team-a}")
	named := renderRaw(t, valuesFile(t, "targetNamespaces: [{name: argo}, {name: team-a}]\n")...)
	if plain != named {
		t.Error("{name: x} entries render differently from plain names; an entry without features must mean the same thing")
	}

	cluster := roleNamed(t, render(t), "connector-manager").Rules
	var workload []rbacv1.PolicyRule
	for _, rule := range cluster {
		if !slices.Contains(rule.APIGroups, "connector.dagweave.com") {
			workload = append(workload, rule)
		}
	}
	roles := render(t, "--set", "targetNamespaces={argo,team-a}")
	for _, ns := range []string{"argo", "team-a"} {
		r, ok := roleIn(roles, ns)
		if !ok {
			t.Fatalf("no workloads Role in %s", ns)
		}
		if !reflect.DeepEqual(r.Rules, workload) {
			t.Errorf("the %s Role holds %v, want the ClusterRole's workload rules %v", ns, r.Rules, workload)
		}
	}
}

// Once the chart renders the ArgoConnection and knows which Secrets it names, the
// artifacts get is pinned to those names. It stays unpinned when the chart does
// not know them: no refs, or an ArgoConnection the chart does not render.
func TestArtifactsSecretGrantIsPinnedToTheNamedSecrets(t *testing.T) {
	refs := []string{
		"--set", "argoConnection.extraSpec.artifactRepoRef.name=argo-artifacts",
		"--set", "argoConnection.extraSpec.artifactRepoRef.namespace=argo",
		"--set", "argoConnection.extraSpec.databaseOffloadRef.name=argo-postgres",
		"--set", "argoConnection.extraSpec.databaseOffloadRef.namespace=argo",
	}

	both := []string{"argo-artifacts", "argo-postgres"}
	rule := secretRule(t, render(t, refs...), "connector-manager")
	if !slices.Equal(rule.ResourceNames, both) || !slices.Equal(rule.Verbs, []string{"get"}) {
		t.Errorf("cluster-wide rule = %+v, want get pinned to [argo-artifacts argo-postgres]", rule)
	}

	scoped := render(t, append(slices.Clone(refs), "--set", "targetNamespaces={argo,team-a}")...)
	argo, _ := roleIn(scoped, "argo")
	if got := secretRule(t, []role{argo}, "connector-workloads").ResourceNames; !slices.Equal(got, both) {
		t.Errorf("argo Role pins %v, want both Secrets that live in argo", got)
	}
	teamA, _ := roleIn(scoped, "team-a")
	if grantsSecrets(t, []role{teamA}, "connector-workloads") {
		t.Error("team-a holds neither Secret and still gets a Secret rule")
	}

	for name, sets := range map[string][]string{
		"no refs":                 nil,
		"argoConnection off":      append(slices.Clone(refs), "--set", "argoConnection.create=false"),
		"no refs, namespaces set": {"--set", "targetNamespaces={argo}"},
	} {
		t.Run(name, func(t *testing.T) {
			roles := render(t, sets...)
			for _, r := range roles {
				if r.Metadata.Name != "connector-manager" && r.Metadata.Name != "connector-workloads" {
					continue
				}
				for _, rule := range r.Rules {
					if slices.Contains(rule.Resources, "secrets") && len(rule.ResourceNames) != 0 {
						t.Errorf("%s/%s pins %v, but the chart does not know which Secret the connector will read",
							r.Metadata.Namespace, r.Metadata.Name, rule.ResourceNames)
					}
				}
			}
		})
	}
}
