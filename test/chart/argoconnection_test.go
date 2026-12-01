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

// The ArgoConnection the chart renders so one helm install is the whole setup.
// The render tests read helm template. The install test runs real helm install
// and upgrade against an envtest apiserver, because the rule that keeps an
// upgrade off a hand-applied ArgoConnection is a lookup, and helm template
// cannot see a cluster to look anything up in.
package chart

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
)

// renderedArgoConnections decodes every ArgoConnection in a helm template run.
func renderedArgoConnections(t *testing.T, sets ...string) []connectorv1alpha1.ArgoConnection {
	t.Helper()
	var out []connectorv1alpha1.ArgoConnection
	for doc := range strings.SplitSeq(renderRaw(t, sets...), "\n---") {
		if !strings.Contains(doc, "kind: ArgoConnection") {
			continue
		}
		var c connectorv1alpha1.ArgoConnection
		if err := yaml.Unmarshal([]byte(doc), &c); err != nil {
			t.Fatalf("decode rendered ArgoConnection: %v\n%s", err, doc)
		}
		out = append(out, c)
	}
	return out
}

func TestStockInstallRendersAnArgoConnectionForArgo(t *testing.T) {
	got := renderedArgoConnections(t)
	if len(got) != 1 {
		t.Fatalf("a stock install rendered %d ArgoConnections, want 1; without one every run is refused", len(got))
	}
	c := got[0]
	if c.Name != "default" || c.Namespace != releaseNamespace {
		t.Errorf("rendered %s/%s, want %s/default", c.Namespace, c.Name, releaseNamespace)
	}
	if c.Spec.ArgoInstanceID != "local" {
		t.Errorf("argoInstanceID = %q, want local", c.Spec.ArgoInstanceID)
	}
	if !slices.Equal(c.Spec.Namespaces, []string{"argo"}) {
		t.Errorf("namespaces = %v, want [argo]", c.Spec.Namespaces)
	}
	f := c.Spec.Features
	if !f.Submit || !f.Status || !f.Logs || !f.Artifacts ||
		f.ArtifactUploads || f.Sources || f.RunIdentity || f.EphemeralNamespaces {
		t.Errorf("features = %+v, want the chart's features defaults", f)
	}
}

// features is one source of truth for the RBAC and the connection, so turning a
// feature off at the top has to reach the ArgoConnection too.
func TestArgoConnectionFeaturesFollowTheTopLevelMap(t *testing.T) {
	c := renderedArgoConnections(t, "--set", "features.artifacts=false", "--set", "features.sources=true",
		"--set", "argoConnection.features.logs=false")[0]
	if c.Spec.Features.Artifacts {
		t.Error("features.artifacts=false left artifacts on in the ArgoConnection")
	}
	if !c.Spec.Features.Sources {
		t.Error("features.sources=true did not reach the ArgoConnection")
	}
	if c.Spec.Features.Logs {
		t.Error("argoConnection.features.logs=false did not override the top-level map")
	}
}

func TestArgoConnectionExtraSpecPassesThroughButCannotOverrideTheNamedKeys(t *testing.T) {
	c := renderedArgoConnections(t,
		"--set", "argoConnection.extraSpec.ephemeralNamespacePrefix=dw-",
		"--set", "argoConnection.extraSpec.traceBackend=tempo",
		"--set", "argoConnection.extraSpec.argoInstanceID=elsewhere",
		"--set", "argoConnection.namespaces={argo,team-a}")[0]
	if c.Spec.EphemeralNamespacePrefix != "dw-" || c.Spec.TraceBackend != "tempo" {
		t.Errorf("extraSpec did not pass through: prefix %q, traceBackend %q",
			c.Spec.EphemeralNamespacePrefix, c.Spec.TraceBackend)
	}
	if c.Spec.ArgoInstanceID != "local" {
		t.Errorf("argoInstanceID = %q; extraSpec is meant to lose to argoConnection.argoInstanceID", c.Spec.ArgoInstanceID)
	}
	if !slices.Equal(c.Spec.Namespaces, []string{"argo", "team-a"}) {
		t.Errorf("namespaces = %v, want [argo team-a]", c.Spec.Namespaces)
	}
}

func TestArgoConnectionCreateFalseRendersNone(t *testing.T) {
	if got := renderedArgoConnections(t, "--set", "argoConnection.create=false"); len(got) != 0 {
		t.Errorf("argoConnection.create=false still rendered %d", len(got))
	}
}

// TestHelmInstallAndUpgradeAroundAHandAppliedArgoConnection runs the three paths
// an operator takes against a real apiserver. A clean install has to land the
// CRDs and the ArgoConnection in one pass. An upgrade over a pre-0.9 cluster,
// where the operator applied default by hand, must not fail on Helm's import
// check and must not touch theirs. And an ArgoConnection added later for another
// instance must not make the next upgrade delete the chart's own.
func TestHelmInstallAndUpgradeAroundAHandAppliedArgoConnection(t *testing.T) {
	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	if _, err := exec.LookPath(helm); err != nil {
		t.Fatalf("helm is not on PATH (%v); the nix devshell provides it, or set HELM", err)
	}

	// No CRDs here: the chart's crds/ directory has to install them itself.
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	admin, err := env.AddUser(envtest.User{Name: "helm", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		t.Fatalf("add admin user: %v", err)
	}
	kubeconfig, err := admin.KubeConfig()
	if err != nil {
		t.Fatalf("admin kubeconfig: %v", err)
	}
	kcPath := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kcPath, kubeconfig, 0o600); err != nil {
		t.Fatal(err)
	}

	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	k8s, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("build client: %v", err)
	}
	ctx := context.Background()
	const ns = "connector-system"

	run := func(args ...string) string {
		t.Helper()
		full := append([]string{"--kubeconfig", kcPath}, args...)
		cmd := exec.Command(helm, full...) //nolint:gosec // G204: args are this file's own literals
		cmd.Env = helmEnv()
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("helm %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return string(out)
	}
	values := []string{
		"--set", "connectorConfig.dagweaveEndpoint=https://api.dagweave.example",
		"--set-string", "enrollment.token=example-token",
		"--set", "image.tag=v0.0.0-test",
	}
	install := func(extra ...string) {
		args := append([]string{"install", "connector", chartDir, "-n", ns, "--create-namespace"}, values...)
		run(append(args, extra...)...)
	}
	upgrade := func(extra ...string) string {
		return run(append(append([]string{"upgrade", "connector", chartDir, "-n", ns}, values...), extra...)...)
	}
	get := func(name string) (*connectorv1alpha1.ArgoConnection, bool) {
		t.Helper()
		var c connectorv1alpha1.ArgoConnection
		err := k8s.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &c)
		if apierrors.IsNotFound(err) {
			return nil, false
		}
		if err != nil {
			t.Fatalf("get ArgoConnection %s: %v", name, err)
		}
		return &c, true
	}
	handApply := func(name, instance string, namespaces ...string) {
		t.Helper()
		c := &connectorv1alpha1.ArgoConnection{}
		c.Name, c.Namespace = name, ns
		c.Spec.ArgoInstanceID = instance
		c.Spec.Namespaces = namespaces
		if err := k8s.Create(ctx, c); err != nil {
			t.Fatalf("hand-apply ArgoConnection %s: %v", name, err)
		}
	}
	owned := func(c *connectorv1alpha1.ArgoConnection) bool {
		return c.Annotations["meta.helm.sh/release-name"] == "connector"
	}

	// A clean install, CRDs and all, in one command.
	install()
	c, ok := get("default")
	if !ok {
		t.Fatal("a clean helm install left no ArgoConnection, so the user still has a second step")
	}
	if !owned(c) || !slices.Equal(c.Spec.Namespaces, []string{"argo"}) {
		t.Errorf("the installed ArgoConnection is owned=%v with namespaces %v, want Helm's, serving [argo]",
			owned(c), c.Spec.Namespaces)
	}

	// Someone adds a second instance by hand. The chart's own must survive the next upgrade.
	handApply("other", "other", "team-other")
	upgrade()
	if _, ok := get("default"); !ok {
		t.Fatal("an upgrade after a second ArgoConnection appeared deleted the chart's own")
	}

	run("uninstall", "connector", "-n", ns)
	other := &connectorv1alpha1.ArgoConnection{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "other"}}
	if err := k8s.Delete(ctx, other); err != nil {
		t.Fatalf("delete other: %v", err)
	}

	// A release from before 0.9, then the manifest the install modal handed out.
	install("--set", "argoConnection.create=false")
	handApply("default", "local", "team-a")
	notes := upgrade()
	c, ok = get("default")
	if !ok {
		t.Fatal("upgrading over a hand-applied ArgoConnection deleted it")
	}
	if owned(c) || !slices.Equal(c.Spec.Namespaces, []string{"team-a"}) {
		t.Errorf("the hand-applied ArgoConnection came back owned=%v serving %v, want it untouched, serving [team-a]",
			owned(c), c.Spec.Namespaces)
	}
	if !strings.Contains(notes, "does not own") {
		t.Errorf("the upgrade NOTES do not say why no ArgoConnection was made:\n%s", notes)
	}
}

// A namespace with features of its own gets a connection of its own. The
// connector gates every command on the connection serving its namespace, so
// a submit to a namespace without one is refused in code and not with a 403.
func TestPerNamespaceFeaturesRenderAConnectionPerNamespace(t *testing.T) {
	got := renderedArgoConnections(t, valuesFile(t, perNamespaceValues)...)
	if len(got) != 2 {
		t.Fatalf("rendered %d ArgoConnections, want default and default-reporting", len(got))
	}
	byName := map[string]connectorv1alpha1.ArgoConnection{}
	for _, c := range got {
		byName[c.Name] = c
	}

	primary, ok := byName["default"]
	pf := primary.Spec.Features
	if !ok || !slices.Equal(primary.Spec.Namespaces, []string{"argo"}) || !pf.Submit || !pf.Artifacts {
		t.Errorf("default = %+v, want argo with the top-level features", primary.Spec)
	}
	reporting, ok := byName["default-reporting"]
	if !ok {
		t.Fatal("no default-reporting connection")
	}
	f := reporting.Spec.Features
	if !slices.Equal(reporting.Spec.Namespaces, []string{"reporting"}) || reporting.Spec.ArgoInstanceID != "local" {
		t.Errorf("default-reporting serves %v on %q, want [reporting] on local",
			reporting.Spec.Namespaces, reporting.Spec.ArgoInstanceID)
	}
	if !f.Status || f.Submit || f.Logs || f.Artifacts {
		t.Errorf("default-reporting features = %+v, want status alone", f)
	}
}

// reporting listed in argoConnection.namespaces as well moves out of default, or
// both connections would serve it and every run there is refused as ambiguous.
func TestAPerNamespaceEntryLeavesTheMainConnection(t *testing.T) {
	got := renderedArgoConnections(t, append(valuesFile(t, perNamespaceValues),
		"--set", "argoConnection.namespaces={argo,reporting}")...)
	for _, c := range got {
		if c.Name == "default" && !slices.Equal(c.Spec.Namespaces, []string{"argo"}) {
			t.Errorf("default serves %v, want [argo]; reporting has its own connection", c.Spec.Namespaces)
		}
	}
}

func TestPerNamespaceEntriesRefuseAConnectionServingEverything(t *testing.T) {
	msg := renderErr(t, append(valuesFile(t, perNamespaceValues), "--set", "argoConnection.namespaces=null")...)
	if !strings.Contains(msg, "argoConnection.namespaces is empty") {
		t.Errorf("refusal does not say what to change:\n%s", msg)
	}
}

// Plain names render the one connection they always did.
func TestPlainTargetNamespacesKeepOneConnection(t *testing.T) {
	got := renderedArgoConnections(t, "--set", "targetNamespaces={argo,reporting}")
	if len(got) != 1 || got[0].Name != "default" || !slices.Equal(got[0].Spec.Namespaces, []string{"argo"}) {
		t.Errorf("plain names rendered %d connections, first %+v; want default alone serving [argo]", len(got), got)
	}
}
