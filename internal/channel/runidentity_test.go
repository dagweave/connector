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

// Three things belong to the operator and nothing dagweave sends can move them:
// whether run identity is on, which namespaces are servable, and what a template
// contains. Each of these tests takes one of them away and checks the command is
// refused with a result that says why.
package channel

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/executor"
	"github.com/dagweave/connector/internal/runidentity"
)

// readConfigMaps is the menu entry every test here asks for.
var readConfigMaps = connectorv1alpha1.PermissionTemplate{
	ID: "read-configmaps", Label: "Read ConfigMaps",
	Rules: []rbacv1.PolicyRule{{
		APIGroups: []string{""}, Resources: []string{"configmaps"}, Verbs: []string{"get", "list"},
	}},
}

// runnerWithIdentity wires a Runner whose ArgoConnection and menu the test controls.
func runnerWithIdentity(t *testing.T, enabled bool, namespaces []string, menu []connectorv1alpha1.PermissionTemplate) *Runner {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, connectorv1alpha1.AddToScheme, argo.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("scheme: %v", err)
		}
	}
	cfg := &connectorv1alpha1.ConnectorConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: connectorv1alpha1.ConnectorConfigSpec{
			DagweaveEndpoint: "https://example.test",
			RunIdentity:      connectorv1alpha1.RunIdentitySpec{Templates: menu},
		},
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo-a", Namespace: "default"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "inst-1",
			Namespaces:     namespaces,
			Features:       connectorv1alpha1.FeatureToggles{Submit: true, RunIdentity: enabled},
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(cfg, conn).Build()
	return &Runner{
		Client:     c,
		Executor:   executor.New(c, executor.NewClientResolver(c)),
		Identities: &runidentity.Manager{Client: c, Reader: c},
	}
}

// Every test here targets one namespace and one identity name; the interesting
// variable is which operator gate is closed.
const (
	testNamespace = "prod"
	testIdentity  = "dagweave-run-1"
)

// identityKey is where all three objects land.
var identityKey = client.ObjectKey{Namespace: testNamespace, Name: testIdentity}

func ensureCommand() (*connectorv1.Command, *connectorv1.EnsureRunIdentity) {
	m := &connectorv1.EnsureRunIdentity{
		Target:     &connectorv1.ResourceTarget{Namespace: testNamespace, ArgoInstanceId: "inst-1"},
		Name:       testIdentity,
		TemplateId: readConfigMaps.ID,
		RunId:      "run-1",
	}
	return &connectorv1.Command{CommandId: "cmd-1", Payload: &connectorv1.Command_EnsureRunIdentity{EnsureRunIdentity: m}}, m
}

// lastResult returns the run-identity ack the runner sent.
func lastResult(t *testing.T, sink *captureSink) *connectorv1.RunIdentityResult {
	t.Helper()
	if len(sink.updates) != 1 {
		t.Fatalf("sent %d status updates, want exactly one ack", len(sink.updates))
	}
	res := sink.updates[0].GetRunIdentityResult()
	if res == nil {
		t.Fatal("the ack carries no run_identity_result")
	}
	return res
}

// The happy path, with every operator gate open.
func TestEnsureRunIdentityBuildsIt(t *testing.T) {
	r := runnerWithIdentity(t, true, []string{testNamespace}, []connectorv1alpha1.PermissionTemplate{readConfigMaps})
	cmd, m := ensureCommand()
	sink := &captureSink{}
	r.reportEnsureRunIdentity(context.Background(), cmd, m, sink)

	res := lastResult(t, sink)
	if !res.GetOk() || res.GetServiceAccountName() != "dagweave-run-1" {
		t.Fatalf("ack = %+v, want ok with the service account name", res)
	}
	if len(res.GetRenderedRules()) != 1 || !strings.Contains(res.GetRenderedRules()[0], "configmaps") {
		t.Fatalf("the ack does not report what was applied: %v", res.GetRenderedRules())
	}
	var sa corev1.ServiceAccount
	if err := r.Client.Get(context.Background(), identityKey, &sa); err != nil {
		t.Fatalf("ServiceAccount: %v", err)
	}
	if sa.Labels[runidentity.LabelOwner] != "dagweave" || sa.Labels[runidentity.LabelRunID] != "run-1" {
		t.Fatalf("labels = %v, want the owner and run-id an operator selects on", sa.Labels)
	}
}

// The feature toggle belongs to the operator, and dagweave cannot talk past it.
func TestEnsureRefusedWhenFeatureOff(t *testing.T) {
	r := runnerWithIdentity(t, false, []string{testNamespace}, []connectorv1alpha1.PermissionTemplate{readConfigMaps})
	cmd, m := ensureCommand()
	sink := &captureSink{}
	r.reportEnsureRunIdentity(context.Background(), cmd, m, sink)

	res := lastResult(t, sink)
	if res.GetOk() || !strings.Contains(res.GetError(), "runIdentity feature is off") {
		t.Fatalf("ack = %+v, want a refusal naming the feature", res)
	}
	assertNothingCreated(t, r)
}

// An ArgoConnection with no spec.namespaces serves the whole cluster, so run
// identity refuses to run at all rather than pretend the operator bounded it.
func TestEnsureRefusedWhenNamespacesEmpty(t *testing.T) {
	r := runnerWithIdentity(t, true, nil, []connectorv1alpha1.PermissionTemplate{readConfigMaps})
	cmd, m := ensureCommand()
	sink := &captureSink{}
	r.reportEnsureRunIdentity(context.Background(), cmd, m, sink)

	res := lastResult(t, sink)
	if res.GetOk() || !strings.Contains(res.GetError(), "spec.namespaces is empty") {
		t.Fatalf("ack = %+v, want a refusal about the empty namespace list", res)
	}
	assertNothingCreated(t, r)
}

// A stock install has no templates, so every id is off the menu.
func TestEnsureRefusedOnStockInstall(t *testing.T) {
	r := runnerWithIdentity(t, true, []string{testNamespace}, nil)
	cmd, m := ensureCommand()
	sink := &captureSink{}
	r.reportEnsureRunIdentity(context.Background(), cmd, m, sink)

	res := lastResult(t, sink)
	if res.GetOk() || !strings.Contains(res.GetError(), "not on this cluster's menu") {
		t.Fatalf("ack = %+v, want a refusal about the empty menu", res)
	}
	assertNothingCreated(t, r)
}

// A connector with no identity manager answers rather than panicking.
func TestEnsureRefusedWhenUnconfigured(t *testing.T) {
	r := runnerWithIdentity(t, true, []string{testNamespace}, []connectorv1alpha1.PermissionTemplate{readConfigMaps})
	r.Identities = nil
	cmd, m := ensureCommand()
	sink := &captureSink{}
	r.reportEnsureRunIdentity(context.Background(), cmd, m, sink)

	if res := lastResult(t, sink); res.GetOk() || !strings.Contains(res.GetError(), "not enabled") {
		t.Fatalf("ack = %+v, want a refusal", res)
	}
}

// The menu the heartbeat carries is ids and labels only, and a stock install reports none.
func TestReportedMenuCarriesNoRules(t *testing.T) {
	ctx := context.Background()
	if got := runnerWithIdentity(t, true, []string{testNamespace}, nil).reportedMenu(ctx); len(got) != 0 {
		t.Fatalf("a stock install reported %d templates, want none", len(got))
	}
	withParams := connectorv1alpha1.PermissionTemplate{
		ID: "read-named", Label: "Read one",
		Params: []connectorv1alpha1.PermissionTemplateParam{{Name: "n", Label: "Name", Required: true}},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""}, Resources: []string{"configmaps"},
			ResourceNames: []string{"${n}"}, Verbs: []string{"get"},
		}},
	}
	got := runnerWithIdentity(t, true, []string{testNamespace}, []connectorv1alpha1.PermissionTemplate{withParams}).reportedMenu(ctx)
	if len(got) != 1 || got[0].GetId() != "read-named" || len(got[0].GetParams()) != 1 {
		t.Fatalf("reported menu = %+v, want the id, label and one parameter", got)
	}
	if !got[0].GetParams()[0].GetRequired() {
		t.Fatal("the reported parameter lost its required flag")
	}
}

// A menu that does not validate is reported as none rather than half, so the
// builder never offers a template nothing will render.
func TestUnusableMenuIsReportedAsEmpty(t *testing.T) {
	bad := connectorv1alpha1.PermissionTemplate{
		ID: "bad", Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{""}, Resources: []string{"configmaps"},
			ResourceNames: []string{"one"}, Verbs: []string{"list"},
		}},
	}
	r := runnerWithIdentity(t, true, []string{testNamespace}, []connectorv1alpha1.PermissionTemplate{bad})
	if got := r.reportedMenu(context.Background()); len(got) != 0 {
		t.Fatalf("reported %d templates from a menu that will not load, want none", len(got))
	}
}

func TestReleaseRemovesTheIdentity(t *testing.T) {
	ctx := context.Background()
	r := runnerWithIdentity(t, true, []string{testNamespace}, []connectorv1alpha1.PermissionTemplate{readConfigMaps})
	cmd, m := ensureCommand()
	r.reportEnsureRunIdentity(ctx, cmd, m, &captureSink{})

	sink := &captureSink{}
	rel := &connectorv1.ReleaseRunIdentity{
		Target: &connectorv1.ResourceTarget{Namespace: testNamespace, ArgoInstanceId: "inst-1"},
		Name:   testIdentity,
	}
	r.reportReleaseRunIdentity(ctx, &connectorv1.Command{CommandId: "cmd-2"}, rel, sink)
	if res := lastResult(t, sink); !res.GetOk() {
		t.Fatalf("release ack = %+v, want ok", res)
	}
	assertNothingCreated(t, r)
}

// assertNothingCreated checks a refusal left no ServiceAccount, Role or RoleBinding behind.
func assertNothingCreated(t *testing.T, r *Runner) {
	t.Helper()
	ctx := context.Background()
	var sa corev1.ServiceAccount
	if err := r.Client.Get(ctx, identityKey, &sa); err == nil {
		t.Fatal("a ServiceAccount was created despite the refusal")
	}
	var role rbacv1.Role
	if err := r.Client.Get(ctx, identityKey, &role); err == nil {
		t.Fatal("a Role was created despite the refusal")
	}
	var rb rbacv1.RoleBinding
	if err := r.Client.Get(ctx, identityKey, &rb); err == nil {
		t.Fatal("a RoleBinding was created despite the refusal")
	}
}
