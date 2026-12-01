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

// Two things belong to the operator here and nothing dagweave sends can move
// them: whether the feature is on, and which names are authorised. Each of these
// takes one away and checks the command comes back refused, with a result saying
// which value fixes it.
package channel

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/ephemeralns"
)

const (
	nsPrefix     = "dw-"
	testGroupNS  = "dw-team-data"
	testInstance = "inst-1"
)

// runnerWithNamespaces wires a Runner whose feature toggle and prefix the test controls.
func runnerWithNamespaces(t *testing.T, enabled bool, prefix string, objs ...client.Object) (*Runner, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, connectorv1alpha1.AddToScheme, argo.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("scheme: %v", err)
		}
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo-a", Namespace: "default"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:           testInstance,
			Namespaces:               []string{"prod"},
			EphemeralNamespacePrefix: prefix,
			Features:                 connectorv1alpha1.FeatureToggles{Submit: true, EphemeralNamespaces: enabled},
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(append(objs, conn)...).Build()
	return &Runner{Client: c, Namespaces: &ephemeralns.Manager{Client: c, Reader: c}}, c
}

func ensureNamespaceCommand(name string) (*connectorv1.Command, *connectorv1.EnsureNamespace) {
	m := &connectorv1.EnsureNamespace{
		Target:     &connectorv1.ResourceTarget{Namespace: name, ArgoInstanceId: testInstance},
		GroupId:    "grp-1",
		TtlSeconds: 3600,
	}
	return &connectorv1.Command{CommandId: "cmd-1", Payload: &connectorv1.Command_EnsureNamespace{EnsureNamespace: m}}, m
}

// lastNamespaceResult returns the namespace ack the runner sent.
func lastNamespaceResult(t *testing.T, sink *captureSink) *connectorv1.NamespaceResult {
	t.Helper()
	if len(sink.updates) != 1 {
		t.Fatalf("sent %d status updates, want exactly one ack", len(sink.updates))
	}
	res := sink.updates[0].GetNamespaceResult()
	if res == nil {
		t.Fatal("the ack carries no namespace_result")
	}
	return res
}

// The happy path, with both operator gates open.
func TestEnsureNamespaceCreatesIt(t *testing.T) {
	r, c := runnerWithNamespaces(t, true, nsPrefix)
	cmd, m := ensureNamespaceCommand(testGroupNS)
	sink := &captureSink{}
	r.reportEnsureNamespace(context.Background(), cmd, m, sink)

	if res := lastNamespaceResult(t, sink); !res.GetOk() {
		t.Fatalf("ack = %+v, want ok", res)
	}
	var ns corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: testGroupNS}, &ns); err != nil {
		t.Fatalf("the namespace was not created: %v", err)
	}
	if ns.Labels[ephemeralns.LabelOwner] == "" || ns.Labels[ephemeralns.LabelGroupID] != "grp-1" {
		t.Errorf("the labels an operator recovers by are missing: %v", ns.Labels)
	}
	if ns.Annotations[ephemeralns.AnnotationExpiresAt] == "" {
		t.Error("no deadline, so an offline connector would strand this namespace forever")
	}
}

// The refusal that matters: dagweave naming a namespace outside the operator's
// prefix has to hear which prefix it was outside of.
func TestEnsureNamespaceRefusesANameOutsideThePrefix(t *testing.T) {
	r, c := runnerWithNamespaces(t, true, nsPrefix)
	cmd, m := ensureNamespaceCommand("kube-system")
	sink := &captureSink{}
	r.reportEnsureNamespace(context.Background(), cmd, m, sink)

	res := lastNamespaceResult(t, sink)
	if res.GetOk() {
		t.Fatal("the connector created a namespace outside the prefix the operator authorised")
	}
	if !strings.Contains(res.GetError(), nsPrefix) {
		t.Errorf("the refusal does not name the prefix: %q", res.GetError())
	}
	var made corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "kube-system"}, &made); err == nil {
		t.Fatal("kube-system was created anyway")
	}
}

// An empty prefix is the default and authorises no name at all.
func TestEnsureNamespaceIsInertWithNoPrefix(t *testing.T) {
	r, _ := runnerWithNamespaces(t, true, "")
	cmd, m := ensureNamespaceCommand(testGroupNS)
	sink := &captureSink{}
	r.reportEnsureNamespace(context.Background(), cmd, m, sink)

	res := lastNamespaceResult(t, sink)
	if res.GetOk() {
		t.Fatal("a namespace was created with no prefix configured")
	}
	if !strings.Contains(res.GetError(), "ephemeralNamespacePrefix") {
		t.Errorf("the refusal does not say which field to set: %q", res.GetError())
	}
}

// The feature toggle is the other gate, and it is off on a stock install.
func TestEnsureNamespaceRefusedWhenTheFeatureIsOff(t *testing.T) {
	r, _ := runnerWithNamespaces(t, false, nsPrefix)
	cmd, m := ensureNamespaceCommand(testGroupNS)
	sink := &captureSink{}
	r.reportEnsureNamespace(context.Background(), cmd, m, sink)

	res := lastNamespaceResult(t, sink)
	if res.GetOk() {
		t.Fatal("a namespace was created with the feature toggled off")
	}
	if !strings.Contains(res.GetError(), "ephemeralNamespaces") {
		t.Errorf("the refusal does not name the toggle: %q", res.GetError())
	}
}

// A connector with no namespace manager wired is one where the feature was never
// configured, and it must answer rather than panic.
func TestNamespaceCommandsAnswerWhenUnconfigured(t *testing.T) {
	r := &Runner{}
	cmd, m := ensureNamespaceCommand(testGroupNS)
	sink := &captureSink{}
	r.reportEnsureNamespace(context.Background(), cmd, m, sink)

	if res := lastNamespaceResult(t, sink); res.GetOk() || !strings.Contains(res.GetError(), "not enabled") {
		t.Fatalf("ack = %+v, want a refusal saying the feature is not enabled", res)
	}
}

// Deleting a namespace cascades to everything in it, so the label is what keeps
// the command pointed at something dagweave actually created.
func TestReleaseNamespaceRefusesOneDagweaveDidNotCreate(t *testing.T) {
	theirs := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "dw-not-ours"}}
	r, c := runnerWithNamespaces(t, true, nsPrefix, theirs)
	m := &connectorv1.ReleaseNamespace{Target: &connectorv1.ResourceTarget{
		Namespace: "dw-not-ours", ArgoInstanceId: testInstance,
	}}
	cmd := &connectorv1.Command{CommandId: "cmd-2", Payload: &connectorv1.Command_ReleaseNamespace{ReleaseNamespace: m}}
	sink := &captureSink{}
	r.reportReleaseNamespace(context.Background(), cmd, m, sink)

	res := lastNamespaceResult(t, sink)
	if res.GetOk() {
		t.Fatal("the connector deleted a namespace it did not create")
	}
	var still corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-not-ours"}, &still); err != nil {
		t.Fatalf("it was deleted anyway: %v", err)
	}
}

// A namespace already gone is a success: dagweave redelivers durable commands, and
// a second delete must not read as a failure and re-open a closed ledger row.
func TestReleaseNamespaceIsIdempotent(t *testing.T) {
	r, _ := runnerWithNamespaces(t, true, nsPrefix)
	m := &connectorv1.ReleaseNamespace{Target: &connectorv1.ResourceTarget{
		Namespace: "dw-already-gone", ArgoInstanceId: testInstance,
	}}
	cmd := &connectorv1.Command{CommandId: "cmd-3", Payload: &connectorv1.Command_ReleaseNamespace{ReleaseNamespace: m}}
	sink := &captureSink{}
	r.reportReleaseNamespace(context.Background(), cmd, m, sink)

	res := lastNamespaceResult(t, sink)
	if !res.GetOk() || res.GetTerminating() {
		t.Fatalf("ack = %+v, want ok and finished for a namespace that is already gone", res)
	}
}

// A namespace held Terminating by a finalizer is a delete that was accepted and
// has not finished. dagweave has to hear the difference: closing the ledger row
// here would record a deletion that never happened.
func TestReleaseNamespaceReportsTerminatingSeparately(t *testing.T) {
	stuck := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name:       "dw-stuck",
		Labels:     map[string]string{ephemeralns.LabelOwner: ephemeralns.OwnerValue},
		Finalizers: []string{"example.com/protect-my-pvc"},
	}}
	r, c := runnerWithNamespaces(t, true, nsPrefix, stuck)
	m := &connectorv1.ReleaseNamespace{Target: &connectorv1.ResourceTarget{
		Namespace: "dw-stuck", ArgoInstanceId: testInstance,
	}}
	cmd := &connectorv1.Command{CommandId: "cmd-4", Payload: &connectorv1.Command_ReleaseNamespace{ReleaseNamespace: m}}
	sink := &captureSink{}
	r.reportReleaseNamespace(context.Background(), cmd, m, sink)

	res := lastNamespaceResult(t, sink)
	if !res.GetOk() || !res.GetTerminating() {
		t.Fatalf("ack = %+v, want ok with terminating set", res)
	}
	var still corev1.Namespace
	if err := c.Get(context.Background(), client.ObjectKey{Name: "dw-stuck"}, &still); err != nil {
		t.Fatalf("the object went despite its finalizer: %v", err)
	}
	if len(still.Finalizers) != 1 {
		t.Errorf("the connector removed a finalizer to force the delete through: %v", still.Finalizers)
	}
}
