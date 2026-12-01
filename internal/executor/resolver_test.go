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

// spec.namespaces is a static list, so a namespace created seconds ago will never
// be in it. The third serve condition is what lets one be dispatched to at all,
// and it needs three things at once: the feature on, the name under the operator's
// prefix, and the namespace carrying the label only the connector writes. These
// tests take each away in turn.
package executor

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/ephemeralns"
)

// ephemeralResolver wires a resolver over one connection whose gates the test sets.
func ephemeralResolver(t *testing.T, enabled bool, prefix string, ns *corev1.Namespace) *ClientResolver {
	t.Helper()
	s := testScheme(t)
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo-a", Namespace: "default"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:           "inst-1",
			Namespaces:               []string{"prod"},
			EphemeralNamespacePrefix: prefix,
			Features:                 connectorv1alpha1.FeatureToggles{Submit: true, EphemeralNamespaces: enabled},
		},
	}
	b := fake.NewClientBuilder().WithScheme(s).WithObjects(conn)
	if ns != nil {
		b = b.WithObjects(ns)
	}
	c := b.Build()
	return &ClientResolver{Client: c, Reader: c}
}

// dagweaveOwned is a namespace the connector created.
func dagweaveOwned(name string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
		Name: name, Labels: map[string]string{ephemeralns.LabelOwner: ephemeralns.OwnerValue},
	}}
}

func resolve(t *testing.T, r *ClientResolver, ns string) error {
	t.Helper()
	_, err := r.Resolve(context.Background(), &connectorv1.ResourceTarget{Namespace: ns, ArgoInstanceId: "inst-1"})
	return err
}

// All three conditions met: the namespace is served even though nobody could have
// listed it in spec.namespaces.
func TestResolveServesAnEphemeralNamespace(t *testing.T) {
	r := ephemeralResolver(t, true, "dw-", dagweaveOwned("dw-run-abc"))
	if err := resolve(t, r, "dw-run-abc"); err != nil {
		t.Fatalf("a dagweave-created namespace under the prefix was refused: %v", err)
	}
}

// THE refusal. A namespace under the prefix that the connector did not create is
// not served, so naming one buys a compromised control plane nothing.
func TestResolveRefusesANamespaceWithoutTheOwnerLabel(t *testing.T) {
	plain := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "dw-someone-elses"}}
	r := ephemeralResolver(t, true, "dw-", plain)
	if err := resolve(t, r, "dw-someone-elses"); err == nil {
		t.Fatal("a namespace with no dagweave.io/owner label was served")
	}
}

// Outside the prefix is outside what the operator authorised, label or no label.
func TestResolveRefusesOutsideThePrefix(t *testing.T) {
	r := ephemeralResolver(t, true, "dw-", dagweaveOwned("kube-system"))
	if err := resolve(t, r, "kube-system"); err == nil {
		t.Fatal("a labelled namespace outside the prefix was served")
	}
}

// The feature toggle closes it too, whatever the labels say.
func TestResolveRefusesWhenTheFeatureIsOff(t *testing.T) {
	r := ephemeralResolver(t, false, "dw-", dagweaveOwned("dw-run-abc"))
	if err := resolve(t, r, "dw-run-abc"); err == nil {
		t.Fatal("an ephemeral namespace was served with the feature toggled off")
	}
}

// This is the state every install is in until somebody changes it, and it must
// behave exactly as it did before the condition existed.
func TestResolveIsUnchangedWithNoPrefix(t *testing.T) {
	r := ephemeralResolver(t, true, "", dagweaveOwned("dw-run-abc"))
	if err := resolve(t, r, "dw-run-abc"); err == nil {
		t.Fatal("a namespace outside spec.namespaces was served with no prefix configured")
	}
	if err := resolve(t, r, "prod"); err != nil {
		t.Fatalf("the static list stopped working: %v", err)
	}
}

// A resolver with no uncached reader cannot check the label, so it must not serve
// on the prefix alone.
func TestResolveWithoutAReaderNeverServesEphemeral(t *testing.T) {
	r := ephemeralResolver(t, true, "dw-", dagweaveOwned("dw-run-abc"))
	r.Reader = nil
	if err := resolve(t, r, "dw-run-abc"); err == nil {
		t.Fatal("the ephemeral condition passed with no reader to check the label with")
	}
}
