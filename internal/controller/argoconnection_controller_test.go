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

// These tests use controller-runtime's fake client and not envtest.
// envtest downloads a real kube-apiserver/etcd, whose prebuilt binaries do not
// run on NixOS; the fake client keeps the reconcile/status logic testable
// without a cluster. Full apiserver-backed integration runs on k3d
// (see the Makefile k3d-* targets).
package controller

import (
	"context"
	"reflect"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
)

func newScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(s); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	return s
}

func TestArgoConnectionReconcile(t *testing.T) {
	s := newScheme(t)
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "conn", Namespace: "default", Generation: 3},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: "argo-a",
			Features:       connectorv1alpha1.FeatureToggles{Submit: true, Status: true},
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(conn).
		WithStatusSubresource(conn).
		Build()

	r := &ArgoConnectionReconciler{Client: cl, Scheme: s}
	key := types.NamespacedName{Name: "conn", Namespace: "default"}

	res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key})
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res != (ctrl.Result{}) {
		t.Errorf("unexpected result: %+v", res)
	}

	var got connectorv1alpha1.ArgoConnection
	if err := cl.Get(context.Background(), key, &got); err != nil {
		t.Fatalf("Get: %v", err)
	}

	if want := []string{"submit", "status"}; !reflect.DeepEqual(got.Status.EnabledFeatures, want) {
		t.Errorf("EnabledFeatures = %v, want %v", got.Status.EnabledFeatures, want)
	}
	if !got.Status.Healthy {
		t.Error("expected Healthy = true")
	}
	if got.Status.LastSyncTime == nil {
		t.Error("expected LastSyncTime to be set")
	}
	ready := meta.FindStatusCondition(got.Status.Conditions, "Ready")
	if ready == nil {
		t.Fatal("expected Ready condition")
	}
	if ready.Status != metav1.ConditionTrue || ready.Reason != "Configured" {
		t.Errorf("Ready = %s/%s, want True/Configured", ready.Status, ready.Reason)
	}
	if ready.ObservedGeneration != 3 {
		t.Errorf("Ready.ObservedGeneration = %d, want 3", ready.ObservedGeneration)
	}
}

func TestArgoConnectionReconcileNotFound(t *testing.T) {
	s := newScheme(t)
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	r := &ArgoConnectionReconciler{Client: cl, Scheme: s}

	res, err := r.Reconcile(context.Background(), reconcile.Request{
		NamespacedName: types.NamespacedName{Name: "missing", Namespace: "default"},
	})
	if err != nil {
		t.Fatalf("expected nil error for not-found, got %v", err)
	}
	if res != (ctrl.Result{}) {
		t.Errorf("unexpected result: %+v", res)
	}
}
