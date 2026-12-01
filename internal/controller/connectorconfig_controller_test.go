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

package controller

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
)

var validSpec = connectorv1alpha1.ConnectorConfigSpec{
	DagweaveEndpoint:    "https://api.dagweave.example",
	EnrollmentSecretRef: corev1.SecretReference{Name: "enroll", Namespace: "connector-system"},
}

func TestConnectorConfigReconcile(t *testing.T) {
	tests := []struct {
		name       string
		spec       connectorv1alpha1.ConnectorConfigSpec
		enrolled   *metav1.Condition // what the Runner wrote, nil for nothing yet
		wantReady  metav1.ConditionStatus
		wantReason string
	}{
		{
			name:       "valid config, not enrolled yet",
			spec:       validSpec,
			wantReady:  metav1.ConditionFalse,
			wantReason: "Enrolling",
		},
		{
			name:       "valid config, enrolled",
			spec:       validSpec,
			enrolled:   &metav1.Condition{Type: "Enrolled", Status: metav1.ConditionTrue, Reason: "Enrolled", Message: "connector enrolled with dagweave"},
			wantReady:  metav1.ConditionTrue,
			wantReason: "Configured",
		},
		// A config that parses must not read Ready while every enrolment fails.
		{
			name:       "valid config, enrolment failing",
			spec:       validSpec,
			enrolled:   &metav1.Condition{Type: "Enrolled", Status: metav1.ConditionFalse, Reason: "TokenExpired", Message: "Dagweave rejected the enrolment token"},
			wantReady:  metav1.ConditionFalse,
			wantReason: "TokenExpired",
		},
		{
			name: "missing endpoint",
			spec: connectorv1alpha1.ConnectorConfigSpec{
				EnrollmentSecretRef: corev1.SecretReference{Name: "enroll"},
			},
			wantReady:  metav1.ConditionFalse,
			wantReason: "InvalidConfiguration",
		},
		{
			name: "missing enrollment secret",
			spec: connectorv1alpha1.ConnectorConfigSpec{
				DagweaveEndpoint: "https://api.dagweave.example",
			},
			wantReady:  metav1.ConditionFalse,
			wantReason: "InvalidConfiguration",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newScheme(t)
			cfg := &connectorv1alpha1.ConnectorConfig{
				ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
				Spec:       tt.spec,
			}
			if tt.enrolled != nil {
				cfg.Status.Conditions = []metav1.Condition{*tt.enrolled}
				cfg.Status.Conditions[0].LastTransitionTime = metav1.Now()
			}
			cl := fake.NewClientBuilder().
				WithScheme(s).
				WithObjects(cfg).
				WithStatusSubresource(cfg).
				Build()

			r := &ConnectorConfigReconciler{Client: cl, Scheme: s}
			key := types.NamespacedName{Name: "cluster"}

			if _, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: key}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			var got connectorv1alpha1.ConnectorConfig
			if err := cl.Get(context.Background(), key, &got); err != nil {
				t.Fatalf("Get: %v", err)
			}

			ready := meta.FindStatusCondition(got.Status.Conditions, "Ready")
			if ready == nil {
				t.Fatal("expected Ready condition")
			}
			if ready.Status != tt.wantReady || ready.Reason != tt.wantReason {
				t.Errorf("Ready = %s/%s, want %s/%s", ready.Status, ready.Reason, tt.wantReady, tt.wantReason)
			}

			// Enrollment status is owned by the channel Runner, not the
			// controller: the controller must not write the "Enrolled" condition
			// or touch status.enrolled.
			enrolled := meta.FindStatusCondition(got.Status.Conditions, "Enrolled")
			if tt.enrolled == nil && enrolled != nil {
				t.Errorf("Enrolled condition = %v, want absent (owned by the Runner)", enrolled)
			}
			if tt.enrolled != nil && (enrolled == nil || enrolled.Status != tt.enrolled.Status) {
				t.Errorf("Enrolled condition = %v, want the Runner's %v untouched", enrolled, tt.enrolled)
			}
			if got.Status.Enrolled {
				t.Error("expected status.enrolled to stay false (controller does not write it)")
			}
		})
	}
}
