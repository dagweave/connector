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
	"time"

	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
)

// Ready-condition reasons shared across the connector's controllers.
const (
	reasonConfigured           = "Configured"
	reasonInvalidConfiguration = "InvalidConfiguration"
	reasonEnrolling            = "Enrolling"
)

// ConnectorConfigReconciler reconciles a ConnectorConfig object.
type ConnectorConfigReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// The chart installs this spec and the controller only reads it. Both writers, here and the channel Runner, go through the status subresource below.
// +kubebuilder:rbac:groups=connector.dagweave.com,resources=connectorconfigs,verbs=get;list;watch
// +kubebuilder:rbac:groups=connector.dagweave.com,resources=connectorconfigs/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=connector.dagweave.com,resources=connectorconfigs/finalizers,verbs=update

// Reconcile validates the cluster-wide ConnectorConfig and records a Ready
// condition reflecting whether the config is well-formed and the connector
// has enrolled.
//
// Enrollment status ownership: the controller owns only the "Ready" condition.
// The outbound channel Runner is the sole writer of the enrollment fields
// (status.enrolled, status.connectorID, status.connectorVersion) and the
// "Enrolled" condition, which it sets after a successful enrollment handshake.
// Splitting ownership this way means the two writers never contend for the same
// field: the controller updates status from a fresh read, so it preserves the
// Runner's enrollment fields, and status updates use optimistic concurrency so
// a concurrent write is retried and not clobbered.
func (r *ConnectorConfigReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var cfg connectorv1alpha1.ConnectorConfig
	if err := r.Get(ctx, req.NamespacedName, &cfg); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Singleton semantics are enforced loosely: we reconcile whichever
	// ConnectorConfig exists and do not fail if several are present. dagweave
	// treats one per cluster as canonical.

	// Validate the minimal fields the outbound channel needs. Presence, not
	// reachability: contacting dagweave and reading the Secret is the
	// channel Runner's job.
	var reason, message string
	valid := true
	switch {
	case cfg.Spec.DagweaveEndpoint == "":
		valid, reason, message = false, reasonInvalidConfiguration, "spec.dagweaveEndpoint is required"
	case cfg.Spec.EnrollmentSecretRef.Name == "":
		valid, reason, message = false, reasonInvalidConfiguration, "spec.enrollmentSecretRef.name is required"
	default:
		reason, message = reasonConfigured, "ConnectorConfig accepted and the connector is enrolled"
	}
	// Ready also waits on the Runner's Enrolled condition, so a failing enrolment
	// shows here instead of a config that merely parses reading as healthy.
	if valid {
		switch enrolled := meta.FindStatusCondition(cfg.Status.Conditions, "Enrolled"); {
		case enrolled == nil:
			valid, reason, message = false, reasonEnrolling, "waiting for the connector to enrol with Dagweave"
		case enrolled.Status != metav1.ConditionTrue:
			valid, reason, message = false, enrolled.Reason, enrolled.Message
		}
	}

	readyStatus := metav1.ConditionTrue
	if !valid {
		readyStatus = metav1.ConditionFalse
	}
	meta.SetStatusCondition(&cfg.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             readyStatus,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: cfg.Generation,
	})

	// The "Enrolled" condition and status.enrolled/connectorID/connectorVersion
	// are owned by the channel Runner, which sets them after it enrolls with
	// dagweave. The controller leaves them untouched.

	log.Info("reconciling ConnectorConfig", "endpoint", cfg.Spec.DagweaveEndpoint, "valid", valid)

	if err := r.Status().Update(ctx, &cfg); err != nil {
		if apierrors.IsConflict(err) {
			// Another writer won the race. Result.Requeue is deprecated in
			// favour of RequeueAfter, and a conflict clears on the next read,
			// so this is the shortest delay that is still a delay and not a
			// hot loop.
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ConnectorConfigReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&connectorv1alpha1.ConnectorConfig{}).
		Named("connectorconfig").
		Complete(r)
}
