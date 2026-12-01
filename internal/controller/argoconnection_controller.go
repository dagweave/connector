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
	"github.com/dagweave/connector/internal/features"
)

// ArgoConnectionReconciler reconciles a ArgoConnection object.
type ArgoConnectionReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// Own CRDs. The connector reads ArgoConnection objects and writes only their status. A connection that could patch its own feature toggles would be authorizing itself, which the executor allowlist refuses.
// +kubebuilder:rbac:groups=connector.dagweave.com,resources=argoconnections,verbs=get;list;watch
// +kubebuilder:rbac:groups=connector.dagweave.com,resources=argoconnections/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=connector.dagweave.com,resources=argoconnections/finalizers,verbs=update

// The RBAC below is grouped per feature so the Helm chart can install only the
// rules for enabled features (least privilege). controller-gen merges them
// into the single manager-role for the kustomize path.

// Feature "submit": apply Argo workflow resources into the target namespaces.
// +kubebuilder:rbac:groups=argoproj.io,resources=workflows;workflowtemplates;cronworkflows,verbs=get;list;watch;create;update;patch;delete
// Retrying a run deletes the pods of the nodes Argo resets.
// +kubebuilder:rbac:groups="",resources=pods,verbs=delete

// Feature "status": read workflow state and the DB-offload secret/configmap.
// +kubebuilder:rbac:groups=argoproj.io,resources=workflows;workflowtemplates;cronworkflows,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;list;watch

// Feature "artifacts": get the artifact-repo and DB-offload credential Secrets by name through the uncached API reader, which is why no list or watch is needed.

// +kubebuilder:rbac:groups="",resources=secrets,verbs=get

// Reconcile computes the enabled feature set from the ArgoConnection spec and
// records it, together with a Ready condition, on the resource status.
//
// It does not apply or watch Argo resources: applying workflows,
// collecting status/logs and reading artifacts are handled elsewhere. See the
// seam comment below for where the per-feature controllers attach.
func (r *ArgoConnectionReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var conn connectorv1alpha1.ArgoConnection
	if err := r.Get(ctx, req.NamespacedName, &conn); err != nil {
		// Not found: the object was deleted. Nothing to do.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	enabled := features.FromToggles(conn.Spec.Features).Names()
	log.Info("reconciling ArgoConnection", "argoInstanceID", conn.Spec.ArgoInstanceID, "enabledFeatures", enabled)

	// SEAM: per-feature controllers/informers attach here, starting
	// only the controllers whose feature is enabled (submit/status/logs/
	// artifacts) so a disabled feature runs no reconcile loop.

	now := metav1.Now()
	conn.Status.EnabledFeatures = enabled
	conn.Status.LastSyncTime = &now
	conn.Status.Healthy = true
	meta.SetStatusCondition(&conn.Status.Conditions, metav1.Condition{
		Type:               "Ready",
		Status:             metav1.ConditionTrue,
		Reason:             reasonConfigured,
		Message:            "ArgoConnection configuration accepted",
		ObservedGeneration: conn.Generation,
	})

	if err := r.Status().Update(ctx, &conn); err != nil {
		if apierrors.IsConflict(err) {
			// Another writer won the race; requeue to retry with fresh state.
			// Result.Requeue is deprecated in favour of RequeueAfter, and a
			// conflict clears on the next read, so this is the shortest delay
			// that is still a delay and not a hot loop.
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, err
	}

	return ctrl.Result{}, nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *ArgoConnectionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&connectorv1alpha1.ArgoConnection{}).
		Named("argoconnection").
		Complete(r)
}
