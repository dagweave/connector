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

package channel

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
)

const (
	// traceIDAnnotation is what Argo's controller writes onto a Workflow the
	// first time it moves the workflow's phase, and only when a tracing span
	// context is live. Its presence on a finished workflow is the controller's
	// own answer to "am I tracing", which beats any reading we could take of its
	// configuration. Spelled out rather than imported because the constant lives
	// in workflow/common, which drags in most of Argo, and because the pinned
	// module predates it.
	traceIDAnnotation = "workflows.argoproj.io/trace-id"

	// completedLabel selects workflows Argo has finished with. A workflow the
	// controller has not touched yet carries no trace id either, and reading
	// that as "tracing is off" would be wrong.
	completedLabel = "workflows.argoproj.io/completed"

	// traceScanLimit caps one page of workflow metadata per namespace. Enough to
	// be confident, small enough to run every heartbeat.
	traceScanLimit = 50
)

// tracingState reports whether Argo is exporting spans for the workflows in
// these namespaces.
//
// Tracing is off in a stock Argo install and is switched on by putting an OTLP
// endpoint in the controller's own environment, so there is nothing in the
// cluster's Argo configuration the connector could read without first guessing
// which Deployment the controller is and in which namespace. The trace id Argo
// stamps on a finished workflow needs neither guess and no extra permission:
// the connector already watches these workflows.
//
// The scan looks at one page of finished workflows per namespace, and it can only
// ever answer half the question. Finding no trace id across the page is evidence
// tracing is off: the controller is not even creating spans. Finding one proves
// only that the controller has a tracer, not that it has an exporter. Argo builds
// the TracerProvider whether or not an endpoint is configured, the default sampler
// samples, and the operator stamps the annotation for any valid span context, so
// against v4.1.0 (argo-workflows@fd8faa158) every install that has finished a
// workflow carries trace ids whether it exports them or not.
//
// So this never returns ENABLED. The evidence cannot carry it, and claiming it
// would tell an operator whose controller exported nothing that their backend URL
// was the only thing left to configure. Answering it properly means reading the
// controller's own environment, which needs a guess about which Deployment that
// is and a grant to match, and neither is worth it for a verdict this cosmetic.
func tracingState(ctx context.Context, r client.Reader, namespaces []string) connectorv1.TracingState {
	seen := false
	for _, ns := range namespaces {
		list := &metav1.PartialObjectMetadataList{}
		list.SetGroupVersionKind(argo.GroupVersion.WithKind("WorkflowList"))
		err := r.List(ctx, list,
			client.InNamespace(ns),
			client.MatchingLabels{completedLabel: "true"},
			client.Limit(traceScanLimit),
		)
		if err != nil {
			continue
		}
		for i := range list.Items {
			if list.Items[i].Annotations[traceIDAnnotation] != "" {
				// A tracer, not an exporter. No verdict either way.
				return connectorv1.TracingState_TRACING_STATE_UNSPECIFIED
			}
			seen = true
		}
	}
	if !seen {
		return connectorv1.TracingState_TRACING_STATE_UNSPECIFIED
	}
	return connectorv1.TracingState_TRACING_STATE_DISABLED
}
