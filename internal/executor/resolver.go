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

package executor

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/ephemeralns"
	"github.com/dagweave/connector/internal/features"
)

// Resolver maps a Command's ResourceTarget onto the single ArgoConnection that
// serves it. One cluster can host many Argo Workflows instances, each modelled
// by its own ArgoConnection CR, so routing and per-connection feature gating
// both hang off this lookup.
//
// Multi-cluster is out of scope here: dagweave runs one connector
// install per cluster and aggregates across them, so a Resolver only ever sees
// its own cluster's ArgoConnections and never reaches across clusters.
type Resolver interface {
	// Resolve returns the ArgoConnection serving target, or an error when no
	// connection matches (unknown instance or namespace) or more than one does.
	Resolve(ctx context.Context, target *connectorv1.ResourceTarget) (*connectorv1alpha1.ArgoConnection, error)
}

// ClientResolver resolves ArgoConnections by listing them through a
// controller-runtime client. Backed by the manager client, the List is served
// from the shared informer cache, not the apiserver.
type ClientResolver struct {
	Client client.Client
	// Reader answers the ephemeral-namespace serve condition, which has to look at
	// the namespace object itself for the dagweave.io/owner label. It is the
	// manager's uncached API reader: a cached Get would start an informer over
	// every namespace in the cluster, whatever the RBAC says. Nil means the
	// condition can never be satisfied, which is the safe way round.
	Reader client.Reader
}

// NewClientResolver builds a ClientResolver over c. The client's scheme must
// know the connector v1alpha1 GVKs so ArgoConnections decode.
func NewClientResolver(c client.Client) *ClientResolver {
	return &ClientResolver{Client: c}
}

// Resolve finds the ArgoConnection for target using two matching rules:
//
//   - argo_instance_id: when set, only connections whose spec.argoInstanceID
//     equals it are candidates. An id with no matching connection is an
//     unknown-instance error.
//   - namespace: the target namespace must be within the connection's
//     spec.namespaces (an empty list serves every namespace).
//
// Exactly one connection must survive both filters. Zero is an error (unknown
// instance or namespace not served); more than one is an ambiguous-match error,
// which signals overlapping ArgoConnection specs that an operator must fix.
func (r *ClientResolver) Resolve(ctx context.Context, target *connectorv1.ResourceTarget) (*connectorv1alpha1.ArgoConnection, error) {
	if target == nil {
		return nil, fmt.Errorf("resolver: nil resource target")
	}
	instanceID := target.GetArgoInstanceId()
	ns := target.GetNamespace()

	var list connectorv1alpha1.ArgoConnectionList
	if err := r.Client.List(ctx, &list); err != nil {
		return nil, fmt.Errorf("resolver: list ArgoConnections: %w", err)
	}

	// Filter by instance id first so an unknown instance is reported distinctly
	// from a known instance that does not serve the namespace.
	var byInstance []*connectorv1alpha1.ArgoConnection
	for i := range list.Items {
		conn := &list.Items[i]
		if instanceID != "" && conn.Spec.ArgoInstanceID != instanceID {
			continue
		}
		byInstance = append(byInstance, conn)
	}
	if instanceID != "" && len(byInstance) == 0 {
		return nil, fmt.Errorf("resolver: no ArgoConnection for argo instance %q", instanceID)
	}

	var matched []*connectorv1alpha1.ArgoConnection
	for _, conn := range byInstance {
		if ns == "" || connServes(conn.Spec.Namespaces, ns) || r.servesEphemeral(ctx, conn, ns) {
			matched = append(matched, conn)
		}
	}

	switch len(matched) {
	case 1:
		return matched[0], nil
	case 0:
		if instanceID != "" {
			return nil, fmt.Errorf("resolver: argo instance %q does not serve namespace %q", instanceID, ns)
		}
		return nil, fmt.Errorf("resolver: no ArgoConnection serves namespace %q", ns)
	default:
		return nil, fmt.Errorf(
			"resolver: ambiguous target instance=%q namespace=%q matches %d ArgoConnections",
			instanceID, ns, len(matched))
	}
}

// connServes reports whether a connection whose namespaces list is nsList serves
// ns. An empty list means the connection serves every namespace.
func connServes(nsList []string, ns string) bool {
	if len(nsList) == 0 {
		return true
	}
	return slices.Contains(nsList, ns)
}

// servesEphemeral is the third serve condition, and the only reason a namespace
// created seconds ago can ever be dispatched to: spec.namespaces is a static list
// and a generated name will never be in it.
//
// Three things have to be true at once, and all three belong to the operator. The
// feature is on for this connection, the name is under the prefix they authorised,
// and the namespace itself carries dagweave.io/owner, which only the connector
// writes. A namespace dagweave invented but nothing created is not served, so
// nothing here widens what a compromised control plane can reach: it can name a
// namespace under the prefix, which is exactly the set it can already ask to have
// created.
func (r *ClientResolver) servesEphemeral(ctx context.Context, conn *connectorv1alpha1.ArgoConnection, ns string) bool {
	if r.Reader == nil || conn.Spec.EphemeralNamespacePrefix == "" {
		return false
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.EphemeralNamespaces) {
		return false
	}
	if !strings.HasPrefix(ns, conn.Spec.EphemeralNamespacePrefix) {
		return false
	}
	var obj corev1.Namespace
	if err := r.Reader.Get(ctx, client.ObjectKey{Name: ns}, &obj); err != nil {
		return false
	}
	return obj.Labels[ephemeralns.LabelOwner] != ""
}

// ensure ClientResolver satisfies Resolver.
var _ Resolver = (*ClientResolver)(nil)
