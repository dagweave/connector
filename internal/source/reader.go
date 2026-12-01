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

package source

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// SourceIDLabel is the label an operator puts on a source Secret to bind it to a
// dagweave source id. The connector resolves a SourceRef.source_id by finding
// the single Secret in its own namespace carrying this label with that value.
//
// Resolving by an operator-applied label, not by a name the control plane
// supplies, means only Secrets the operator has explicitly blessed as sources are
// reachable, so a compromised control plane cannot point a SourceRef at an
// arbitrary Secret in the namespace.
const SourceIDLabel = "sources.connector.dagweave.io/id"

// Feature "sources": namespaced, because a cluster-scoped list here would hand over every Secret in the cluster.

// +kubebuilder:rbac:groups="",namespace=connector-system,resources=secrets,verbs=list

// Item is one enumerated item's preview: an opaque id (echoed back on a later
// GetSourceItem) and a few display columns. It never carries the full row.
type Item struct {
	ID      string
	Preview map[string]string
}

// Reader answers the connector's source read commands by resolving a SourceRef
// to its operator-provisioned Secret (creds + non-secret config, Option A),
// connecting read-only, and reading a bounded, parameterized result. It holds
// the manager's k8s client (to fetch the source Secret) and the connector's own
// namespace (where source Secrets live).
type Reader struct {
	client    client.Reader
	namespace string
}

// NewReader builds a Reader over the manager's uncached reader, scoped to the connector's own namespace (POD_NAMESPACE). An empty namespace refuses every read: there is nowhere to look for a source Secret.
func NewReader(c client.Reader, namespace string) *Reader {
	return &Reader{client: c, namespace: namespace}
}

// ListSourceItems resolves src to its operator-provisioned Secret, connects read-only and reads one bounded page; cursor pages, and a non-empty query is refused because author-supplied filtering is not supported yet.
func (r *Reader) ListSourceItems(ctx context.Context, src *connectorv1.SourceRef, cursor, query string) (items []Item, next string, err error) {
	// The reader is the perimeter boundary between the drivers and the channel:
	// any driver error crossing here is stripped to a generic, non-sensitive
	// message for dagweave while the detailed cause (host, table, DB error) is kept
	// for the connector's local logs only. See error.go.
	defer func() { err = wrapPerimeter(msgListFailed, err) }()

	// Refused before the Secret is resolved, so a filtered read touches nothing.
	if query != "" {
		return nil, "", errQueryUnsupported
	}

	if src.GetSourceType() == sourceTypeS3 {
		cfg, err := r.resolveS3(ctx, src)
		if err != nil {
			return nil, "", err
		}
		api, err := openS3(cfg)
		if err != nil {
			return nil, "", err
		}
		return cfg.list(ctx, api, cursor)
	}

	cfg, err := r.resolvePostgres(ctx, src)
	if err != nil {
		return nil, "", err
	}
	pool, err := openPool(ctx, cfg)
	if err != nil {
		return nil, "", err
	}
	defer pool.Close()
	return cfg.list(ctx, pool, cursor)
}

// GetSourceItem fetches one selected item from the source named by src. It
// dispatches on the source type. itemID is the untrusted, opaque key echoed from
// a prior preview: for Postgres it is bound as a query parameter (never
// interpolated); for S3 it is validated against the configured prefix before any
// object is touched.
func (r *Reader) GetSourceItem(ctx context.Context, src *connectorv1.SourceRef, itemID string) (itemJSON []byte, err error) {
	// Perimeter boundary: strip the detailed cause to a generic message for
	// dagweave while keeping it for local logs only. See error.go.
	defer func() { err = wrapPerimeter(msgGetFailed, err) }()

	if src.GetSourceType() == sourceTypeS3 {
		cfg, err := r.resolveS3(ctx, src)
		if err != nil {
			return nil, err
		}
		api, err := openS3(cfg)
		if err != nil {
			return nil, err
		}
		return cfg.get(ctx, api, itemID)
	}

	cfg, err := r.resolvePostgres(ctx, src)
	if err != nil {
		return nil, err
	}
	pool, err := openPool(ctx, cfg)
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	return cfg.get(ctx, pool, itemID)
}

// resolvePostgres maps a SourceRef to a validated pgConfig. The connector is
// authoritative on type: a SourceRef claiming a non-postgres type is refused
// (this driver serves Postgres only). The source id is resolved to exactly one
// operator-blessed Secret in the connector's namespace, and that Secret's data
// is parsed and identifier-allowlist-validated by parsePGConfig.
func (r *Reader) resolvePostgres(ctx context.Context, src *connectorv1.SourceRef) (pgConfig, error) {
	if src == nil {
		return pgConfig{}, fmt.Errorf("source: nil source ref")
	}
	if t := src.GetSourceType(); t != "" && t != sourceTypePostgres {
		return pgConfig{}, fmt.Errorf("source: unsupported source type %q (connector serves postgres only)", t)
	}
	data, err := r.resolveSecret(ctx, src)
	if err != nil {
		return pgConfig{}, err
	}
	return parsePGConfig(data)
}

// resolveS3 maps a SourceRef to a validated s3Config, resolving the source id to
// exactly one operator-blessed Secret in the connector's namespace and parsing
// its non-secret config + read credentials (Option A). The bucket and prefix come
// only from that Secret, never from dagweave or the author.
func (r *Reader) resolveS3(ctx context.Context, src *connectorv1.SourceRef) (s3Config, error) {
	data, err := r.resolveSecret(ctx, src)
	if err != nil {
		return s3Config{}, err
	}
	return parseS3Config(data)
}

// resolveSecret finds the single operator-blessed source Secret for a SourceRef
// and returns its data. It is the shared choke point both drivers resolve
// through: the source id is matched by the operator-applied SourceIDLabel in the
// connector's own namespace, and exactly one match is required (zero or many is
// an operator error, not a guess). It returns only the Secret's data map; each
// driver parses and validates that data for its own type.
func (r *Reader) resolveSecret(ctx context.Context, src *connectorv1.SourceRef) (map[string][]byte, error) {
	if src == nil {
		return nil, fmt.Errorf("source: nil source ref")
	}
	if r.namespace == "" {
		return nil, fmt.Errorf("source: connector namespace unknown; cannot locate source Secret")
	}
	sourceID := src.GetSourceId()
	if sourceID == "" {
		return nil, fmt.Errorf("source: empty source id")
	}

	var secrets corev1.SecretList
	// This selector is the control, not the RBAC under it: the grant is namespace-wide. docs/security.md.
	if err := r.client.List(ctx, &secrets,
		client.InNamespace(r.namespace),
		client.MatchingLabels{SourceIDLabel: sourceID},
	); err != nil {
		return nil, fmt.Errorf("source: list source secrets: %w", err)
	}
	switch len(secrets.Items) {
	case 0:
		// This log line is the only place the operator ever learns what to fix, so it names the label and where it looked.
		return nil, fmt.Errorf("source: no registered source Secret for id %q: no Secret in namespace %q carries the label %s with that value",
			sourceID, r.namespace, SourceIDLabel)
	case 1:
		return secrets.Items[0].Data, nil
	default:
		return nil, fmt.Errorf("source: %d source Secrets match id %q; expected exactly one",
			len(secrets.Items), sourceID)
	}
}
