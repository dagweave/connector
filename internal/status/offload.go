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

package status

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Argo offloads large workflow node status to a SQL database instead of keeping
// it inline on the Workflow object. When it does, status.nodes is cleared and
// status.offloadNodeStatusVersion is set to a hash identifying the current
// offloaded row. This package reads that row back so dagweave still sees nodes.
//
// Schema this code is written against (Argo v3.7 persist/sqldb NodeOffloadRepo,
// Postgres flavour). The table name defaults to "argo_workflows" and is the same
// table Argo's own offload repository writes:
//
//	CREATE TABLE argo_workflows (
//	    clustername varchar(64)  NOT NULL,   -- Argo persistence "clusterName" (default "default")
//	    uid         varchar(128) NOT NULL,   -- Workflow metadata.uid
//	    version     varchar(64)  NOT NULL,   -- matches status.offloadNodeStatusVersion
//	    nodes       jsonb        NOT NULL,   -- JSON-encoded wfv1.Nodes (map[nodeID]NodeStatus)
//	    updatedat   timestamp    NOT NULL DEFAULT now(),
//	    PRIMARY KEY (clustername, uid, version)
//	);
//
// The (clustername, uid, version) tuple is the primary key, so the exact row is
// addressed by the workflow's uid and its offloadNodeStatusVersion; there is no
// need to sort, because the version is not monotonic (it is a content hash).
const (
	defaultOffloadTable   = "argo_workflows"
	defaultOffloadCluster = "default"
)

// OffloadReader reads offloaded Argo node status out of Argo's persistence DB.
// It is an interface so the Postgres implementation can be swapped for a fake in
// tests and so an ArgoConnection without a databaseOffloadRef needs no reader.
type OffloadReader interface {
	// ReadNodes returns the offloaded node status for the workflow identified by
	// uid at the given offload version. It returns (nil, nil) when there is no
	// matching row, so callers can fall back to whatever is inline on the object.
	ReadNodes(ctx context.Context, uid, version string) (wfv1.Nodes, error)
}

// offloadTablePattern matches a plain, unqualified SQL identifier. The offload
// table name is interpolated into the query (it cannot be bound), so it is
// constrained to this shape.
var offloadTablePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// pgxQuerier is the narrow slice of *pgxpool.Pool the reader needs. Depending on
// it (rather than the concrete pool) keeps the reader unit-testable with a fake
// that returns a canned pgx.Row, so tests never require a live database.
type pgxQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// PostgresOffloadReader reads offloaded node status from a Postgres database
// using Argo's own offload table layout (see the package-level schema comment).
type PostgresOffloadReader struct {
	q       pgxQuerier
	table   string
	cluster string
}

// NewPostgresOffloadReader builds a reader over q. An empty table or cluster
// falls back to Argo's defaults ("argo_workflows" / "default").
func NewPostgresOffloadReader(q pgxQuerier, table, cluster string) *PostgresOffloadReader {
	// The table name is interpolated into SQL (it cannot be a bind parameter), so
	// constrain it to a plain SQL identifier and fall back to the default on
	// anything else. This is defense-in-depth behind the executor's GVK allowlist
	// (which prevents dagweave from crafting ArgoConnections/offload refs).
	if table == "" || !offloadTablePattern.MatchString(table) {
		table = defaultOffloadTable
	}
	if cluster == "" {
		cluster = defaultOffloadCluster
	}
	return &PostgresOffloadReader{q: q, table: table, cluster: cluster}
}

// ReadNodes fetches and decodes the offloaded nodes JSON for (uid, version).
func (r *PostgresOffloadReader) ReadNodes(ctx context.Context, uid, version string) (wfv1.Nodes, error) {
	if uid == "" || version == "" {
		return nil, nil
	}
	// #nosec G201 -- table is operator-controlled config, never user input, and
	// is only ever an identifier; the addressing values are bound parameters.
	query := fmt.Sprintf("SELECT nodes FROM %s WHERE clustername=$1 AND uid=$2 AND version=$3", r.table)

	var nodesJSON []byte
	err := r.q.QueryRow(ctx, query, r.cluster, uid, version).Scan(&nodesJSON)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, nil
	case err != nil:
		return nil, fmt.Errorf("status: query offloaded nodes (uid=%s version=%s): %w", uid, version, err)
	}

	var nodes wfv1.Nodes
	if err := json.Unmarshal(nodesJSON, &nodes); err != nil {
		return nil, fmt.Errorf("status: decode offloaded nodes (uid=%s version=%s): %w", uid, version, err)
	}
	return nodes, nil
}

var _ OffloadReader = (*PostgresOffloadReader)(nil)

// errOffloadNoPassword is the refusal when an assembled offload Secret carries
// no "password" key at all. Argo 4.1 can reach its own persistence database on a
// token instead (persistence.postgresql.awsRDSToken for AWS RDS IAM,
// .azureToken for Entra ID), minted per connection off the controller pod's
// ambient cloud credential. The connector has no such credential and mints
// nothing, so it names the missing key rather than dialling with an empty
// password and forwarding whatever Postgres says about it.
var errOffloadNoPassword = errors.New(
	"status: offload secret has no 'password'; the connector cannot mint AWS RDS IAM or Entra ID tokens, so set 'password' (empty value to mean none) or a full 'dsn'")

// newPostgresOffloadReaderFromSecret builds a live Postgres reader from the data
// of the Secret an ArgoConnection.databaseOffloadRef points at.
//
// Supported keys:
//   - "dsn": a full connection string (postgres://user:pass@host:port/db?...).
//     When present it is used as-is.
//   - otherwise assembled from "host", "port", "username", "password",
//     "database" and optional "sslmode" (default "disable"). "password" has to
//     be there; see errOffloadNoPassword for the cluster where it is not.
//   - "table":       overrides the offload table name (default "argo_workflows").
//   - "clustername": overrides Argo's cluster name (default "default").
func newPostgresOffloadReaderFromSecret(ctx context.Context, data map[string][]byte) (OffloadReader, error) {
	dsn, err := offloadDSN(data)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("status: connect offload database: %w", err)
	}
	return NewPostgresOffloadReader(pool, string(data["table"]), string(data["clustername"])), nil
}

// offloadDSN derives a Postgres DSN from the Secret data, preferring an explicit
// "dsn" key and otherwise assembling one from discrete connection fields.
func offloadDSN(data map[string][]byte) (string, error) {
	if dsn := string(data["dsn"]); dsn != "" {
		return dsn, nil
	}
	host := string(data["host"])
	if host == "" {
		return "", errors.New("status: offload secret missing 'dsn' and 'host'")
	}
	// Present and empty is a server that wants no password; absent is one we cannot reach.
	if _, ok := data["password"]; !ok {
		return "", errOffloadNoPassword
	}
	port := string(data["port"])
	if port == "" {
		port = "5432"
	}
	sslmode := string(data["sslmode"])
	if sslmode == "" {
		// Default to an encrypted connection; the DB carries workflow status and
		// the DSN carries credentials. Operators can set sslmode explicitly
		// (including "disable") in the offload Secret when appropriate.
		sslmode = "require"
	}
	u := &url.URL{
		Scheme:   "postgres",
		Host:     host + ":" + port,
		Path:     "/" + string(data["database"]),
		User:     url.UserPassword(string(data["username"]), string(data["password"])),
		RawQuery: "sslmode=" + sslmode,
	}
	return u.String(), nil
}
