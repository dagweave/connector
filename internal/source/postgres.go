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

// Package source teaches the connector to read a user's connected data sources (a
// Postgres table today) so an author can pick a sample record for a test run. It
// is the driver side of the connector's data-source feature.
//
// Everything here upholds four invariants: reads are read-only, use a
// least-privilege operator-provisioned credential, are paged, and are
// size-bounded. The credential and the non-secret connection config (host, table,
// column allowlist) both live in a k8s Secret inside the user's cluster: dagweave
// sends only a SourceRef (a source id), never a host, table, column or password.
// The identifiers the driver puts into SQL (the table and column names) come only
// from that operator-provided config and are validated against a strict
// identifier allowlist before use; the author never supplies them and no
// untrusted value is ever concatenated into a query. The only untrusted value
// that reaches a query at all is the opaque item_id on GetSourceItem, and it is
// always a bound $1 parameter.
package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Bounds. Each is a separate control (paged and size-bounded): a page never
// exceeds maxPageItems rows, a preview never exceeds maxPreviewCols columns, a
// preview value is truncated to maxPreviewValueLen runes so the paged list that
// transits dagweave stays thin, and one fetched item's JSON is capped at
// maxItemJSONBytes so an oversized record cannot trigger an unbounded transfer
// out of the cluster.
const (
	maxPageItems       = 50
	maxPreviewCols     = 20
	maxPreviewValueLen = 256
	maxItemJSONBytes   = 256 * 1024
)

// Read bounds (size-bounded, plus a per-read deadline). A single read must not
// pin a DB connection or exhaust the connector: every query runs under a
// per-command deadline (readTimeout) and a server-side statement_timeout, so a
// slow or huge query is cancelled and does not hang on the long-lived session
// context (dagweave's own 20s deadline does not propagate down to the connector).
const (
	readTimeout        = 15 * time.Second
	statementTimeoutMS = "15000" // milliseconds; mirrors readTimeout for the server side
)

// readContext derives a per-read, cancellable context bounded by readTimeout from
// the (long-lived) session context, so a single slow query can actually be
// cancelled by the connector instead of running unbounded.
func readContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, readTimeout)
}

// sourceTypePostgres is the only source type this driver serves.
const sourceTypePostgres = "postgres"

// Source Secret data keys. The credential and non-secret connection config both
// live in the operator-provisioned Secret (Option A); dagweave sends neither.
const (
	keyHost           = "host"
	keyPort           = "port"
	keyDatabase       = "database"
	keyUsername       = "username"
	keyPassword       = "password"
	keySSLMode        = "sslmode"
	keyTable          = "table"
	keyIDColumn       = "id_column"
	keyPreviewColumns = "preview_columns"
)

// identRE matches one plain SQL identifier: a letter or underscore followed by
// letters, digits or underscores. Every part of every name from the source
// config must match this before it is placed in SQL. It is the injection
// control: a part is validated against this allowlist and double-quoted
// (pgx.Identifier.Sanitize) before use, so a config value carrying SQL
// metacharacters is rejected outright and never escaped. Values (item_id, limit,
// offset) are not validated here; they are always bound parameters.
//
// A name in the Secret is one or two of these parts, and the two characters that
// hold them together (the "." between schema and table, the pair of quotes that
// asks for a case-sensitive part) are consumed by parseIdent/parseTableName and
// never reach a query. The character set that crosses into SQL is exactly this
// one either way.
var identRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// pgConfig is a Postgres source's full connection + shape, parsed from the k8s
// Secret the source resolves to. table, idColumn and previewColumns are the
// operator-provided identifier allowlist; user/password are the least-privilege
// read credential. Nothing here comes from dagweave or the author.
type pgConfig struct {
	host     string
	port     string
	database string
	sslmode  string
	user     string
	password string

	// schema qualifies table when the operator wrote it qualified. Empty leaves
	// the name to the role's search_path, which is what every source did before.
	schema string
	// table is the single readable table for this source (an allowlisted ident).
	table string
	// idColumn is the primary-key column: the deterministic sort key for paging
	// and the parameterized lookup key for GetSourceItem (an allowlisted ident).
	idColumn string
	// previewColumns are the display columns returned in a list preview (each an
	// allowlisted ident). Never the full row; that is GetSourceItem's job.
	previewColumns []string
}

// parsePGConfig reads a source Secret's data into a validated pgConfig. It is
// the single choke point where the operator's identifier allowlist is enforced:
// a missing required field or an identifier that is not a plain SQL identifier
// is a hard error, so no unvetted name can reach a query. Secret keys:
//
//	host, port(=5432), database, username, password, sslmode(=require)
//	table            - the table to enumerate, optionally schema-qualified
//	                   as schema.table                    (required, identifiers)
//	id_column        - the primary-key column            (required, identifier)
//	preview_columns  - comma-separated display columns    (required, identifiers,
//	                   and must include id_column, whose value crosses regardless)
func parsePGConfig(data map[string][]byte) (pgConfig, error) {
	get := func(k string) string { return strings.TrimSpace(string(data[k])) }

	c := pgConfig{
		host:     get(keyHost),
		port:     get(keyPort),
		database: get(keyDatabase),
		sslmode:  get(keySSLMode),
		user:     get(keyUsername),
		password: get(keyPassword),
		table:    get(keyTable),
		idColumn: get(keyIDColumn),
	}
	for col := range strings.SplitSeq(get(keyPreviewColumns), ",") {
		if col = strings.TrimSpace(col); col != "" {
			c.previewColumns = append(c.previewColumns, col)
		}
	}
	if c.port == "" {
		c.port = "5432"
	}
	if c.sslmode == "" {
		// Default to an encrypted connection; the source holds user data and
		// the DSN carries the read credential. Operators may set sslmode explicitly
		// (including "disable") in the source Secret when appropriate.
		c.sslmode = "require"
	}

	// Required connection fields.
	for k, v := range map[string]string{
		keyHost: c.host, keyDatabase: c.database, keyUsername: c.user,
		keyTable: c.table, keyIDColumn: c.idColumn,
	} {
		if v == "" {
			return pgConfig{}, configError(k, fmt.Errorf("source: postgres config missing %q", k))
		}
	}
	if len(c.previewColumns) == 0 {
		return pgConfig{}, configError(keyPreviewColumns, errors.New("source: postgres config missing 'preview_columns'"))
	}
	if len(c.previewColumns) > maxPreviewCols {
		return pgConfig{}, configError(keyPreviewColumns, fmt.Errorf("source: postgres config has %d preview columns, max %d",
			len(c.previewColumns), maxPreviewCols))
	}

	// Identifier allowlist: the table (optionally schema-qualified) and every
	// column must parse as plain SQL identifiers. This rejects an operator
	// misconfiguration or any attempt to smuggle SQL through a name before it is
	// ever quoted into a query. Parsing also resolves each name's case the way
	// Postgres would, so what is stored here is what the server has.
	var err error
	if c.schema, c.table, err = parseTableName(c.table); err != nil {
		return pgConfig{}, configError(keyTable, err)
	}
	if c.idColumn, err = parseIdent(keyIDColumn, c.idColumn); err != nil {
		return pgConfig{}, configError(keyIDColumn, err)
	}
	for i, col := range c.previewColumns {
		if c.previewColumns[i], err = parseIdent("preview column", col); err != nil {
			return pgConfig{}, configError(keyPreviewColumns, err)
		}
	}

	// The id value crosses regardless, so preview_columns understates what leaves unless it names the id column too.
	if !c.previewSet()[c.idColumn] {
		return pgConfig{}, configError(keyPreviewColumns, fmt.Errorf("source: id_column %q must also be listed in 'preview_columns'; "+
			"its value always crosses to dagweave as the opaque item key, so add it to preview_columns "+
			"or key the source on a column you are willing to send", c.idColumn))
	}
	return c, nil
}

// parseIdent resolves one name the operator wrote into the identifier Postgres
// actually holds, by the rule Postgres documents for its own parser: an unquoted
// name is folded to lower case, a double-quoted one keeps its case. So `Orders`
// finds the table `CREATE TABLE Orders` made, and `"Orders"` finds the one
// `CREATE TABLE "Orders"` made, which is the distinction the operator already
// makes in psql.
//
// The quotes are a marker consumed here: the text inside them still has to match
// identRE, so it cannot carry a quote of its own, and the name is double-quoted
// into the SQL either way. Folding is a plain ASCII lowering because identRE
// admits nothing else.
func parseIdent(what, raw string) (string, error) {
	name, folds := raw, true
	if len(name) > 1 && strings.HasPrefix(name, `"`) && strings.HasSuffix(name, `"`) {
		name, folds = name[1:len(name)-1], false
	}
	if !identRE.MatchString(name) {
		return "", fmt.Errorf("source: %s %q is not an allowed SQL identifier", what, raw)
	}
	if folds {
		name = strings.ToLower(name)
	}
	return name, nil
}

// parseTableName splits the table key on the one dot that may separate a schema
// from a table, so an operator can reach a table their role's search_path does
// not cover. The dot is a separator this parser consumes, never a character
// inside an identifier: each side is parsed on its own and both are quoted
// separately on the way into SQL. A name with no dot is unqualified, exactly as
// before, and search_path still resolves it.
func parseTableName(raw string) (schema, table string, err error) {
	before, after, qualified := strings.Cut(raw, ".")
	if !qualified {
		table, err = parseIdent(keyTable, raw)
		return "", table, err
	}
	if schema, err = parseIdent("table schema", before); err != nil {
		return "", "", err
	}
	if table, err = parseIdent(keyTable, after); err != nil {
		return "", "", err
	}
	return schema, table, nil
}

// selectColumns is the ordered, quoted column list for a list query: the id
// column first (so scanning knows where the opaque id is), then each preview
// column that is not already the id column (deduped). Every name is already
// allowlisted and is additionally double-quoted.
func (c pgConfig) selectColumns() []string {
	cols := make([]string, 0, 1+len(c.previewColumns))
	cols = append(cols, quoteIdent(c.idColumn))
	for _, col := range c.previewColumns {
		if col != c.idColumn {
			cols = append(cols, quoteIdent(col))
		}
	}
	return cols
}

// previewSet is the set of column names an operator marked as preview columns,
// used to decide which scanned columns belong in a preview map.
func (c pgConfig) previewSet() map[string]bool {
	s := make(map[string]bool, len(c.previewColumns))
	for _, col := range c.previewColumns {
		s[col] = true
	}
	return s
}

// listSQL is the fixed, parameterized enumeration statement. Identifiers are
// allowlisted and quoted; the page size and offset are the only inputs and they
// are bound as $1/$2, never interpolated. Ordering by the primary key makes
// offset paging deterministic.
func (c pgConfig) listSQL() string {
	return fmt.Sprintf("SELECT %s FROM %s ORDER BY %s LIMIT $1 OFFSET $2",
		strings.Join(c.selectColumns(), ", "), c.qualifiedTable(), quoteIdent(c.idColumn))
}

// getSQL fetches exactly one row by its primary key. It selects only the
// operator's allowlisted columns (selectColumns: the id column plus the preview
// columns), never SELECT *, so GetSourceItem cannot return a column the operator
// kept out of the allowlist (a password hash, SSN or token that would otherwise
// persist into the run manifest). Every column name goes through the same identRE
// and pgx.Identifier.Sanitize path as the list query. The key (item_id) is bound
// as $1; the connector treats it as opaque data and never interpolates it.
func (c pgConfig) getSQL() string {
	return fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1 LIMIT 1",
		strings.Join(c.selectColumns(), ", "), c.qualifiedTable(), quoteIdent(c.idColumn))
}

// quoteIdent double-quotes an already-allowlisted identifier. Belt and braces
// behind identRE: even a name that somehow passed validation cannot break out of
// the quotes.
func quoteIdent(name string) string {
	return pgx.Identifier{name}.Sanitize()
}

// qualifiedTable renders the table as it enters SQL. A schema-qualified source
// becomes two separately quoted parts, so the dot sits between identifiers and
// never inside one; an unqualified source is the bare quoted table and the
// role's search_path resolves it as it always did.
func (c pgConfig) qualifiedTable() string {
	if c.schema == "" {
		return quoteIdent(c.table)
	}
	return pgx.Identifier{c.schema, c.table}.Sanitize()
}

// dsn assembles the Postgres connection string from the parsed config.
func (c pgConfig) dsn() string {
	u := &url.URL{
		Scheme:   sourceTypePostgres,
		Host:     c.host + ":" + c.port,
		Path:     "/" + c.database,
		User:     url.UserPassword(c.user, c.password),
		RawQuery: "sslmode=" + c.sslmode,
	}
	return u.String()
}

// openPool builds a connection pool that is read-only by default: the runtime
// parameter default_transaction_read_only=on is set on every connection, so even
// a bug that issued a write would be refused by the server. This is defense in
// depth on top of the operator's least-privilege read-only DB user and
// the read-only transaction each query runs inside.
func openPool(ctx context.Context, c pgConfig) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(c.dsn())
	if err != nil {
		return nil, fmt.Errorf("source: parse postgres dsn: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	// Bound every server-side statement so a slow or huge query cannot pin a
	// connection or exhaust the connector; mirrors the per-read
	// context deadline (readContext) as defense in depth on the server side.
	cfg.ConnConfig.RuntimeParams["statement_timeout"] = statementTimeoutMS
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("source: connect postgres: %w", err)
	}
	return pool, nil
}

// list runs one page of the enumeration inside a read-only transaction and
// returns the previews plus the cursor for the next page (empty when exhausted).
// cursor is an opaque offset; a malformed cursor is rejected, not guessed.
func (c pgConfig) list(ctx context.Context, pool *pgxpool.Pool, cursor string) ([]Item, string, error) {
	offset := 0
	if cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil || n < 0 {
			return nil, "", fmt.Errorf("source: invalid cursor %q", cursor)
		}
		offset = n
	}

	// Bound this read: a slow enumeration is cancelled and does not pin a
	// connection on the long-lived session context.
	ctx, cancel := readContext(ctx)
	defer cancel()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, "", fmt.Errorf("source: begin read-only tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, c.listSQL(), maxPageItems, offset)
	if err != nil {
		return nil, "", fmt.Errorf("source: list %s: %w", c.table, err)
	}
	defer rows.Close()

	fields := rows.FieldDescriptions()
	preview := c.previewSet()
	var items []Item
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, "", fmt.Errorf("source: scan %s: %w", c.table, err)
		}
		it := Item{Preview: make(map[string]string, len(vals))}
		for i, f := range fields {
			s := valueToString(vals[i])
			if i == 0 { // the id column, selected first in listSQL
				it.ID = s
			}
			// Only the operator's preview columns, which parsePGConfig guarantees include the id column.
			if preview[f.Name] {
				it.Preview[f.Name] = truncate(s, maxPreviewValueLen)
			}
		}
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, "", fmt.Errorf("source: list %s: %w", c.table, err)
	}

	next := ""
	if len(items) == maxPageItems {
		next = strconv.Itoa(offset + maxPageItems)
	}
	return items, next, nil
}

// get fetches one row by primary key inside a read-only transaction and returns
// its full field set as JSON, size-capped. itemID is bound as $1.
func (c pgConfig) get(ctx context.Context, pool *pgxpool.Pool, itemID string) ([]byte, error) {
	// Bound this read: a slow or huge fetch is cancelled and does not pin a
	// connection on the long-lived session context.
	ctx, cancel := readContext(ctx)
	defer cancel()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("source: begin read-only tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, c.getSQL(), itemID)
	if err != nil {
		return nil, fmt.Errorf("source: get item from %s: %w", c.table, err)
	}
	defer rows.Close()

	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("source: get item from %s: %w", c.table, err)
		}
		return nil, fmt.Errorf("source: item %q not found in %s", itemID, c.table)
	}

	// Reject an oversized row on its raw wire bytes, before decoding every column
	// into Go values (rows.Values) and marshaling to JSON, so a single huge
	// bytea/text column cannot force an unbounded allocation in the connector. The
	// exact JSON cap below still applies.
	if n := rawValuesSize(rows.RawValues()); n > maxItemJSONBytes {
		return nil, fmt.Errorf("source: item %q exceeds %d-byte size cap", itemID, maxItemJSONBytes)
	}

	vals, err := rows.Values()
	if err != nil {
		return nil, fmt.Errorf("source: scan item from %s: %w", c.table, err)
	}
	fields := rows.FieldDescriptions()
	row := make(map[string]any, len(fields))
	for i, f := range fields {
		row[f.Name] = vals[i]
	}

	itemJSON, err := json.Marshal(row)
	if err != nil {
		return nil, fmt.Errorf("source: encode item from %s: %w", c.table, err)
	}
	if len(itemJSON) > maxItemJSONBytes {
		return nil, fmt.Errorf("source: item %q exceeds %d-byte size cap", itemID, maxItemJSONBytes)
	}
	return itemJSON, nil
}

// rawValuesSize sums the on-wire byte length of a row's raw (undecoded) column
// values. It lets get() reject an oversized item before decoding the columns into
// Go values and marshaling to JSON, bounding the connector's allocation for one
// read.
func rawValuesSize(raw [][]byte) int {
	n := 0
	for _, rv := range raw {
		n += len(rv)
	}
	return n
}

// valueToString renders a scanned column value as a preview/id string. nil
// becomes empty; []byte becomes its string; everything else uses fmt.
func valueToString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case []byte:
		return string(t)
	default:
		return fmt.Sprint(t)
	}
}

// truncate caps s to at most n runes so a preview value stays thin.
func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}
