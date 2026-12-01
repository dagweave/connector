//go:build pg_integration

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

// These tests exercise the driver against a real Postgres, which is where SQL
// injection and read-only guarantees can be proven end-to-end. Each caller gets a
// database nobody else has touched, on the server CONNECTOR_TEST_POSTGRES names or
// on a throwaway container:
//
//	go test -tags pg_integration ./internal/source/ -run Integration -v
//
// `make test` runs it.
package source

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// pgImage is the Postgres these tests read, matching the version the dagweave
// repo's own integration suite pins.
const pgImage = "postgres:18"

// envPostgres holds a DSN for a Postgres this suite may create databases on.
// Given one, nothing here looks for a daemon, so the suites can run in a pod
// beside an Argo sidecar. Unset, every caller starts a container of its own.
const envPostgres = "CONNECTOR_TEST_POSTGRES"

// nameSeq separates two databases, and two roles, made by one process. The pid
// separates the package binaries go test runs at once against one server.
var nameSeq atomic.Uint64

// startPostgres hands back the connection half of a pgConfig pointing at a
// database no other caller has touched: a fresh one on the server envPostgres
// names, or a throwaway container's own.
func startPostgres(t *testing.T) pgConfig {
	t.Helper()
	if dsn := os.Getenv(envPostgres); dsn != "" {
		return freshDatabase(t, dsn)
	}
	addr := runContainer(t, pgImage, "5432", []string{
		"POSTGRES_USER=dagweave",
		"POSTGRES_PASSWORD=dagweave",
		"POSTGRES_DB=dagweave",
		// Durability on a server we throw away costs 14s of the 18s startup.
		"POSTGRES_INITDB_ARGS=--no-sync",
	}, "-c", "fsync=off")
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("published address %q is not host:port: %v", addr, err)
	}

	cfg := pgConfig{
		host:     host,
		port:     port,
		database: "dagweave",
		user:     "dagweave",
		password: "dagweave",
		// The container serves plain TCP, so the config default of "require" cannot connect.
		sslmode: "disable",
	}
	waitReady(t, pgImage, func() error { return pingDSN(cfg.dsn()) })
	return cfg
}

// freshDatabase creates an empty database on the server dsn names and returns a
// config pointing at it. Handing every caller one server and one database would
// be a different suite: these tests create schemas, tables and roles of their
// own and half of them assert on a catalogue nobody else has written to.
func freshDatabase(t *testing.T, dsn string) pgConfig {
	t.Helper()
	admin := parsePostgresEnv(t, dsn)
	// A sidecar starts beside the step rather than before it, so a first no is not an answer.
	waitReady(t, envPostgres+" at "+admin.host+":"+admin.port, func() error { return pingDSN(admin.dsn()) })

	name := fmt.Sprintf("connector_%d_%d", os.Getpid(), nameSeq.Add(1))
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, admin.dsn())
	if err != nil {
		t.Fatalf("connect to %s:%s to create a database: %v", admin.host, admin.port, err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `CREATE DATABASE `+name); err != nil {
		t.Fatalf("create database %s on %s:%s: %v", name, admin.host, admin.port, err)
	}
	t.Cleanup(func() { dropDatabase(t, admin, name) })

	fresh := admin
	fresh.database = name
	return fresh
}

// parsePostgresEnv reads the connection half of a pgConfig out of the DSN. The
// table and the column allowlist are the caller's, not the server's.
func parsePostgresEnv(t *testing.T, dsn string) pgConfig {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("%s is not a URL: %v", envPostgres, err)
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("%s names %q, which is not host:port: %v", envPostgres, u.Host, err)
	}
	password, _ := u.User.Password()
	// pgConfig renders this back into a DSN, so an empty one would ask for sslmode=.
	sslmode := u.Query().Get("sslmode")
	if sslmode == "" {
		sslmode = "prefer"
	}
	return pgConfig{
		host:     host,
		port:     port,
		database: strings.TrimPrefix(u.Path, "/"),
		user:     u.User.Username(),
		password: password,
		sslmode:  sslmode,
	}
}

// dropDatabase is best effort: a database left behind is a leak on somebody's
// long-lived server, not a reason to redden a test that passed.
func dropDatabase(t *testing.T, admin pgConfig, name string) {
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, admin.dsn())
	if err != nil {
		return
	}
	defer pool.Close()
	// FORCE, because a pool the test forgot to close would otherwise hold it open.
	if _, err := pool.Exec(ctx, `DROP DATABASE IF EXISTS `+name+` WITH (FORCE)`); err != nil {
		t.Logf("%s was left behind on %s:%s: %v", name, admin.host, admin.port, err)
	}
}

// pingDSN is the readiness probe both paths share.
func pingDSN(dsn string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return err
	}
	defer pool.Close()
	return pool.Ping(ctx)
}

// integrationPool seeds the fixture table on a fresh server and returns the
// driver's own read-only pool (openPool, the code under test, not a copy of it)
// plus the source config that describes the table.
// Renders a pgConfig's connection fields plus the shape a test wants back into the Secret an operator would write, so a test can narrow the allowlist through the parser instead of around it.
func secretFor(c pgConfig, table, idColumn string, previewColumns ...string) map[string][]byte {
	return map[string][]byte{
		keyHost:           []byte(c.host),
		keyPort:           []byte(c.port),
		keyDatabase:       []byte(c.database),
		keyUsername:       []byte(c.user),
		keyPassword:       []byte(c.password),
		keySSLMode:        []byte(c.sslmode),
		keyTable:          []byte(table),
		keyIDColumn:       []byte(idColumn),
		keyPreviewColumns: []byte(strings.Join(previewColumns, ",")),
	}
}

func integrationPool(t *testing.T) (*pgxpool.Pool, pgConfig) {
	t.Helper()
	cfg := startPostgres(t)
	ctx := context.Background()

	// An admin pool to set up the fixture (not read-only).
	admin, err := pgxpool.New(ctx, cfg.dsn())
	if err != nil {
		t.Fatalf("connect admin pool: %v", err)
	}
	t.Cleanup(admin.Close)

	// A dedicated table with a row whose id and a text column both carry SQL
	// metacharacters: the adversarial payloads the driver must not interpolate.
	stmts := []string{
		`CREATE TABLE dw_source_it (id text PRIMARY KEY, customer text, note text)`,
		`INSERT INTO dw_source_it (id, customer, note) VALUES
			('a-1', 'Alice', 'ok'),
			('b-2', 'Bob', 'ok'),
			('c-3', 'Carol', 'ok'),
			('1; DROP TABLE dw_source_it; --', 'Mallory', $$ '); DROP TABLE dw_source_it; -- $$)`,
	}
	for _, s := range stmts {
		if _, err := admin.Exec(ctx, s); err != nil {
			t.Fatalf("fixture stmt %q: %v", s, err)
		}
	}

	cfg.table = "dw_source_it"
	cfg.idColumn = "id"
	cfg.previewColumns = []string{"id", "customer", "note"}

	pool, err := openPool(ctx, cfg)
	if err != nil {
		t.Fatalf("open the driver's read-only pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool, cfg
}

func TestIntegrationListPagination(t *testing.T) {
	pool, cfg := integrationPool(t)
	ctx := context.Background()

	// 4 rows total; force paging with a tiny page by using the real cap indirectly
	// (maxPageItems is 50, so all 4 come back on page one and next_cursor empty).
	items, next, err := cfg.list(ctx, pool, "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(items) != 4 {
		t.Fatalf("list returned %d items, want 4", len(items))
	}
	if next != "" {
		t.Errorf("next cursor = %q, want empty (page not full)", next)
	}
	// Previews are the display columns, keyed by column name; id is the opaque key.
	for _, it := range items {
		if it.ID == "" {
			t.Errorf("item has empty id: %+v", it)
		}
		if _, ok := it.Preview["customer"]; !ok {
			t.Errorf("item %q preview missing 'customer': %+v", it.ID, it.Preview)
		}
	}
}

// TestIntegrationListCursorPaging drives an explicit offset cursor to confirm
// pagination is deterministic and bounded.
func TestIntegrationListCursorPaging(t *testing.T) {
	pool, cfg := integrationPool(t)
	ctx := context.Background()

	// Page from offset 2: rows are ordered by primary key, so this skips the first
	// two and returns the rest.
	items, _, err := cfg.list(ctx, pool, "2")
	if err != nil {
		t.Fatalf("list at cursor 2: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("list at offset 2 returned %d items, want 2", len(items))
	}

	// A malformed cursor is rejected, never guessed.
	if _, _, err := cfg.list(ctx, pool, "not-a-number"); err == nil {
		t.Error("list with malformed cursor: want error, got nil")
	}
}

// TestIntegrationGetByParameterizedKey proves the adversarial item_id is bound
// and not interpolated: fetching the row whose primary key is a SQL-injection
// string returns exactly that row, and the table is still intact afterwards.
func TestIntegrationGetByParameterizedKey(t *testing.T) {
	pool, cfg := integrationPool(t)
	ctx := context.Background()

	malicious := "1; DROP TABLE dw_source_it; --"
	itemJSON, err := cfg.get(ctx, pool, malicious)
	if err != nil {
		t.Fatalf("get malicious key: %v", err)
	}
	var row map[string]any
	if err := json.Unmarshal(itemJSON, &row); err != nil {
		t.Fatalf("decode item json: %v", err)
	}
	if row["id"] != malicious {
		t.Fatalf("get returned id %v, want %q", row["id"], malicious)
	}
	if row["customer"] != "Mallory" {
		t.Errorf("get returned customer %v, want Mallory", row["customer"])
	}

	// The injection did not execute: the table still has all 4 rows.
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM dw_source_it`).Scan(&count); err != nil {
		t.Fatalf("count after get: %v", err)
	}
	if count != 4 {
		t.Fatalf("table row count = %d after adversarial get; injection may have executed", count)
	}
}

func TestIntegrationGetNotFound(t *testing.T) {
	pool, cfg := integrationPool(t)
	if _, err := cfg.get(context.Background(), pool, "does-not-exist"); err == nil {
		t.Error("get missing key: want error, got nil")
	}
}

// TestIntegrationReadOnly confirms the driver's pool refuses writes: a write
// issued on the same read-only connection the driver uses is rejected by the
// server, so even a driver bug could not mutate the source data.
func TestIntegrationReadOnly(t *testing.T) {
	pool, _ := integrationPool(t)
	ctx := context.Background()
	_, err := pool.Exec(ctx, `INSERT INTO dw_source_it (id, customer, note) VALUES ('x','x','x')`)
	if err == nil {
		t.Fatal("write on read-only pool succeeded; read-only guarantee broken")
	}
}

// TestIntegrationGetConfinedToAllowlist is the end-to-end allowlist proof:
// GetSourceItem returns only the operator's allowlisted
// columns. A 'note' column that is not in preview_columns (imagine a password
// hash) is never returned, even though it exists on the row.
func TestIntegrationGetConfinedToAllowlist(t *testing.T) {
	pool, cfg := integrationPool(t)
	// Operator exposes only id + customer; 'note' is withheld.
	cfg.previewColumns = []string{"id", "customer"}

	itemJSON, err := cfg.get(context.Background(), pool, "a-1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	var row map[string]any
	if err := json.Unmarshal(itemJSON, &row); err != nil {
		t.Fatalf("decode item json: %v", err)
	}
	if _, leaked := row["note"]; leaked {
		t.Errorf("get leaked non-allowlisted column 'note': %+v", row)
	}
	if row["id"] != "a-1" || row["customer"] != "Alice" {
		t.Errorf("get returned wrong allowlisted columns: %+v", row)
	}
	if len(row) != 2 {
		t.Errorf("get returned %d columns, want 2 (id, customer): %+v", len(row), row)
	}
}

// TestIntegrationGetRejectsOversizedItem is the M1 cap-path proof:
// a row whose column bytes exceed the size cap is rejected
// (on its raw wire bytes, before decode+marshal), so a single huge item cannot
// exhaust the connector.
func TestIntegrationGetRejectsOversizedItem(t *testing.T) {
	pool, cfg := integrationPool(t)
	ctx := context.Background()

	// Insert a row with a note column well over the 256KB cap via the admin pool.
	admin, err := pgxpool.New(ctx, cfg.dsn())
	if err != nil {
		t.Fatalf("admin pool: %v", err)
	}
	t.Cleanup(admin.Close)
	big := strings.Repeat("x", maxItemJSONBytes+1024)
	if _, err := admin.Exec(ctx,
		`INSERT INTO dw_source_it (id, customer, note) VALUES ('huge', 'Big', $1)`, big); err != nil {
		t.Fatalf("insert oversized row: %v", err)
	}

	cfg.previewColumns = []string{"id", "customer", "note"}
	if _, err := cfg.get(ctx, pool, "huge"); err == nil {
		t.Fatal("get on an oversized item: want size-cap rejection, got nil")
	}
}

// TestIntegrationStatementTimeoutCancelsSlowQuery checks the read deadline: the
// read pool's statement_timeout cancels a query that runs longer than the bound,
// so a slow query cannot pin a connection. It checks the bound openPool sets,
// then that the server honours such a bound, on a short one so the test does not
// have to sit out the real 15 seconds.
func TestIntegrationStatementTimeoutCancelsSlowQuery(t *testing.T) {
	driverPool, cfg := integrationPool(t)
	ctx := context.Background()

	var bound string
	if err := driverPool.QueryRow(ctx, `SHOW statement_timeout`).Scan(&bound); err != nil {
		t.Fatalf("read statement_timeout from the driver's pool: %v", err)
	}
	if bound != "15s" {
		t.Errorf("driver pool statement_timeout = %q, want 15s", bound)
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.dsn())
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	poolCfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	poolCfg.ConnConfig.RuntimeParams["statement_timeout"] = "200"
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		t.Fatalf("connect pool: %v", err)
	}
	t.Cleanup(pool.Close)

	start := time.Now()
	_, err = pool.Exec(ctx, `SELECT pg_sleep(5)`)
	if err == nil {
		t.Fatal("slow query was not cancelled by statement_timeout")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Errorf("slow query ran %v before cancel; statement_timeout not enforced", elapsed)
	}
}

// TestIntegrationListSelectsOnlyAllowlistedColumns confirms a preview never
// carries a column outside the configured allowlist.
func TestIntegrationListSelectsOnlyAllowlistedColumns(t *testing.T) {
	pool, cfg := integrationPool(t)
	// Narrowed through the parser rather than around it, so id stays: parsePGConfig refuses an allowlist that omits the id column.
	narrowed, err := parsePGConfig(secretFor(cfg, cfg.table, cfg.idColumn, "id", "customer"))
	if err != nil {
		t.Fatalf("parse the narrowed config: %v", err)
	}
	items, _, err := narrowed.list(context.Background(), pool, "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	for _, it := range items {
		if _, leaked := it.Preview["note"]; leaked {
			t.Errorf("preview leaked non-allowlisted column 'note': %+v", it.Preview)
		}
		if len(it.Preview) != 2 {
			t.Errorf("preview has %d columns, want 2 (id, customer): %+v", len(it.Preview), it.Preview)
		}
	}
}

// seededServer starts a throwaway Postgres, runs stmts on it as the superuser and
// hands back the connection half of a config plus the admin pool, so a test can
// both build its fixture and ask the catalogue what the server actually stored.
func seededServer(t *testing.T, stmts ...string) (pgConfig, *pgxpool.Pool) {
	t.Helper()
	cfg := startPostgres(t)
	ctx := context.Background()

	admin, err := pgxpool.New(ctx, cfg.dsn())
	if err != nil {
		t.Fatalf("connect admin pool: %v", err)
	}
	t.Cleanup(admin.Close)
	for _, s := range stmts {
		if _, err := admin.Exec(ctx, s); err != nil {
			t.Fatalf("fixture stmt %q: %v", s, err)
		}
	}
	return cfg, admin
}

// TestIntegrationSchemaQualifiedTableReachesOutsideSearchPath measures what an
// unqualified name cannot do. The fixture sits in a schema the role's
// search_path does not cover, so the bare spelling has to fail and the qualified
// one has to work. Asserting both measures search_path and not the string the
// driver built.
func TestIntegrationSchemaQualifiedTableReachesOutsideSearchPath(t *testing.T) {
	cfg, admin := seededServer(t,
		`CREATE SCHEMA analytics`,
		`CREATE TABLE analytics.orders (id text PRIMARY KEY, customer text)`,
		`INSERT INTO analytics.orders VALUES ('o-1', 'Alice')`,
	)
	ctx := context.Background()

	var searchPath string
	if err := admin.QueryRow(ctx, `SHOW search_path`).Scan(&searchPath); err != nil {
		t.Fatalf("read search_path: %v", err)
	}
	if strings.Contains(searchPath, "analytics") {
		t.Fatalf("search_path is %q, so the fixture is not outside it and this test proves nothing", searchPath)
	}

	pool, err := openPool(ctx, cfg)
	if err != nil {
		t.Fatalf("open the driver's read-only pool: %v", err)
	}
	t.Cleanup(pool.Close)

	unqualified, err := parsePGConfig(secretFor(cfg, "orders", "id", "id", "customer"))
	if err != nil {
		t.Fatalf("parse the unqualified config: %v", err)
	}
	if _, _, err := unqualified.list(ctx, pool, ""); err == nil {
		t.Fatal("the unqualified name reached a table outside search_path; the workaround this replaces was never needed")
	}

	qualified, err := parsePGConfig(secretFor(cfg, "analytics.orders", "id", "id", "customer"))
	if err != nil {
		t.Fatalf("parse the schema-qualified config: %v", err)
	}
	items, _, err := qualified.list(ctx, pool, "")
	if err != nil {
		t.Fatalf("list analytics.orders: %v", err)
	}
	if len(items) != 1 || items[0].ID != "o-1" {
		t.Fatalf("list returned %+v, want the single order o-1", items)
	}
	if items[0].Preview["customer"] != "Alice" {
		t.Errorf("preview = %+v, want customer Alice", items[0].Preview)
	}
}

// TestIntegrationIdentifierFoldingMatchesPostgres pins the driver's spelling rule
// to the server's own and not to what this package believes it to be. The
// fixture creates one table unquoted and one quoted, asks pg_class what each
// CREATE stored, and only then reads both through the parser.
func TestIntegrationIdentifierFoldingMatchesPostgres(t *testing.T) {
	cfg, admin := seededServer(t,
		`CREATE TABLE Folded (Id text PRIMARY KEY, Customer text)`,
		`INSERT INTO Folded VALUES ('f-1', 'Alice')`,
		`CREATE TABLE "Preserved" ("Id" text PRIMARY KEY, "Customer" text)`,
		`INSERT INTO "Preserved" VALUES ('p-1', 'Bob')`,
	)
	ctx := context.Background()

	for _, tc := range []struct{ written, stored string }{
		{"Folded", "folded"},
		{`"Preserved"`, "Preserved"},
	} {
		var n int
		if err := admin.QueryRow(ctx,
			`SELECT count(*) FROM pg_class WHERE relname = $1 AND relkind = 'r'`, tc.stored).Scan(&n); err != nil {
			t.Fatalf("read pg_class: %v", err)
		}
		if n != 1 {
			t.Fatalf("CREATE TABLE %s did not store the relation as %q; this server folds unlike the rule the driver follows",
				tc.written, tc.stored)
		}
	}

	pool, err := openPool(ctx, cfg)
	if err != nil {
		t.Fatalf("open the driver's read-only pool: %v", err)
	}
	t.Cleanup(pool.Close)

	// The operator types the name they wrote, and it finds the folded relation.
	folded, err := parsePGConfig(secretFor(cfg, "Folded", "Id", "Id", "Customer"))
	if err != nil {
		t.Fatalf("parse the unquoted config: %v", err)
	}
	items, _, err := folded.list(ctx, pool, "")
	if err != nil {
		t.Fatalf("list the folded table: %v", err)
	}
	if len(items) != 1 || items[0].ID != "f-1" {
		t.Fatalf("list returned %+v, want the single row f-1", items)
	}
	if items[0].Preview["customer"] != "Alice" {
		t.Errorf("preview = %+v, want the folded column name carrying Alice", items[0].Preview)
	}

	// Quotes in the Secret ask for the case-sensitive one, as they would in psql.
	preserved, err := parsePGConfig(secretFor(cfg, `"Preserved"`, `"Id"`, `"Id"`, `"Customer"`))
	if err != nil {
		t.Fatalf("parse the quoted config: %v", err)
	}
	items, _, err = preserved.list(ctx, pool, "")
	if err != nil {
		t.Fatalf("list the case-sensitive table: %v", err)
	}
	if len(items) != 1 || items[0].ID != "p-1" {
		t.Fatalf("list returned %+v, want the single row p-1", items)
	}
	if items[0].Preview["Customer"] != "Bob" {
		t.Errorf("preview = %+v, want the preserved column name carrying Bob", items[0].Preview)
	}

	// Written unquoted it folds and finds nothing, exactly as it would in psql.
	unquoted, err := parsePGConfig(secretFor(cfg, "Preserved", "Id", "Id", "Customer"))
	if err != nil {
		t.Fatalf("parse the unquoted spelling of the case-sensitive table: %v", err)
	}
	if _, _, err := unquoted.list(ctx, pool, ""); err == nil {
		t.Fatal("an unquoted name reached a table created with quotes; the fold is not being applied")
	}
}

// docsGrantedPool builds the least-privilege setup docs/security.md tells an
// operator to create, by running that document's own SQL, and returns the
// driver's pool connected AS that role. Two tables and an ungranted column give
// the following tests something the grant is supposed to refuse.
func docsGrantedPool(t *testing.T) (*pgxpool.Pool, pgConfig) {
	t.Helper()
	admin := startPostgres(t)
	ctx := context.Background()

	adminPool, err := pgxpool.New(ctx, admin.dsn())
	if err != nil {
		t.Fatalf("connect admin pool: %v", err)
	}
	t.Cleanup(adminPool.Close)

	// orders is the source; ssn is a column the operator withheld, and salaries is
	// a table they never meant to expose at all.
	fixture := []string{
		`CREATE TABLE orders (id text PRIMARY KEY, customer text, total integer, ssn text)`,
		`INSERT INTO orders VALUES ('o-1', 'Alice', 100, '123-45-6789')`,
		`CREATE TABLE salaries (id text PRIMARY KEY, amount integer)`,
		`INSERT INTO salaries VALUES ('s-1', 90000)`,
	}
	// A role is cluster-wide where a database is not, so a shared server needs a spare name.
	role := fmt.Sprintf("dagweave_source_%d_%d", os.Getpid(), nameSeq.Add(1))
	// Otherwise verbatim from docs/security.md, with the database this test was given.
	grant := []string{
		`CREATE ROLE ` + role + ` LOGIN PASSWORD 'docs-example'`,
		`GRANT CONNECT ON DATABASE ` + admin.database + ` TO ` + role,
		`GRANT USAGE ON SCHEMA public TO ` + role,
		`GRANT SELECT (id, customer, total) ON public.orders TO ` + role,
	}
	for _, s := range append(fixture, grant...) {
		if _, err := adminPool.Exec(ctx, s); err != nil {
			t.Fatalf("setup stmt %q: %v", s, err)
		}
	}
	// A role outlives the database it was granted in, so this one goes back first.
	t.Cleanup(func() {
		for _, s := range []string{`DROP OWNED BY ` + role, `DROP ROLE IF EXISTS ` + role} {
			if _, err := adminPool.Exec(context.Background(), s); err != nil {
				t.Logf("%s was left behind on %s:%s: %v", role, admin.host, admin.port, err)
				return
			}
		}
	})

	cfg := admin
	cfg.user = role
	cfg.password = "docs-example"
	cfg.table = "orders"
	cfg.idColumn = "id"
	cfg.previewColumns = []string{"id", "customer", "total"}

	pool, err := openPool(ctx, cfg)
	if err != nil {
		t.Fatalf("open the driver's pool as the documented role: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool, cfg
}

// TestIntegrationDocumentedGrantIsEnough runs the driver's real read paths under
// exactly the grant docs/security.md prints. An operator who pastes it and finds
// the source dead gets a generic error and nothing to go on, so nobody publishes
// that grant without having run it.
func TestIntegrationDocumentedGrantIsEnough(t *testing.T) {
	pool, cfg := docsGrantedPool(t)
	ctx := context.Background()

	items, _, err := cfg.list(ctx, pool, "")
	if err != nil {
		t.Fatalf("list under the documented grant: %v", err)
	}
	if len(items) != 1 || items[0].ID != "o-1" {
		t.Fatalf("list returned %+v, want the single order o-1", items)
	}
	if items[0].Preview["customer"] != "Alice" {
		t.Errorf("preview = %+v, want customer Alice", items[0].Preview)
	}

	itemJSON, err := cfg.get(ctx, pool, "o-1")
	if err != nil {
		t.Fatalf("get under the documented grant: %v", err)
	}
	var row map[string]any
	if err := json.Unmarshal(itemJSON, &row); err != nil {
		t.Fatalf("decode item json: %v", err)
	}
	if _, leaked := row["ssn"]; leaked {
		t.Errorf("get returned the withheld column: %+v", row)
	}
}

// TestIntegrationDocumentedGrantBoundsTheTable shows why the grant is worth
// writing: the connector's read-only belts do not bound which table is read, so
// a Secret edited to name another table is stopped by Postgres or by nothing.
func TestIntegrationDocumentedGrantBoundsTheTable(t *testing.T) {
	pool, cfg := docsGrantedPool(t)
	cfg.table = "salaries"
	cfg.previewColumns = []string{"id", "amount"}

	if _, _, err := cfg.list(context.Background(), pool, ""); err == nil {
		t.Fatal("read of an untouched table succeeded; the documented grant does not bound the table")
	}
}

// TestIntegrationDocumentedGrantBoundsTheColumns is the same argument one level
// down: per-column grants mean an edited preview_columns cannot widen what the
// source returns, which is why the document recommends them over table-level.
func TestIntegrationDocumentedGrantBoundsTheColumns(t *testing.T) {
	pool, cfg := docsGrantedPool(t)
	cfg.previewColumns = []string{"id", "customer", "ssn"}

	if _, _, err := cfg.list(context.Background(), pool, ""); err == nil {
		t.Fatal("read of the withheld column succeeded; per-column grants are not bounding it")
	}
}
