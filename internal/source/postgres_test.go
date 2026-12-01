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
	"strings"
	"testing"
	"time"
)

// validSecret is a well-formed source Secret's data: a Postgres source whose
// table + columns are all plain identifiers.
func validSecret() map[string][]byte {
	return map[string][]byte{
		"host":            []byte("db.internal"),
		"database":        []byte("shop"),
		"username":        []byte("readonly"),
		"password":        []byte("s3cret"),
		"table":           []byte("orders"),
		"id_column":       []byte("id"),
		"preview_columns": []byte("id, customer, total"),
	}
}

func TestParsePGConfigValid(t *testing.T) {
	c, err := parsePGConfig(validSecret())
	if err != nil {
		t.Fatalf("parsePGConfig: %v", err)
	}
	if c.port != "5432" {
		t.Errorf("default port = %q, want 5432", c.port)
	}
	if c.sslmode != "require" {
		t.Errorf("default sslmode = %q, want require", c.sslmode)
	}
	if c.table != "orders" || c.idColumn != "id" {
		t.Errorf("table/id = %q/%q", c.table, c.idColumn)
	}
	if got := strings.Join(c.previewColumns, ","); got != "id,customer,total" {
		t.Errorf("preview columns = %q", got)
	}
}

func TestParsePGConfigMissingRequired(t *testing.T) {
	for _, drop := range []string{"host", "database", "username", "table", "id_column", "preview_columns"} {
		data := validSecret()
		delete(data, drop)
		if _, err := parsePGConfig(data); err == nil {
			t.Errorf("parsePGConfig without %q: want error, got nil", drop)
		}
	}
}

// TestParsePGConfigRejectsNonAllowlistedIdentifiers is the key security test: any
// table or column name that is not a plain SQL identifier is refused, so an
// operator misconfiguration or a name carrying SQL metacharacters can never
// reach a query.
func TestParsePGConfigRejectsNonAllowlistedIdentifiers(t *testing.T) {
	cases := []struct {
		name  string
		key   string
		value string
	}{
		{"table with injection", "table", "orders; DROP TABLE users --"},
		{"table with quote", "table", `orders" --`},
		{"table with space", "table", "orders orders"},
		{"table with paren", "table", "orders()"},
		{"id column injection", "id_column", "id; DELETE FROM orders"},
		{"preview column injection", "preview_columns", "id, total); DROP TABLE orders --"},
		{"preview column star", "preview_columns", "id, *"},
		{"empty-ish table", "table", "   "},
		// A dot and a pair of quotes are structure, so neither widens a part.
		{"injection inside the quotes", "table", `"orders; DROP TABLE users --"`},
		{"injection in the schema half", "table", "public; DROP TABLE users --.orders"},
		{"injection in the table half", "table", "public.orders; DROP TABLE users --"},
		{"three parts", "table", "db.public.orders"},
		{"empty schema half", "table", ".orders"},
		{"empty table half", "table", "orders."},
		{"dot inside the quotes", "table", `"public.orders"`},
		{"unbalanced opening quote", "table", `"orders`},
		{"unbalanced closing quote", "table", `orders"`},
		{"quotes around nothing", "table", `""`},
		{"nested quotes", "table", `""orders""`},
		{"dotted id column", "id_column", "public.id"},
		{"dotted preview column", "preview_columns", "id, public.customer"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := validSecret()
			data[tc.key] = []byte(tc.value)
			if _, err := parsePGConfig(data); err == nil {
				t.Fatalf("parsePGConfig with %s=%q: want rejection, got nil error", tc.key, tc.value)
			}
		})
	}
}

// TestParsePGConfigResolvesNamesLikePostgres covers the whole grammar the table
// and column keys accept: one identifier, or two separated by a dot for the
// table, each optionally wrapped in quotes to keep its case. Everything the
// parser produces is what the server would have stored for the same spelling,
// which is what postgres_integration_test.go measures against a real one.
func TestParsePGConfigResolvesNamesLikePostgres(t *testing.T) {
	cases := []struct {
		name           string
		table          string
		wantSchema     string
		wantTable      string
		idColumn       string
		previewColumns string
		wantColumns    string
	}{
		{"unqualified and already folded", "orders", "", "orders", "id", "id, customer", "id,customer"},
		{"unquoted names fold", "Orders", "", "orders", "Id", "Id, Customer", "id,customer"},
		{"quoted names keep their case", `"Orders"`, "", "Orders", `"Id"`, `"Id", "Customer"`, "Id,Customer"},
		{"schema qualified", "public.orders", "public", "orders", "id", "id, customer", "id,customer"},
		{"both halves fold", "Analytics.Orders", "analytics", "orders", "id", "id", "id"},
		{"quoted schema, folded table", `"Analytics".Orders`, "Analytics", "orders", "id", "id", "id"},
		{"folded schema, quoted table", `analytics."Orders"`, "analytics", "Orders", "id", "id", "id"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := validSecret()
			data["table"] = []byte(tc.table)
			data["id_column"] = []byte(tc.idColumn)
			data["preview_columns"] = []byte(tc.previewColumns)
			c, err := parsePGConfig(data)
			if err != nil {
				t.Fatalf("parsePGConfig: %v", err)
			}
			if c.schema != tc.wantSchema || c.table != tc.wantTable {
				t.Errorf("schema/table = %q/%q, want %q/%q", c.schema, c.table, tc.wantSchema, tc.wantTable)
			}
			if got := strings.Join(c.previewColumns, ","); got != tc.wantColumns {
				t.Errorf("preview columns = %q, want %q", got, tc.wantColumns)
			}
		})
	}
}

// TestQualifiedTableQuotesEachPart is the injection half of the widened grammar:
// whatever the operator wrote, the SQL carries plain identifiers inside quotes
// with the dot between them, so no dot and no quote of the operator's own ever
// lands inside a quoted name.
func TestQualifiedTableQuotesEachPart(t *testing.T) {
	for _, tc := range []struct{ table, want string }{
		{"orders", `"orders"`},
		{"Orders", `"orders"`},
		{`"Orders"`, `"Orders"`},
		{"public.orders", `"public"."orders"`},
		{`"Analytics"."Orders"`, `"Analytics"."Orders"`},
	} {
		data := validSecret()
		data["table"] = []byte(tc.table)
		c, err := parsePGConfig(data)
		if err != nil {
			t.Fatalf("parsePGConfig(table=%q): %v", tc.table, err)
		}
		if got := c.qualifiedTable(); got != tc.want {
			t.Errorf("qualifiedTable(%q) = %s, want %s", tc.table, got, tc.want)
		}
		if sql := c.listSQL(); !strings.Contains(sql, " FROM "+tc.want+" ") {
			t.Errorf("listSQL for table %q does not select FROM %s: %q", tc.table, tc.want, sql)
		}
	}
}

func TestParsePGConfigRejectsTooManyPreviewColumns(t *testing.T) {
	data := validSecret()
	cols := make([]string, maxPreviewCols+1)
	for i := range cols {
		cols[i] = "c" + string(rune('a'+i%26)) + string(rune('a'+i/26))
	}
	data["preview_columns"] = []byte(strings.Join(cols, ","))
	if _, err := parsePGConfig(data); err == nil {
		t.Fatalf("parsePGConfig with %d preview columns: want rejection", maxPreviewCols+1)
	}
}

// TestParsePGConfigRequiresIDColumnInPreviewColumns covers the rule that keeps
// preview_columns accurate: the id column's value reaches dagweave either way, as
// the opaque item key in a list preview and again in the fetched JSON. A config
// that leaves it out is refused. See docs/security.md, "preview_columns is the
// column allowlist".
func TestParsePGConfigRequiresIDColumnInPreviewColumns(t *testing.T) {
	data := validSecret()
	data["id_column"] = []byte("email")
	data["preview_columns"] = []byte("customer, total")
	_, err := parsePGConfig(data)
	if err == nil {
		t.Fatal("parsePGConfig with an id_column outside preview_columns: want rejection, got nil error")
	}
	if !strings.Contains(err.Error(), "preview_columns") {
		t.Errorf("error does not tell the operator what to fix: %v", err)
	}

	// Naming it is all it takes; nothing else about the config has to change.
	data["preview_columns"] = []byte("email, customer, total")
	if _, err := parsePGConfig(data); err != nil {
		t.Fatalf("parsePGConfig with id_column named in preview_columns: %v", err)
	}
}

// TestSelectColumnsAreExactlyThePreviewColumns checks that the projection both
// statements share carries nothing the operator did not list. The id column
// leads so scanning knows where the opaque id is, and it is deduped and not
// selected twice.
func TestSelectColumnsAreExactlyThePreviewColumns(t *testing.T) {
	c, err := parsePGConfig(validSecret())
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(c.selectColumns(), ",")
	if want := `"id","customer","total"`; got != want {
		t.Fatalf("selectColumns = %s, want %s", got, want)
	}
	if len(c.selectColumns()) != len(c.previewColumns) {
		t.Errorf("selectColumns has %d columns, preview_columns has %d; the projection is no longer the allowlist",
			len(c.selectColumns()), len(c.previewColumns))
	}
}

// TestListSQLIsParameterizedAndQuoted proves the enumeration query is built by
// construction, not concatenation: identifiers are double-quoted and the only
// inputs (limit, offset) are $1/$2 bind placeholders, never interpolated.
func TestListSQLIsParameterizedAndQuoted(t *testing.T) {
	c, err := parsePGConfig(validSecret())
	if err != nil {
		t.Fatal(err)
	}
	sql := c.listSQL()
	want := `SELECT "id", "customer", "total" FROM "orders" ORDER BY "id" LIMIT $1 OFFSET $2`
	if sql != want {
		t.Fatalf("listSQL =\n  %q\nwant\n  %q", sql, want)
	}
	if !strings.Contains(sql, "$1") || !strings.Contains(sql, "$2") {
		t.Errorf("listSQL not parameterized: %q", sql)
	}
}

func TestGetSQLIsParameterizedAndQuoted(t *testing.T) {
	c, err := parsePGConfig(validSecret())
	if err != nil {
		t.Fatal(err)
	}
	sql := c.getSQL()
	// GetSourceItem is confined to the operator's allowlist (id column + preview
	// columns), never SELECT *.
	want := `SELECT "id", "customer", "total" FROM "orders" WHERE "id" = $1 LIMIT 1`
	if sql != want {
		t.Fatalf("getSQL =\n  %q\nwant\n  %q", sql, want)
	}
	if strings.Contains(sql, "*") {
		t.Errorf("getSQL still uses SELECT *: %q", sql)
	}
	if !strings.Contains(sql, "$1") {
		t.Errorf("getSQL not parameterized: %q", sql)
	}
}

// TestGetSQLConfinedToAllowlist is the allowlist security test:
// GetSourceItem must never select a column outside the operator's allowlist, so a
// column the operator kept out of preview_columns (a password hash, SSN or token)
// can never be returned and persisted into a run manifest.
func TestGetSQLConfinedToAllowlist(t *testing.T) {
	// An operator who exposes only id + customer must not leak a 'password_hash'
	// column that exists on the table but is not allowlisted.
	c, err := parsePGConfig(map[string][]byte{
		"host":            []byte("db.internal"),
		"database":        []byte("shop"),
		"username":        []byte("readonly"),
		"password":        []byte("s3cret"),
		"table":           []byte("users"),
		"id_column":       []byte("id"),
		"preview_columns": []byte("id, customer"),
	})
	if err != nil {
		t.Fatal(err)
	}
	sql := c.getSQL()
	if strings.Contains(sql, "*") {
		t.Fatalf("getSQL uses SELECT *, which leaks non-allowlisted columns: %q", sql)
	}
	// Only the allowlisted identifiers appear, each double-quoted.
	want := `SELECT "id", "customer" FROM "users" WHERE "id" = $1 LIMIT 1`
	if sql != want {
		t.Fatalf("getSQL =\n  %q\nwant\n  %q", sql, want)
	}
	// A non-allowlisted column name never appears in the query text.
	for _, forbidden := range []string{"password_hash", "ssn", "api_token"} {
		if strings.Contains(sql, forbidden) {
			t.Errorf("getSQL leaked non-allowlisted column %q: %q", forbidden, sql)
		}
	}
}

// TestRawValuesSizeCap covers the cap path: an oversized row is measured on its
// raw wire bytes and rejected before it is decoded into Go values and marshaled
// to JSON, so a single huge column cannot force an unbounded allocation.
func TestRawValuesSizeCap(t *testing.T) {
	// A single column just over the cap must be flagged.
	over := [][]byte{make([]byte, maxItemJSONBytes+1)}
	if n := rawValuesSize(over); n <= maxItemJSONBytes {
		t.Fatalf("rawValuesSize(oversized) = %d, want > %d", n, maxItemJSONBytes)
	}
	// A small row is under the cap.
	under := [][]byte{[]byte("a-1"), []byte("Alice")}
	if n := rawValuesSize(under); n > maxItemJSONBytes {
		t.Fatalf("rawValuesSize(small) = %d, want <= %d", n, maxItemJSONBytes)
	}
	// Bytes are summed across columns, not per-column.
	split := [][]byte{make([]byte, maxItemJSONBytes/2), make([]byte, maxItemJSONBytes/2), make([]byte, 2)}
	if n := rawValuesSize(split); n <= maxItemJSONBytes {
		t.Fatalf("rawValuesSize(split oversized) = %d, want > %d", n, maxItemJSONBytes)
	}
}

// TestReadContextHasDeadline covers the per-read deadline: every read derives a
// bounded, cancellable context from the long-lived session context, so a slow
// query is cancelled by the connector and does not run unbounded.
func TestReadContextHasDeadline(t *testing.T) {
	rctx, cancel := readContext(context.Background())
	defer cancel()
	dl, ok := rctx.Deadline()
	if !ok {
		t.Fatal("readContext returned a context with no deadline")
	}
	if d := time.Until(dl); d <= 0 || d > readTimeout+time.Second {
		t.Fatalf("readContext deadline is %v away, want (0, %v]", d, readTimeout)
	}
	// Cancelling propagates so an in-flight query is actually cancellable.
	cancel()
	if rctx.Err() == nil {
		t.Error("cancel() did not cancel the read context")
	}
}

// TestGetSQLNeverContainsTheItemID makes the injection-by-construction property
// explicit: the untrusted item_id is never part of the SQL string (it is bound
// as $1 by get()). A malicious id therefore cannot alter the query text.
func TestGetSQLNeverContainsTheItemID(t *testing.T) {
	c, err := parsePGConfig(validSecret())
	if err != nil {
		t.Fatal(err)
	}
	sql := c.getSQL()
	malicious := "1; DROP TABLE orders; --"
	if strings.Contains(sql, malicious) || strings.Contains(sql, "DROP") {
		t.Fatalf("item_id leaked into SQL text: %q", sql)
	}
}

func TestDSN(t *testing.T) {
	c, err := parsePGConfig(validSecret())
	if err != nil {
		t.Fatal(err)
	}
	dsn := c.dsn()
	// url.UserPassword escapes credentials; host/port/db/sslmode are present.
	for _, want := range []string{"postgres://", "readonly:", "@db.internal:5432", "/shop", "sslmode=require"} {
		if !strings.Contains(dsn, want) {
			t.Errorf("dsn %q missing %q", dsn, want)
		}
	}
}

func TestValueToString(t *testing.T) {
	cases := []struct {
		in   any
		want string
	}{
		{nil, ""},
		{"hello", "hello"},
		{[]byte("bytes"), "bytes"},
		{42, "42"},
		{true, "true"},
	}
	for _, tc := range cases {
		if got := valueToString(tc.in); got != tc.want {
			t.Errorf("valueToString(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestTruncate(t *testing.T) {
	if got := truncate("abc", 5); got != "abc" {
		t.Errorf("truncate short = %q", got)
	}
	if got := truncate("abcdef", 3); got != "abc" {
		t.Errorf("truncate long = %q, want abc", got)
	}
	// Rune-safe: a multi-byte rune is not split.
	if got := truncate("héllo", 2); got != "hé" {
		t.Errorf("truncate multibyte = %q, want hé", got)
	}
}
