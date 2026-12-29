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
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// fakeRow is a canned pgx.Row: it copies its JSON into the first Scan dest, or
// returns its error. It lets the reader be tested without a live database.
type fakeRow struct {
	nodesJSON []byte
	err       error
}

func (r fakeRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	p, ok := dest[0].(*[]byte)
	if !ok {
		return pgx.ErrNoRows
	}
	*p = r.nodesJSON
	return nil
}

// fakeQuerier records the SQL and args it was called with and returns row.
type fakeQuerier struct {
	row     pgx.Row
	gotSQL  string
	gotArgs []any
}

func (q *fakeQuerier) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	q.gotSQL = sql
	q.gotArgs = args
	return q.row
}

func TestPostgresOffloadReaderReadNodes(t *testing.T) {
	const nodesJSON = `{
		"wf-1":     {"id":"wf-1","name":"wf","displayName":"wf","phase":"Running","message":""},
		"wf-1-abc": {"id":"wf-1-abc","name":"wf.step","displayName":"step","phase":"Succeeded","message":"done"}
	}`
	q := &fakeQuerier{row: fakeRow{nodesJSON: []byte(nodesJSON)}}
	r := NewPostgresOffloadReader(q, "", "") // exercise the defaults

	nodes, err := r.ReadNodes(context.Background(), "uid-123", "v-hash")
	if err != nil {
		t.Fatalf("ReadNodes: %v", err)
	}

	// The reader binds (clustername, uid, version) as positional parameters.
	wantArgs := []any{defaultOffloadCluster, "uid-123", "v-hash"}
	if !reflect.DeepEqual(q.gotArgs, wantArgs) {
		t.Fatalf("query args = %v, want %v", q.gotArgs, wantArgs)
	}
	if q.gotSQL == "" || len(nodes) != 2 {
		t.Fatalf("got %d nodes from SQL %q, want 2", len(nodes), q.gotSQL)
	}

	// The parsed nodes merge into a StatusUpdate via the same mapping the watcher
	// uses, so assert the merged, sorted result.
	got := mapNodes(&wfv1.Workflow{ObjectMeta: metav1.ObjectMeta{Namespace: "ns"}}, nodes, nil, nil, nil)
	want := []*connectorv1.NodeStatus{
		{Id: "wf-1", Name: "wf", Phase: connectorv1.WorkflowPhase_WORKFLOW_PHASE_RUNNING},
		{Id: "wf-1-abc", Name: "step", Phase: connectorv1.WorkflowPhase_WORKFLOW_PHASE_SUCCEEDED, Message: "done"},
	}
	if len(got) != len(want) {
		t.Fatalf("mapped %d nodes, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].GetId() != want[i].GetId() || got[i].GetName() != want[i].GetName() ||
			got[i].GetPhase() != want[i].GetPhase() || got[i].GetMessage() != want[i].GetMessage() {
			t.Errorf("node[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestPostgresOffloadReaderNoRows(t *testing.T) {
	q := &fakeQuerier{row: fakeRow{err: pgx.ErrNoRows}}
	r := NewPostgresOffloadReader(q, "argo_workflows", "default")

	nodes, err := r.ReadNodes(context.Background(), "uid-123", "v-hash")
	if err != nil {
		t.Fatalf("ReadNodes on no-rows should not error, got %v", err)
	}
	if nodes != nil {
		t.Fatalf("ReadNodes on no-rows = %v, want nil", nodes)
	}
}

func TestPostgresOffloadReaderSkipsWithoutVersion(t *testing.T) {
	q := &fakeQuerier{row: fakeRow{err: pgx.ErrNoRows}}
	r := NewPostgresOffloadReader(q, "", "")

	// No offload version -> nothing to address; must not touch the database.
	nodes, err := r.ReadNodes(context.Background(), "uid-123", "")
	if err != nil || nodes != nil {
		t.Fatalf("ReadNodes without version = (%v, %v), want (nil, nil)", nodes, err)
	}
	if q.gotSQL != "" {
		t.Fatalf("queried the database %q despite empty version", q.gotSQL)
	}
}

func TestOffloadDSN(t *testing.T) {
	if got, _ := offloadDSN(map[string][]byte{"dsn": []byte("postgres://x/y")}); got != "postgres://x/y" {
		t.Fatalf("explicit dsn = %q, want passthrough", got)
	}
	got, err := offloadDSN(map[string][]byte{
		"host": []byte("db"), "username": []byte("u"), "password": []byte("p"), "database": []byte("argo"),
	})
	if err != nil {
		t.Fatalf("assemble dsn: %v", err)
	}
	const want = "postgres://u:p@db:5432/argo?sslmode=require" //nolint:gosec // G101: test fixture DSN, not a real credential
	if got != want {
		t.Fatalf("assembled dsn = %q, want %q", got, want)
	}
	if _, err := offloadDSN(map[string][]byte{}); err == nil {
		t.Fatal("expected error when neither dsn nor host is set")
	}
}

// TestOffloadSecretWithoutPasswordIsRefused is the cluster that moved Argo onto
// AWS RDS IAM or Entra ID auth: the offload Secret then has no password key at
// all. Assembling one with an empty password produces a DSN that only fails on
// the far side, leaving the node detail missing with no reason attached to the
// run.
func TestOffloadSecretWithoutPasswordIsRefused(t *testing.T) {
	data := map[string][]byte{
		"host":     []byte("argo-db.example"),
		"username": []byte("argo"),
		"database": []byte("argo"),
	}

	dsn, err := offloadDSN(data)
	if !errors.Is(err, errOffloadNoPassword) {
		t.Fatalf("offloadDSN with no password key = (%q, %v), want errOffloadNoPassword", dsn, err)
	}

	reader, err := newPostgresOffloadReaderFromSecret(context.Background(), data)
	if reader != nil || !errors.Is(err, errOffloadNoPassword) {
		t.Fatalf("reader from a passwordless secret = (%v, %v), want (nil, errOffloadNoPassword)", reader, err)
	}

	// A server that really wants no password is said out loud: key present, value empty.
	data["password"] = []byte("")
	if _, err := offloadDSN(data); err != nil {
		t.Fatalf("offloadDSN with an explicitly empty password: %v", err)
	}
}
