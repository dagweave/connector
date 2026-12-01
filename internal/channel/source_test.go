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
	"errors"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/source"
)

// runnerWithSources builds a Runner backed by a ConnectorConfig whose sources feature is set to enabled, so the runtime gate can be exercised.
func runnerWithSources(t *testing.T, enabled bool, sr SourceReader) *Runner {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	cfg := &connectorv1alpha1.ConnectorConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: connectorv1alpha1.ConnectorConfigSpec{
			DagweaveEndpoint: "https://example.test",
			DefaultFeatures:  connectorv1alpha1.FeatureToggles{Sources: enabled},
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(cfg).Build()
	return &Runner{Client: c, Sources: sr}
}

// captureSink records every StatusUpdate the Runner sends.
type captureSink struct{ updates []*connectorv1.StatusUpdate }

func (s *captureSink) Send(su *connectorv1.StatusUpdate) { s.updates = append(s.updates, su) }

// fakeSourceReader is a canned SourceReader for the report-path tests.
type fakeSourceReader struct {
	items    []source.Item
	next     string
	itemJSON []byte
	err      error

	gotSrc    *connectorv1.SourceRef
	gotCursor string
	gotQuery  string
	gotItemID string
}

func (f *fakeSourceReader) ListSourceItems(_ context.Context, src *connectorv1.SourceRef, cursor, query string) ([]source.Item, string, error) {
	f.gotSrc, f.gotCursor, f.gotQuery = src, cursor, query
	return f.items, f.next, f.err
}

func (f *fakeSourceReader) GetSourceItem(_ context.Context, src *connectorv1.SourceRef, itemID string) ([]byte, error) {
	f.gotSrc, f.gotItemID = src, itemID
	return f.itemJSON, f.err
}

func TestReportListSourceItemsMapsResult(t *testing.T) {
	fake := &fakeSourceReader{
		items: []source.Item{
			{ID: "a-1", Preview: map[string]string{"customer": "Alice"}},
			{ID: "b-2", Preview: map[string]string{"customer": "Bob"}},
		},
		next: "2",
	}
	r := runnerWithSources(t, true, fake)
	sink := &captureSink{}
	cmd := &connectorv1.Command{
		CommandId: "cmd-1",
		Payload: &connectorv1.Command_ListSourceItems{ListSourceItems: &connectorv1.ListSourceItems{
			Source: &connectorv1.SourceRef{SourceId: "src-1"}, Cursor: "0", Query: "q",
		}},
	}

	r.reportListSourceItems(context.Background(), cmd, cmd.GetListSourceItems(), sink)

	if len(sink.updates) != 1 {
		t.Fatalf("sent %d updates, want 1", len(sink.updates))
	}
	su := sink.updates[0]
	if su.GetCommandId() != "cmd-1" {
		t.Errorf("command id = %q, want cmd-1", su.GetCommandId())
	}
	res := su.GetListSourceItemsResult()
	if res == nil {
		t.Fatal("list_source_items_result not set")
	}
	if res.GetError() != "" {
		t.Errorf("unexpected error: %q", res.GetError())
	}
	if res.GetNextCursor() != "2" {
		t.Errorf("next cursor = %q, want 2", res.GetNextCursor())
	}
	if len(res.GetItems()) != 2 {
		t.Fatalf("items = %d, want 2", len(res.GetItems()))
	}
	if res.GetItems()[0].GetId() != "a-1" || res.GetItems()[0].GetPreview()["customer"] != "Alice" {
		t.Errorf("first item mapped wrong: %+v", res.GetItems()[0])
	}
	// The SourceRef, cursor and query were passed through to the reader.
	if fake.gotSrc.GetSourceId() != "src-1" || fake.gotCursor != "0" || fake.gotQuery != "q" {
		t.Errorf("reader got src=%v cursor=%q query=%q", fake.gotSrc, fake.gotCursor, fake.gotQuery)
	}
}

func TestReportListSourceItemsReportsError(t *testing.T) {
	r := runnerWithSources(t, true, &fakeSourceReader{err: errors.New("connect refused")})
	sink := &captureSink{}
	cmd := &connectorv1.Command{CommandId: "c", Payload: &connectorv1.Command_ListSourceItems{
		ListSourceItems: &connectorv1.ListSourceItems{Source: &connectorv1.SourceRef{SourceId: "s"}},
	}}
	r.reportListSourceItems(context.Background(), cmd, cmd.GetListSourceItems(), sink)

	res := sink.updates[0].GetListSourceItemsResult()
	if res.GetError() == "" {
		t.Fatal("want error reported on result, got empty")
	}
	if len(res.GetItems()) != 0 {
		t.Errorf("items should be empty on error, got %d", len(res.GetItems()))
	}
}

// TestReportSourceReadsNilSources confirms an unconfigured Runner answers with an
// error result rather than panicking.
func TestReportSourceReadsNilSources(t *testing.T) {
	r := runnerWithSources(t, true, nil)
	sink := &captureSink{}

	lcmd := &connectorv1.Command{CommandId: "l", Payload: &connectorv1.Command_ListSourceItems{
		ListSourceItems: &connectorv1.ListSourceItems{Source: &connectorv1.SourceRef{SourceId: "s"}},
	}}
	r.reportListSourceItems(context.Background(), lcmd, lcmd.GetListSourceItems(), sink)
	if sink.updates[0].GetListSourceItemsResult().GetError() == "" {
		t.Error("nil Sources list: want error result")
	}

	gcmd := &connectorv1.Command{CommandId: "g", Payload: &connectorv1.Command_GetSourceItem{
		GetSourceItem: &connectorv1.GetSourceItem{Source: &connectorv1.SourceRef{SourceId: "s"}, ItemId: "x"},
	}}
	r.reportGetSourceItem(context.Background(), gcmd, gcmd.GetGetSourceItem(), sink)
	if sink.updates[1].GetGetSourceItemResult().GetError() == "" {
		t.Error("nil Sources get: want error result")
	}
}

// perimeterErrReader is a SourceReader that fails every read with a detailed,
// host/table-bearing error wrapped for the perimeter, exactly what the real
// drivers return via the reader boundary (source.wrapPerimeter).
type perimeterErrReader struct{ err error }

func (r perimeterErrReader) ListSourceItems(context.Context, *connectorv1.SourceRef, string, string) ([]source.Item, string, error) {
	return nil, "", r.err
}
func (r perimeterErrReader) GetSourceItem(context.Context, *connectorv1.SourceRef, string) ([]byte, error) {
	return nil, r.err
}

// TestReportSourceItemErrorIsGenericAcrossPerimeter checks that a driver error
// surfaced across the perimeter carries only the generic message (no
// host/table), while the detailed cause is logged in the connector's local
// logs. It drives both the list and get report paths.
func TestReportSourceItemErrorIsGenericAcrossPerimeter(t *testing.T) {
	// A detailed driver error naming host/user/table, the topology that must
	// never cross the perimeter. source.PublicMessage strips it to a generic
	// message; the reader's own wrapping of driver errors is covered in the source
	// package's error_test.go.
	detailed := errors.New(`source: connect postgres: host=db.internal user=readonly table "orders": connection refused`)
	reader := perimeterErrReader{err: detailed}

	// Capture everything the connector logs locally.
	var logged strings.Builder
	logger := funcr.New(func(prefix, args string) {
		logged.WriteString(prefix + " " + args + "\n")
	}, funcr.Options{})
	ctx := logf.IntoContext(context.Background(), logger)

	r := runnerWithSources(t, true, reader)

	// Get path.
	gsink := &captureSink{}
	gcmd := &connectorv1.Command{CommandId: "g", Payload: &connectorv1.Command_GetSourceItem{
		GetSourceItem: &connectorv1.GetSourceItem{Source: &connectorv1.SourceRef{SourceId: "s"}, ItemId: "x"},
	}}
	r.reportGetSourceItem(ctx, gcmd, gcmd.GetGetSourceItem(), gsink)
	gerr := gsink.updates[0].GetGetSourceItemResult().GetError()
	if gerr == "" {
		t.Fatal("get: want an error result, got empty")
	}
	for _, secret := range []string{"db.internal", "readonly", "orders", "host=", "user="} {
		if strings.Contains(gerr, secret) {
			t.Errorf("get result error leaked %q across the perimeter: %q", secret, gerr)
		}
	}

	// List path.
	lsink := &captureSink{}
	lcmd := &connectorv1.Command{CommandId: "l", Payload: &connectorv1.Command_ListSourceItems{
		ListSourceItems: &connectorv1.ListSourceItems{Source: &connectorv1.SourceRef{SourceId: "s"}},
	}}
	r.reportListSourceItems(ctx, lcmd, lcmd.GetListSourceItems(), lsink)
	lerr := lsink.updates[0].GetListSourceItemsResult().GetError()
	if strings.Contains(lerr, "db.internal") || strings.Contains(lerr, "orders") {
		t.Errorf("list result error leaked host/table across the perimeter: %q", lerr)
	}

	// The detailed cause was logged locally (host + table present in the logs).
	local := logged.String()
	if !strings.Contains(local, "db.internal") || !strings.Contains(local, "orders") {
		t.Errorf("detailed error was not logged locally; logs:\n%s", local)
	}
}

func TestReportGetSourceItemMapsResult(t *testing.T) {
	fake := &fakeSourceReader{itemJSON: []byte(`{"id":"a-1","customer":"Alice"}`)}
	r := runnerWithSources(t, true, fake)
	sink := &captureSink{}
	cmd := &connectorv1.Command{CommandId: "cmd-2", Payload: &connectorv1.Command_GetSourceItem{
		GetSourceItem: &connectorv1.GetSourceItem{Source: &connectorv1.SourceRef{SourceId: "src-1"}, ItemId: "a-1"},
	}}

	r.reportGetSourceItem(context.Background(), cmd, cmd.GetGetSourceItem(), sink)

	res := sink.updates[0].GetGetSourceItemResult()
	if res == nil {
		t.Fatal("get_source_item_result not set")
	}
	if string(res.GetItemJson()) != `{"id":"a-1","customer":"Alice"}` {
		t.Errorf("item json = %q", res.GetItemJson())
	}
	if fake.gotItemID != "a-1" {
		t.Errorf("reader got item id %q, want a-1", fake.gotItemID)
	}
}

// TestReportSourceReadsGatedByFeature pins the runtime half of the sources gate: with the feature off the reader is never touched, even though it is wired.
func TestReportSourceReadsGatedByFeature(t *testing.T) {
	fake := &fakeSourceReader{items: []source.Item{{ID: "a-1"}}}
	r := runnerWithSources(t, false, fake)
	sink := &captureSink{}

	lcmd := &connectorv1.Command{CommandId: "l", Payload: &connectorv1.Command_ListSourceItems{
		ListSourceItems: &connectorv1.ListSourceItems{Source: &connectorv1.SourceRef{SourceId: "s"}},
	}}
	r.reportListSourceItems(context.Background(), lcmd, lcmd.GetListSourceItems(), sink)
	if sink.updates[0].GetListSourceItemsResult().GetError() == "" {
		t.Error("sources disabled, list: want error result")
	}

	gcmd := &connectorv1.Command{CommandId: "g", Payload: &connectorv1.Command_GetSourceItem{
		GetSourceItem: &connectorv1.GetSourceItem{Source: &connectorv1.SourceRef{SourceId: "s"}, ItemId: "x"},
	}}
	r.reportGetSourceItem(context.Background(), gcmd, gcmd.GetGetSourceItem(), sink)
	if sink.updates[1].GetGetSourceItemResult().GetError() == "" {
		t.Error("sources disabled, get: want error result")
	}

	if fake.gotSrc != nil {
		t.Errorf("reader was called with sources disabled: %v", fake.gotSrc)
	}
}
