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

package otlp

import (
	"fmt"
	"testing"
	"time"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// base is an arbitrary wall clock the fixtures count nanoseconds from.
const base uint64 = 1_800_000_000_000_000_000

// span builds one OTLP span. nodeID empty means the span carries no node_id,
// which is true of every span the executor emits.
func span(name, spanID, parentID, nodeID string, dur time.Duration) *tracepb.Span {
	s := &tracepb.Span{
		Name:               name,
		SpanId:             []byte(spanID),
		ParentSpanId:       []byte(parentID),
		StartTimeUnixNano:  base,
		EndTimeUnixNano:    endsAfter(dur),
		TraceId:            []byte("trace-1"),
		DroppedLinksCount:  0,
		DroppedEventsCount: 0,
	}
	if nodeID != "" {
		s.Attributes = []*commonpb.KeyValue{{
			Key:   attribNodeID,
			Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: nodeID}},
		}}
	}
	return s
}

// endsAfter is the fixture end time, with the sign check gosec wants to see.
func endsAfter(d time.Duration) uint64 {
	if d < 0 {
		return base
	}
	return base + uint64(d)
}

// export wraps spans the way a real OTLP request nests them.
func export(spans ...*tracepb.Span) []*tracepb.ResourceSpans {
	return []*tracepb.ResourceSpans{{
		ScopeSpans: []*tracepb.ScopeSpans{{Spans: spans}},
	}}
}

// TestPodCreationComesFromTheControllerAlone proves the segment a user gets
// for one env var on the workflow controller. createWorkflowPod is the only span
// in that set that names its own node, so this is the whole level-1 floor.
func TestPodCreationComesFromTheControllerAlone(t *testing.T) {
	a := NewAggregator()
	a.Consume(export(span(spanCreateWorkflowPod, "s1", "node-span", "wf-123", 250*time.Millisecond)))

	got := a.Segments("wf-123")
	if got == nil {
		t.Fatal("no segments for a node whose pod creation was traced")
	}
	if d := got.GetPodCreation().AsDuration(); d != 250*time.Millisecond {
		t.Errorf("pod creation = %v, want 250ms", d)
	}
	// Nothing else was measured, so nothing else may be reported.
	if got.GetArtifactSave() != nil || got.GetArtifactLoad() != nil || got.GetLogSave() != nil {
		t.Errorf("invented a segment nobody measured: %+v", got)
	}
}

// TestExecutorSpansReachTheirNodeThroughTheContainerSpan covers the two-hop
// attribution. Argo's executor spans carry no node id at all; they hang under a
// container span, which hangs under the createWorkflowPod span that does.
func TestExecutorSpansReachTheirNodeThroughTheContainerSpan(t *testing.T) {
	a := NewAggregator()
	a.Consume(export(span(spanCreateWorkflowPod, "pod1", "node-span", "wf-123", time.Second)))
	a.Consume(export(
		span(spanRunWaitContainer, "wait1", "pod1", "", 90*time.Second),
		span(spanSaveArtifacts, "sa1", "wait1", "", 45*time.Second),
		span(spanSaveLogs, "sl1", "wait1", "", 3*time.Second),
	))

	got := a.Segments("wf-123")
	if d := got.GetArtifactSave().AsDuration(); d != 45*time.Second {
		t.Errorf("artifact save = %v, want 45s", d)
	}
	if d := got.GetLogSave().AsDuration(); d != 3*time.Second {
		t.Errorf("log save = %v, want 3s", d)
	}
}

// TestChildArrivingBeforeItsParentIsStillCredited is the ordering case that
// decides whether artifact timings ever appear. A span is exported when it ends,
// and saveArtifacts ends before the wait container that owns it, so the child
// routinely reaches the receiver first.
func TestChildArrivingBeforeItsParentIsStillCredited(t *testing.T) {
	a := NewAggregator()
	a.Consume(export(span(spanCreateWorkflowPod, "pod1", "node-span", "wf-123", time.Second)))
	a.Consume(export(span(spanSaveArtifacts, "sa1", "wait1", "", 45*time.Second)))

	if s := a.Segments("wf-123"); s.GetArtifactSave() != nil {
		t.Fatalf("credited a span before its parent placed it: %v", s.GetArtifactSave())
	}
	a.Consume(export(span(spanRunWaitContainer, "wait1", "pod1", "", 90*time.Second)))

	if d := a.Segments("wf-123").GetArtifactSave().AsDuration(); d != 45*time.Second {
		t.Errorf("artifact save = %v, want 45s once the parent arrived", d)
	}
}

// TestRepeatedSpansSumRatherThanReplace covers a retried node and a node that
// saves several times: each span is another slice of the same total.
func TestRepeatedSpansSumRatherThanReplace(t *testing.T) {
	a := NewAggregator()
	a.Consume(export(
		span(spanCreateWorkflowPod, "pod1", "n", "wf-123", 200*time.Millisecond),
		span(spanCreateWorkflowPod, "pod2", "n", "wf-123", 300*time.Millisecond),
	))
	if d := a.Segments("wf-123").GetPodCreation().AsDuration(); d != 500*time.Millisecond {
		t.Errorf("pod creation = %v, want the two attempts summed to 500ms", d)
	}
}

// TestNoSpansMeansNoBreakdown is the degrade. Almost every cluster runs with the
// receiver off, and a node nobody measured must come back nil so the run view
// draws wall clock instead of a timeline of zeroes.
func TestNoSpansMeansNoBreakdown(t *testing.T) {
	a := NewAggregator()
	if got := a.Segments("wf-123"); got != nil {
		t.Errorf("unmeasured node = %+v, want nil", got)
	}
	// A span the receiver does not care about must not conjure an empty record.
	a.Consume(export(span("reconcileWorkflow", "r1", "", "", time.Second)))
	if got := a.Segments("wf-123"); got != nil {
		t.Errorf("uninteresting span produced %+v, want nil", got)
	}
	if got := a.Segments(""); got != nil {
		t.Errorf("empty node id = %+v, want nil", got)
	}
}

// TestOpenAndBackwardsSpansMeasureNothing guards against inventing durations.
// A span with no end time is still running, and one whose clock went backwards is
// junk; neither may become a zero-length segment a caller would draw.
func TestOpenAndBackwardsSpansMeasureNothing(t *testing.T) {
	open := span(spanCreateWorkflowPod, "s1", "", "wf-123", 0)
	open.EndTimeUnixNano = 0
	backwards := span(spanCreateWorkflowPod, "s2", "", "wf-456", 0)
	backwards.EndTimeUnixNano = backwards.StartTimeUnixNano - 1

	a := NewAggregator()
	a.Consume(export(open, backwards))
	if got := a.Segments("wf-123"); got.GetPodCreation() != nil {
		t.Errorf("open span reported %v, want nothing", got.GetPodCreation())
	}
	if got := a.Segments("wf-456"); got.GetPodCreation() != nil {
		t.Errorf("backwards span reported %v, want nothing", got.GetPodCreation())
	}
}

// TestFanOutStaysInsideTheCap is the memory bound. A workflow far wider than the
// node table must cost the table and no more, dropping its oldest nodes and
// counting the loss instead of growing until the pod is killed.
func TestFanOutStaysInsideTheCap(t *testing.T) {
	a := NewAggregator()
	const fanOut = maxNodes + 5000
	spans := make([]*tracepb.Span, 0, fanOut)
	for i := range fanOut {
		id := fmt.Sprintf("wf-%d", i)
		spans = append(spans, span(spanCreateWorkflowPod, "s"+id, "n", id, time.Second))
	}
	a.Consume(export(spans...))

	_, evicted, _, tracked := a.Stats()
	if tracked > maxNodes {
		t.Errorf("tracking %d nodes, cap is %d", tracked, maxNodes)
	}
	if evicted == 0 {
		t.Error("evicted nothing while overflowing the table, so the loss would be silent")
	}
	// The newest nodes survive; the oldest are the ones given up.
	if a.Segments(fmt.Sprintf("wf-%d", fanOut-1)) == nil {
		t.Error("newest node was dropped, so eviction is not oldest-first")
	}
	if a.Segments("wf-0") != nil {
		t.Error("oldest node survived a full table, so the cap is not doing anything")
	}
}

// TestOneParentCannotGrowWithoutBound closes the obvious flood: a sender that
// parks span after span under a parent id that will never arrive.
func TestOneParentCannotGrowWithoutBound(t *testing.T) {
	a := NewAggregator()
	spans := make([]*tracepb.Span, 0, 100)
	for i := range 100 {
		spans = append(spans, span(spanSaveArtifacts, fmt.Sprintf("s%d", i), "ghost", "", time.Second))
	}
	a.Consume(export(spans...))

	a.mu.Lock()
	waiting, _ := a.parked.get("ghost")
	a.mu.Unlock()
	if len(waiting) > maxPerParent {
		t.Errorf("queued %d under one parent, cap is %d", len(waiting), maxPerParent)
	}
	if _, _, unowned, _ := a.Stats(); unowned == 0 {
		t.Error("dropped spans without counting them")
	}
}

// TestOrphanSpansAreCountedNotAbsorbed proves a span with no parent at all is
// dropped loudly. Anything in the cluster can post to this endpoint, and junk has
// to show up in the metric and not accumulate silently.
func TestOrphanSpansAreCountedNotAbsorbed(t *testing.T) {
	a := NewAggregator()
	a.Consume(export(span(spanSaveArtifacts, "s1", "", "", time.Second)))

	received, _, unowned, tracked := a.Stats()
	if received != 1 {
		t.Errorf("received = %d, want 1", received)
	}
	if unowned != 1 {
		t.Errorf("unowned = %d, want 1", unowned)
	}
	if tracked != 0 {
		t.Errorf("tracking %d nodes off a parentless span, want 0", tracked)
	}
}
