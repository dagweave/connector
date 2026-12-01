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

// Package otlp receives Argo's own OpenTelemetry trace spans in-cluster and
// reduces them to a few durations per workflow node. Spans are read and thrown
// away; nothing here stores one, and nothing here sends one to dagweave. That is
// the rule the Vector log pipeline already follows: dagweave gets the summary,
// the bulk stays in the cluster.
package otlp

import (
	"math"
	"sync"
	"time"

	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/types/known/durationpb"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// Argo's span names, verbatim from its tracer.Start calls. The generated
// docs/tracing.md spells them snake_case for its own anchors; the wire carries
// camelCase, and matching the docs would match nothing.
const (
	spanCreateWorkflowPod = "createWorkflowPod"
	spanLoadArtifacts     = "loadArtifacts"
	spanSaveArtifacts     = "saveArtifacts"
	spanSaveLogs          = "saveLogs"

	// Three of the executor's four container spans carry no node id and are here
	// only to bridge the artifact and log spans underneath them back up to the
	// createWorkflowPod span that does carry one. runMainContainer is the fourth
	// and stays out: every child it declares is a task-result span we never
	// measure, so bridging it would spend an owners slot per pod and credit nothing.
	spanRunInitContainer       = "runInitContainer"
	spanRunWaitContainer       = "runWaitContainer"
	spanRunSupervisorContainer = "runSupervisorContainer"
)

// attribNodeID is Argo's telemetry.AttribNodeID.
const attribNodeID = "node_id"

// segment indexes the durations reported per node.
type segment int

const (
	segPodCreation segment = iota
	segArtifactLoad
	segArtifactSave
	segLogSave
	segmentCount
)

// segmentForSpan maps a span name onto the segment it feeds, or false for the
// spans that only carry attribution.
func segmentForSpan(name string) (segment, bool) {
	switch name {
	case spanCreateWorkflowPod:
		return segPodCreation, true
	case spanLoadArtifacts:
		return segArtifactLoad, true
	case spanSaveArtifacts:
		return segArtifactSave, true
	case spanSaveLogs:
		return segLogSave, true
	}
	return 0, false
}

// isBridge reports whether a span exists only to connect its children to a node.
func isBridge(name string) bool {
	return name == spanRunInitContainer ||
		name == spanRunWaitContainer ||
		name == spanRunSupervisorContainer
}

// Table limits. Roughly a megabyte each at these sizes, and 10,000 is the
// fan-out width the receiver has to survive, not a target.
const (
	maxNodes  = 10000
	maxOwners = 20000
	maxParked = 10000
	// maxPerParent caps one parent's queue, so a sender repeating a single
	// parent id cannot grow one entry without bound.
	maxPerParent = 16
)

// nodeSegments is one node's running totals. A segment with no span is absent,
// not zero, so a caller can tell "took no time" from "never measured".
type nodeSegments struct {
	total [segmentCount]time.Duration
	seen  [segmentCount]bool
}

// pending is a span that arrived before whatever would say which node it belongs
// to. Argo's executor flushes as it exits, and the batcher can ship the artifact
// spans a tick ahead of their parent.
type pending struct {
	seg segment
	dur time.Duration
}

// Aggregator turns spans into per-node durations. Every table it keeps is
// capped, so a hostile or runaway sender costs a fixed amount of memory and
// loses its own oldest data and not the process.
type Aggregator struct {
	mu sync.Mutex

	// nodes holds what has been measured, keyed by Argo node id.
	nodes *bounded[*nodeSegments]
	// owners maps a span id to the node its subtree belongs to. Only the pod and
	// container spans go in here; taking their siblings too would multiply it by
	// the whole span tree for no gain.
	owners *bounded[string]
	// parked holds spans waiting on a parent, keyed by that parent's span id.
	parked *bounded[[]pending]

	received uint64
	unowned  uint64

	// onEvicted and onUnowned bump the receiver's metrics. Left nil in tests.
	onEvicted func()
	onUnowned func()
}

// NewAggregator builds an Aggregator at the default table sizes.
func NewAggregator() *Aggregator {
	return &Aggregator{
		nodes:  newBounded[*nodeSegments](maxNodes),
		owners: newBounded[string](maxOwners),
		parked: newBounded[[]pending](maxParked),
	}
}

// Consume folds one export into the per-node totals. It cannot fail: a span it
// cannot place is counted and dropped, because refusing the export would only
// make Argo resend spans that will not place next time either.
func (a *Aggregator) Consume(resourceSpans []*tracepb.ResourceSpans) {
	a.mu.Lock()
	defer a.mu.Unlock()

	before := a.evictions()
	for _, rs := range resourceSpans {
		for _, ss := range rs.GetScopeSpans() {
			for _, span := range ss.GetSpans() {
				a.received++
				a.consumeSpan(span)
			}
		}
	}
	if a.evictions() > before && a.onEvicted != nil {
		a.onEvicted()
	}
}

func (a *Aggregator) consumeSpan(span *tracepb.Span) {
	name := span.GetName()
	seg, wanted := segmentForSpan(name)
	bridge := isBridge(name)
	if !wanted && !bridge {
		return
	}

	// Only createWorkflowPod names its own node; the rest inherit from a parent.
	nodeID := nodeIDAttr(span)
	if nodeID == "" {
		nodeID, _ = a.owners.get(string(span.GetParentSpanId()))
	}
	if nodeID == "" {
		if wanted {
			a.park(string(span.GetParentSpanId()), seg, spanDuration(span))
		}
		return
	}

	if wanted {
		a.add(nodeID, seg, spanDuration(span))
	}
	if spanID := string(span.GetSpanId()); spanID != "" {
		a.owners.put(spanID, nodeID)
		a.drain(spanID, nodeID)
	}
}

// park holds a span until its parent shows up. A parent that never shows up is
// dropped when the table wraps, and the node reports one segment fewer.
func (a *Aggregator) park(parentID string, seg segment, dur time.Duration) {
	waiting, _ := a.parked.get(parentID)
	if parentID == "" || len(waiting) >= maxPerParent {
		a.unowned++
		if a.onUnowned != nil {
			a.onUnowned()
		}
		return
	}
	a.parked.put(parentID, append(waiting, pending{seg: seg, dur: dur}))
}

// drain credits everything that was waiting on spanID now that its node is known.
func (a *Aggregator) drain(spanID, nodeID string) {
	waiting, ok := a.parked.get(spanID)
	if !ok || len(waiting) == 0 {
		return
	}
	for _, p := range waiting {
		a.add(nodeID, p.seg, p.dur)
	}
	// Emptied, not deleted: a repeat export cannot double-count through the key.
	a.parked.put(spanID, nil)
}

func (a *Aggregator) add(nodeID string, seg segment, dur time.Duration) {
	if dur < 0 {
		return
	}
	ns, ok := a.nodes.get(nodeID)
	if !ok {
		ns = &nodeSegments{}
	}
	ns.total[seg] += dur
	ns.seen[seg] = true
	a.nodes.put(nodeID, ns)
}

// Segments reports what has been measured for one node, or nil when nothing has.
// nil is what a cluster that is not exporting spans gets, and the caller must not
// turn it into zeroes.
func (a *Aggregator) Segments(nodeID string) *connectorv1.NodeSegments {
	if a == nil || nodeID == "" {
		return nil
	}
	a.mu.Lock()
	defer a.mu.Unlock()

	ns, ok := a.nodes.get(nodeID)
	if !ok {
		return nil
	}
	out := &connectorv1.NodeSegments{}
	if ns.seen[segPodCreation] {
		out.PodCreation = durationpb.New(ns.total[segPodCreation])
	}
	if ns.seen[segArtifactLoad] {
		out.ArtifactLoad = durationpb.New(ns.total[segArtifactLoad])
	}
	if ns.seen[segArtifactSave] {
		out.ArtifactSave = durationpb.New(ns.total[segArtifactSave])
	}
	if ns.seen[segLogSave] {
		out.LogSave = durationpb.New(ns.total[segLogSave])
	}
	return out
}

// Stats reports the counters behind the receiver's metrics.
func (a *Aggregator) Stats() (received, evicted, unowned uint64, nodes int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.received, a.evictions(), a.unowned, a.nodes.len()
}

func (a *Aggregator) evictions() uint64 {
	return a.nodes.evicted + a.owners.evicted + a.parked.evicted
}

// nodeIDAttr reads Argo's node_id attribute, which only the controller's own
// spans carry.
func nodeIDAttr(span *tracepb.Span) string {
	for _, kv := range span.GetAttributes() {
		if kv.GetKey() == attribNodeID {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

// spanDuration is end minus start. A span still open, or one whose clock ran
// backwards, measures nothing and add drops it.
func spanDuration(span *tracepb.Span) time.Duration {
	start, end := span.GetStartTimeUnixNano(), span.GetEndTimeUnixNano()
	if start == 0 || end == 0 || end < start {
		return -1
	}
	// Wider than a signed nanosecond count is a broken clock, not a long span.
	gap := end - start
	if gap > math.MaxInt64 {
		return -1
	}
	return time.Duration(gap)
}
