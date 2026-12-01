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

// bounded is a map with a hard entry count that evicts oldest-first once full.
// Anything that can reach the receiver can put keys in these tables, so none of
// them may grow with the traffic: a 10,000-way fan-out has to cost what a
// one-node run costs. Evictions are counted, because a run that lost its
// breakdown needs a better answer than "it just did".
type bounded[V any] struct {
	limit   int
	entries map[string]V
	// order holds keys oldest-first. An overwrite keeps the key's original
	// position, so a busy key ages out like any other instead of pinning the table.
	order   []string
	evicted uint64
}

func newBounded[V any](limit int) *bounded[V] {
	return &bounded[V]{limit: limit, entries: make(map[string]V, limit/8+1)}
}

func (b *bounded[V]) get(k string) (V, bool) {
	v, ok := b.entries[k]
	return v, ok
}

// put stores v and evicts until the table is back inside its limit. A key
// already present keeps its age.
func (b *bounded[V]) put(k string, v V) {
	if _, ok := b.entries[k]; !ok {
		b.order = append(b.order, k)
	}
	b.entries[k] = v
	for len(b.entries) > b.limit && len(b.order) > 0 {
		oldest := b.order[0]
		b.order = b.order[1:]
		if _, ok := b.entries[oldest]; ok {
			delete(b.entries, oldest)
			b.evicted++
		}
	}
}

func (b *bounded[V]) len() int { return len(b.entries) }
