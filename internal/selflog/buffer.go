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

// Package selflog keeps the connector's own most recent log lines in memory so
// dagweave can ask for them over the channel it already holds.
//
// The alternative was to read the pod log through the Kubernetes API, which
// needs pods/log in the connector's namespace and, done through the manager's
// cached client, would start a cluster-wide Pod informer. Teeing the logger into
// a bounded buffer needs neither, and the reply rides the outbound stream like
// every other read command, so the cluster still accepts nothing inbound.
//
// What that costs: the buffer holds only what this process has written, so lines
// from before a restart are gone, and only the replica running the channel (the
// elected leader) has anything to report.
package selflog

import (
	"bytes"
	"sync"
)

// Defaults for a buffer built with New.
const (
	// DefaultMaxLines is roughly a screen or two of scrollback per read.
	DefaultMaxLines = 500

	// DefaultMaxBytes caps the memory a chatty connector can pin here.
	DefaultMaxBytes = 256 << 10

	// maxLineBytes truncates one oversized line so it does not evict the rest.
	maxLineBytes = 8 << 10
)

// Buffer is an io.Writer that keeps the last MaxLines complete lines written to
// it, subject to MaxBytes. It is the write side of the connector's logger fan-out
// (see cmd/main.go) and is read by the channel when dagweave asks for a tail.
// Every method is safe for concurrent use; zap writes from many goroutines.
type Buffer struct {
	maxLines int
	maxBytes int

	mu        sync.Mutex
	lines     []string
	bytes     int
	partial   []byte
	truncated bool
}

// New returns a Buffer holding at most maxLines lines and maxBytes of line data.
// Non-positive values fall back to the package defaults.
func New(maxLines, maxBytes int) *Buffer {
	if maxLines <= 0 {
		maxLines = DefaultMaxLines
	}
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	return &Buffer{maxLines: maxLines, maxBytes: maxBytes}
}

// Write implements io.Writer. It splits p on newlines and appends each complete
// line, holding any trailing fragment until the write that finishes it. It never
// fails: a dropped log line must not break the logger it hangs off.
func (b *Buffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	rest := p
	for {
		i := bytes.IndexByte(rest, '\n')
		if i < 0 {
			b.partial = append(b.partial, rest...)
			// A line that never ends must not grow without bound either.
			if len(b.partial) > maxLineBytes {
				b.partial = b.partial[:maxLineBytes]
			}
			return len(p), nil
		}
		line := append(b.partial, rest[:i]...)
		b.partial = nil
		b.append(string(line))
		rest = rest[i+1:]
	}
}

// append adds one line and evicts from the front until both caps hold.
func (b *Buffer) append(line string) {
	if len(line) > maxLineBytes {
		line = line[:maxLineBytes]
	}
	b.lines = append(b.lines, line)
	b.bytes += len(line)
	for len(b.lines) > b.maxLines || (b.bytes > b.maxBytes && len(b.lines) > 1) {
		b.bytes -= len(b.lines[0])
		b.lines = b.lines[1:]
		b.truncated = true
	}
}

// Tail returns the last n buffered lines oldest-first, plus whether anything
// older was dropped, either evicted by the caps or left out by n. A non-positive
// n returns everything held.
func (b *Buffer) Tail(n int) (lines []string, truncated bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	held := b.lines
	dropped := b.truncated
	if n > 0 && n < len(held) {
		held = held[len(held)-n:]
		dropped = true
	}
	out := make([]string, len(held))
	copy(out, held)
	return out, dropped
}
