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

package selflog

import (
	"strings"
	"sync"
	"testing"
)

func TestWriteSplitsOnNewlines(t *testing.T) {
	b := New(10, 0)
	if _, err := b.Write([]byte("first\nsecond\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	lines, truncated := b.Tail(0)
	if len(lines) != 2 || lines[0] != "first" || lines[1] != "second" {
		t.Fatalf("lines = %q, want [first second]", lines)
	}
	if truncated {
		t.Fatal("truncated with room to spare")
	}
}

// write is Write with the error dropped; Buffer never fails one.
func write(b *Buffer, s string) {
	_, _ = b.Write([]byte(s))
}

// A zap write can end mid-line, so a fragment must wait for the write that finishes it.
func TestWriteHoldsPartialLine(t *testing.T) {
	b := New(10, 0)
	write(b, "half")
	if lines, _ := b.Tail(0); len(lines) != 0 {
		t.Fatalf("lines = %q, want none until the newline arrives", lines)
	}
	write(b, " a line\n")
	lines, _ := b.Tail(0)
	if len(lines) != 1 || lines[0] != "half a line" {
		t.Fatalf("lines = %q, want [half a line]", lines)
	}
}

func TestOldestLinesAreEvicted(t *testing.T) {
	b := New(3, 0)
	for _, s := range []string{"a", "b", "c", "d"} {
		write(b, s+"\n")
	}
	lines, truncated := b.Tail(0)
	if strings.Join(lines, ",") != "b,c,d" {
		t.Fatalf("lines = %q, want [b c d]", lines)
	}
	if !truncated {
		t.Fatal("evicting a line must report truncated")
	}
}

// The byte cap is what stops one chatty connector pinning memory.
func TestByteCapEvicts(t *testing.T) {
	b := New(1000, 20)
	for range 10 {
		write(b, "0123456789\n")
	}
	lines, truncated := b.Tail(0)
	if len(lines) > 2 {
		t.Fatalf("held %d lines, want the byte cap to keep at most 2", len(lines))
	}
	if !truncated {
		t.Fatal("byte-cap eviction must report truncated")
	}
}

func TestTailLimitsAndReportsTruncation(t *testing.T) {
	b := New(100, 0)
	for _, s := range []string{"a", "b", "c"} {
		write(b, s+"\n")
	}
	lines, truncated := b.Tail(2)
	if strings.Join(lines, ",") != "b,c" {
		t.Fatalf("lines = %q, want the last two", lines)
	}
	if !truncated {
		t.Fatal("asking for fewer lines than are held must report truncated")
	}
}

// A single absurd line must not evict everything else or grow without bound.
func TestOverlongLineIsClipped(t *testing.T) {
	b := New(10, 1<<20)
	write(b, strings.Repeat("x", maxLineBytes*2)+"\n")
	lines, _ := b.Tail(0)
	if len(lines) != 1 || len(lines[0]) != maxLineBytes {
		t.Fatalf("line length = %d, want %d", len(lines[0]), maxLineBytes)
	}
}

// zap writes from many goroutines, so the race detector has to stay quiet here.
func TestConcurrentWrites(t *testing.T) {
	b := New(50, 0)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 50 {
				write(b, "line\n")
				b.Tail(5)
			}
		})
	}
	wg.Wait()
	if lines, _ := b.Tail(0); len(lines) != 50 {
		t.Fatalf("held %d lines, want the cap of 50", len(lines))
	}
}

// Tail must hand back a copy; a caller mutating it must not corrupt the buffer.
func TestTailReturnsACopy(t *testing.T) {
	b := New(10, 0)
	write(b, "keep\n")
	lines, _ := b.Tail(0)
	lines[0] = "clobbered"
	again, _ := b.Tail(0)
	if again[0] != "keep" {
		t.Fatalf("buffer line = %q, want keep", again[0])
	}
}
