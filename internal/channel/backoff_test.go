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
	"testing"
	"time"
)

// newTestBackoff builds a backoff with a deterministic jitter source so the
// sequence is exactly reproducible.
func newTestBackoff(jitter float64) *backoff {
	return &backoff{
		base:   1 * time.Second,
		max:    30 * time.Second,
		factor: 2.0,
		rand:   func() float64 { return jitter },
	}
}

func TestBackoffGrowsAndIsBounded(t *testing.T) {
	// With jitter fixed at 1.0, duration == the (capped) exponential value:
	// equal jitter is exp/2 + 1.0*(exp/2) == exp.
	bo := newTestBackoff(1.0)
	want := []time.Duration{
		1 * time.Second,  // 1 * 2^0
		2 * time.Second,  // 1 * 2^1
		4 * time.Second,  // 1 * 2^2
		8 * time.Second,  // 1 * 2^3
		16 * time.Second, // 1 * 2^4
		30 * time.Second, // 1 * 2^5 = 32, capped at 30
		30 * time.Second, // stays capped
		30 * time.Second,
	}
	for i, w := range want {
		if got := bo.duration(); got != w {
			t.Fatalf("attempt %d: got %v, want %v", i, got, w)
		}
	}
}

func TestBackoffJitterStaysInLowerHalfBand(t *testing.T) {
	// Equal jitter keeps every delay within [exp/2, exp]: never zero, never above
	// the (capped) exponential ceiling. Check across jitter extremes.
	for _, jitter := range []float64{0.0, 0.5, 0.999} {
		bo := newTestBackoff(jitter)
		exp := []time.Duration{1, 2, 4, 8, 16, 30, 30}
		for i, secs := range exp {
			ceil := secs * time.Second
			floor := ceil / 2
			got := bo.duration()
			if got < floor || got > ceil {
				t.Fatalf("jitter=%v attempt %d: got %v, want within [%v,%v]", jitter, i, got, floor, ceil)
			}
		}
	}
}

func TestBackoffReset(t *testing.T) {
	bo := newTestBackoff(1.0)
	bo.duration() // 1s
	bo.duration() // 2s
	bo.duration() // 4s
	bo.reset()
	if got := bo.duration(); got != 1*time.Second {
		t.Fatalf("after reset: got %v, want 1s", got)
	}
}

func TestWaitCtxCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // already cancelled

	start := time.Now()
	if err := waitCtx(ctx, time.Hour); err == nil {
		t.Fatal("expected ctx.Err() from a cancelled context, got nil")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("waitCtx did not return promptly on cancel: took %v", elapsed)
	}
}

func TestWaitCtxElapses(t *testing.T) {
	if err := waitCtx(context.Background(), 10*time.Millisecond); err != nil {
		t.Fatalf("expected nil after the delay elapsed, got %v", err)
	}
}

// After a long session the wait spreads over the whole window, not the second or so a reset backoff gives.
func TestReconnectAfterALongSessionIsSpread(t *testing.T) {
	for _, r := range []float64{0, 0.5, 0.999} {
		bo := &backoff{base: time.Second, max: 30 * time.Second, factor: 2, rand: func() float64 { return r }}
		if got, want := reconnectDelay(10*time.Minute, bo), time.Duration(r*float64(reconnectSpread)); got != want {
			t.Errorf("rand %v: delay %v, want %v", r, got, want)
		}
	}
	bo := &backoff{base: time.Second, max: 30 * time.Second, factor: 2, rand: func() float64 { return 0 }}
	if got := reconnectDelay(time.Second, bo); got != 500*time.Millisecond {
		t.Errorf("a session that failed fast waits %v, want the backoff's 500ms", got)
	}
}
