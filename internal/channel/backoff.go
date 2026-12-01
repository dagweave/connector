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
	"math"
	"time"
)

// backoff produces exponentially increasing, jittered reconnect delays capped
// at a maximum. It is kept tiny: the connector reconnects on every
// stream drop, and hammering dagweave on a persistent outage helps no one.
//
// Each call to duration returns base*factor^attempt (capped at max) after
// applying equal jitter (half fixed, half random), then advances the attempt
// counter. reset returns to the first, shortest delay once a session is healthy
// again so a later, unrelated drop does not inherit a maxed-out delay.
type backoff struct {
	base    time.Duration
	max     time.Duration
	factor  float64
	rand    func() float64 // returns a value in [0,1); injectable for tests.
	attempt int
}

// duration returns the delay to wait before the next reconnect attempt and
// advances the internal attempt counter.
func (b *backoff) duration() time.Duration {
	exp := float64(b.base) * math.Pow(b.factor, float64(b.attempt))
	if exp > float64(b.max) {
		exp = float64(b.max)
	}
	b.attempt++
	// Equal jitter: keep half the delay fixed (so it still grows and never
	// collapses to ~0) and randomise the other half to de-synchronise replicas.
	jittered := exp/2 + b.rand()*(exp/2)
	return time.Duration(jittered)
}

// reset returns the sequence to its shortest delay.
func (b *backoff) reset() { b.attempt = 0 }

// A session that stayed up this long most likely ended in an API deploy, which
// drops every connector's stream at once. The reconnect after it is spread over
// reconnectSpread so the fleet does not come back together, each re-reporting
// its workflows.
const (
	stableSession   = 30 * time.Second
	reconnectSpread = 15 * time.Second
)

// reconnectDelay is the wait before reconnecting after a session that was up for up.
func reconnectDelay(up time.Duration, bo *backoff) time.Duration {
	if up >= stableSession {
		return time.Duration(bo.rand() * float64(reconnectSpread))
	}
	return bo.duration()
}

// waitCtx sleeps for d or until ctx is cancelled, whichever comes first. It
// returns ctx.Err() if the context was cancelled and nil if the full delay
// elapsed. This is the only place the reconnect loop blocks, keeping the whole
// Runner promptly cancellable.
func waitCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
