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

// Two values decide whether one manager runs or several do, and neither one
// reads as dangerous on its own. controller-runtime treats leader election
// being off as every replica having won it, so the pair is only visible at
// render time, which is where this is caught.
package chart

import (
	"strings"
	"testing"
)

// TestTwoReplicasWithoutLeaderElectionIsRefused covers a pair of values that
// would otherwise install. Nothing in the running cluster reports it: both pods
// are Ready, both hold a session, and the damage shows up as duplicate work.
func TestTwoReplicasWithoutLeaderElectionIsRefused(t *testing.T) {
	for _, replicas := range []string{"2", "3"} {
		t.Run("replicaCount="+replicas, func(t *testing.T) {
			msg := renderErr(t, "--set", "leaderElection.enabled=false", "--set", "replicaCount="+replicas)

			for _, want := range []string{"leaderElection.enabled", "replicaCount"} {
				if !strings.Contains(msg, want) {
					t.Errorf("refusal was %q; it has to name %s, since either value alone is fine and "+
						"only the pair is wrong", strings.TrimSpace(msg), want)
				}
			}
		})
	}
}

// The guard is on the pair, so each half on its own still installs. A guard
// that forced one of the two values would take away a single-replica install,
// which is a legitimate way to run this on a cluster that does not want the
// Lease or the second pod.
func TestEachHalfAloneStillRenders(t *testing.T) {
	shapes := map[string][]string{
		"one replica, no leader election": {"--set", "leaderElection.enabled=false", "--set", "replicaCount=1"},
		"two replicas, leader election":   {"--set", "leaderElection.enabled=true", "--set", "replicaCount=2"},
		"defaults":                        nil,
	}

	for name, sets := range shapes {
		t.Run(name, func(t *testing.T) { renderRaw(t, sets...) })
	}
}

// The flag and the value have to agree, or the guard is checking one thing and
// the manager is doing another.
func TestLeaderElectFlagFollowsTheValue(t *testing.T) {
	if out := renderRaw(t); !strings.Contains(out, "- --leader-elect") {
		t.Error("the default render does not pass --leader-elect, so the HA default runs two active managers")
	}
	off := renderRaw(t, "--set", "leaderElection.enabled=false", "--set", "replicaCount=1")
	if strings.Contains(off, "- --leader-elect") {
		t.Error("leaderElection.enabled=false still passes --leader-elect, so the value does not mean what it says")
	}
}
