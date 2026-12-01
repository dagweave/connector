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

package main

import "testing"

func TestGoMemLimit(t *testing.T) {
	for _, c := range []struct {
		goMemLimit, container string
		want                  int64
	}{
		{"", "134217728", 107374176}, // the chart's 128Mi, at 80%
		{"", "", 0},
		{"", "abc", 0},
		{"", "0", 0},
		{"512MiB", "134217728", 0}, // GOMEMLIMIT set by hand wins
	} {
		if got := goMemLimit(c.goMemLimit, c.container); got != c.want {
			t.Errorf("goMemLimit(%q, %q) = %d, want %d", c.goMemLimit, c.container, got, c.want)
		}
	}
}
