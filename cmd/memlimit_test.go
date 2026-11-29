/*
Copyright 2026 dagweave.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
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
