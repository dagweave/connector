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

package features_test

import (
	"reflect"
	"testing"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/features"
)

func TestFromTogglesNames(t *testing.T) {
	tests := []struct {
		name    string
		toggles connectorv1alpha1.FeatureToggles
		want    []string
	}{
		{
			name:    "none enabled",
			toggles: connectorv1alpha1.FeatureToggles{},
			want:    []string{},
		},
		{
			name:    "all enabled",
			toggles: connectorv1alpha1.FeatureToggles{Submit: true, Status: true, Logs: true, Artifacts: true},
			want:    []string{"submit", "status", "logs", "artifacts"},
		},
		{
			name:    "subset stays in canonical order regardless of struct field order",
			toggles: connectorv1alpha1.FeatureToggles{Artifacts: true, Submit: true},
			want:    []string{"submit", "artifacts"},
		},
		{
			name:    "single middle feature",
			toggles: connectorv1alpha1.FeatureToggles{Status: true},
			want:    []string{"status"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := features.FromToggles(tt.toggles).Names()
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Names() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSetEnabled(t *testing.T) {
	s := features.FromToggles(connectorv1alpha1.FeatureToggles{Submit: true, Logs: true})
	for _, tc := range []struct {
		f    features.Feature
		want bool
	}{
		{features.Submit, true},
		{features.Status, false},
		{features.Logs, true},
		{features.Artifacts, false},
	} {
		if got := s.Enabled(tc.f); got != tc.want {
			t.Errorf("Enabled(%q) = %v, want %v", tc.f, got, tc.want)
		}
	}
}
