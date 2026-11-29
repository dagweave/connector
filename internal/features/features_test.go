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
