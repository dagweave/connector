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

// Package features maps the connector's CRD feature toggles onto a typed set of
// feature names. Reconcilers use it to compute the enabled features.
package features

import connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"

// Feature is the name of a toggleable connector capability.
type Feature string

const (
	// Submit lets dagweave apply Argo workflow resources.
	Submit Feature = "submit"
	// Status collects workflow status back to dagweave.
	Status Feature = "status"
	// Logs collects workflow pod logs back to dagweave.
	Logs Feature = "logs"
	// Artifacts reads workflow artifacts from the user's object store.
	Artifacts Feature = "artifacts"
	// ArtifactUploads writes an attached file INTO that store, which Artifacts does not and must not imply.
	ArtifactUploads Feature = "artifactUploads"
	// Sources reads the operator-provisioned data-source Secrets behind ListSourceItems/GetSourceItem.
	Sources Feature = "sources"
	// RunIdentity builds the ServiceAccount, Role and RoleBinding a run executes as.
	RunIdentity Feature = "runIdentity"
	// EphemeralNamespaces creates and deletes the namespaces a group's or a run's workloads live in.
	EphemeralNamespaces Feature = "ephemeralNamespaces"
)

// All is the canonical, ordered list of every feature the connector knows.
var All = []Feature{Submit, Status, Logs, Artifacts, ArtifactUploads, Sources, RunIdentity, EphemeralNamespaces}

// Set is the set of features that are enabled.
type Set map[Feature]bool

// FromToggles builds a Set from a CRD FeatureToggles struct.
func FromToggles(t connectorv1alpha1.FeatureToggles) Set {
	return Set{
		Submit:              t.Submit,
		Status:              t.Status,
		Logs:                t.Logs,
		Artifacts:           t.Artifacts,
		ArtifactUploads:     t.ArtifactUploads,
		Sources:             t.Sources,
		RunIdentity:         t.RunIdentity,
		EphemeralNamespaces: t.EphemeralNamespaces,
	}
}

// Enabled reports whether f is switched on.
func (s Set) Enabled(f Feature) bool { return s[f] }

// Names returns the enabled feature names in canonical order.
func (s Set) Names() []string {
	out := make([]string, 0, len(All))
	for _, f := range All {
		if s[f] {
			out = append(out, string(f))
		}
	}
	return out
}
