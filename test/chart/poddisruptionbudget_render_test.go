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

// The PodDisruptionBudget writes one of two fields and they mean opposite things,
// so the interesting question is which one a given value produces. minAvailable 0
// is a real budget, blocking every voluntary eviction, and it is also falsy: a
// guard asking whether it is true drops it and writes the maxUnavailable default
// instead, which permits the eviction the operator was forbidding. Every case here
// is read off a decoded PDB and not off the text, because "0" and 0 render alike
// and only one of them is a number to the API server.
package chart

import (
	"bytes"
	"io"
	"strings"
	"testing"

	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// renderPDB is the one PodDisruptionBudget a render produces, decoded.
func renderPDB(t *testing.T, sets ...string) policyv1.PodDisruptionBudget {
	t.Helper()

	var found []policyv1.PodDisruptionBudget
	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader([]byte(renderRaw(t, sets...))))
	for {
		var doc policyv1.PodDisruptionBudget
		switch err := dec.Decode(&doc); {
		case err == io.EOF:
			if len(found) != 1 {
				t.Fatalf("the render of %s produced %d PodDisruptionBudgets, want exactly 1",
					strings.Join(sets, " "), len(found))
			}
			return found[0]
		case err != nil:
			t.Fatalf("decode the render of %s: %v", strings.Join(sets, " "), err)
		}
		if doc.Kind == "PodDisruptionBudget" {
			found = append(found, doc)
		}
	}
}

// TestPDBKeepsAMinAvailableOfZero covers that case. 0 says no replica may be
// evicted voluntarily, which an operator writes during a migration they do not
// want a node drain to interrupt. Rendered as maxUnavailable 1 it says the
// opposite, and without any error: the install succeeds and the PDB is real.
func TestPDBKeepsAMinAvailableOfZero(t *testing.T) {
	pdb := renderPDB(t, "--set", "podDisruptionBudget.minAvailable=0")

	if pdb.Spec.MinAvailable == nil {
		t.Fatalf("minAvailable=0 rendered maxUnavailable %v instead. 0 is falsy and a real budget, "+
			"so the operator asked for no voluntary eviction and got one permitted", pdb.Spec.MaxUnavailable)
	}
	if got := *pdb.Spec.MinAvailable; got != intstr.FromInt32(0) {
		t.Errorf("minAvailable rendered as %#v, want the integer 0; a quoted \"0\" is a string "+
			"the API server refuses", got)
	}
	if pdb.Spec.MaxUnavailable != nil {
		t.Errorf("the render carries both minAvailable and maxUnavailable (%v); policy/v1 allows one",
			pdb.Spec.MaxUnavailable)
	}
}

// TestPDBFieldsFollowWhichValueWasSet is the rest of the matrix, and the half that
// catches a guard fixed into always writing minAvailable. The default has to stay
// maxUnavailable, or every install that never touched either value changes shape.
func TestPDBFieldsFollowWhichValueWasSet(t *testing.T) {
	for name, tc := range map[string]struct {
		sets           []string
		wantMin        *intstr.IntOrString
		wantMaxUnavail *intstr.IntOrString
	}{
		"stock install": {
			sets:           nil,
			wantMaxUnavail: ptr(intstr.FromInt32(1)),
		},
		"minAvailable null is the same as unset": {
			sets:           []string{"--set", "podDisruptionBudget.minAvailable=null"},
			wantMaxUnavail: ptr(intstr.FromInt32(1)),
		},
		"a whole number wins over the maxUnavailable default": {
			sets:    []string{"--set", "podDisruptionBudget.minAvailable=2"},
			wantMin: ptr(intstr.FromInt32(2)),
		},
		// The shape a type in the schema could not express, and why 0 cannot be typed out.
		"a percentage stays a string": {
			sets:    []string{"--set-string", "podDisruptionBudget.minAvailable=50%"},
			wantMin: ptr(intstr.FromString("50%")),
		},
		"maxUnavailable 0 still renders": {
			sets:           []string{"--set", "podDisruptionBudget.maxUnavailable=0"},
			wantMaxUnavail: ptr(intstr.FromInt32(0)),
		},
	} {
		t.Run(name, func(t *testing.T) {
			pdb := renderPDB(t, tc.sets...)

			if !equalIntStr(pdb.Spec.MinAvailable, tc.wantMin) {
				t.Errorf("minAvailable rendered %v, want %v", show(pdb.Spec.MinAvailable), show(tc.wantMin))
			}
			if !equalIntStr(pdb.Spec.MaxUnavailable, tc.wantMaxUnavail) {
				t.Errorf("maxUnavailable rendered %v, want %v",
					show(pdb.Spec.MaxUnavailable), show(tc.wantMaxUnavail))
			}
		})
	}
}

func ptr(v intstr.IntOrString) *intstr.IntOrString { return &v }

func equalIntStr(a, b *intstr.IntOrString) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// show prints an absent field as "nothing", so a failure says which field was missing
// and does not print a nil pointer next to a value.
func show(v *intstr.IntOrString) string {
	if v == nil {
		return "nothing"
	}
	if v.Type == intstr.String {
		return "the string " + v.StrVal
	}
	return "the integer " + v.String()
}
