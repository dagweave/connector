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

// podAntiAffinity.type is an equality test against one string, so every other
// string means soft. The two words are a promise of different strength: soft is
// a hint the scheduler may ignore under pressure, hard is a rule that leaves a
// replica Pending instead of sharing a node. Nothing in the rendered Deployment
// says which one an operator asked for, so a near miss like "Hard" would install
// the weaker of the two and read like the stronger.
package chart

import (
	"bytes"
	"io"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// renderAntiAffinity is the manager Deployment's podAntiAffinity, decoded. Nil
// means the render produced a Deployment with no anti-affinity at all.
func renderAntiAffinity(t *testing.T, sets ...string) *corev1.PodAntiAffinity {
	t.Helper()

	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader([]byte(renderRaw(t, sets...))))
	for {
		var doc appsv1.Deployment
		switch err := dec.Decode(&doc); {
		case err == io.EOF:
			t.Fatalf("the render of %s produced no Deployment", strings.Join(sets, " "))
		case err != nil:
			t.Fatalf("decode the render of %s: %v", strings.Join(sets, " "), err)
		}
		if doc.Kind != "Deployment" || doc.Spec.Template.Spec.Affinity == nil {
			continue
		}
		return doc.Spec.Template.Spec.Affinity.PodAntiAffinity
	}
}

// TestAntiAffinityStrengthFollowsTheWord pins the two words to the two fields.
// They are not interchangeable: required leaves a replica Pending on a cluster
// with nowhere to put it, preferred takes the node anyway, and asking for hard
// means accepting the first of those.
func TestAntiAffinityStrengthFollowsTheWord(t *testing.T) {
	for _, tc := range []struct {
		word         string
		wantRequired bool
	}{
		{word: "soft", wantRequired: false},
		{word: "hard", wantRequired: true},
	} {
		t.Run(tc.word, func(t *testing.T) {
			anti := renderAntiAffinity(t, "--set", "podAntiAffinity.type="+tc.word)
			if anti == nil {
				t.Fatal("podAntiAffinity.enabled defaults to true, and the render carries no podAntiAffinity")
			}

			required := len(anti.RequiredDuringSchedulingIgnoredDuringExecution) > 0
			preferred := len(anti.PreferredDuringSchedulingIgnoredDuringExecution) > 0
			switch {
			case tc.wantRequired && !required:
				t.Errorf("type=hard rendered a preference, so two replicas may share a node and the "+
					"operator who asked they never do finds out when one node takes both. Got %#v", anti)
			case !tc.wantRequired && required:
				t.Errorf("type=soft rendered a requirement, which leaves a replica Pending forever on a "+
					"single-node cluster. Got %#v", anti)
			case tc.wantRequired && preferred, !tc.wantRequired && !preferred:
				t.Errorf("type=%s rendered both arms or neither: %#v", tc.word, anti)
			}
		})
	}
}

// TestAntiAffinityRefusesAnythingButTheTwoWords covers the near misses. Each of
// these would render a preference and say nothing, and the first three are what
// someone reaching for the strong one types.
func TestAntiAffinityRefusesAnythingButTheTwoWords(t *testing.T) {
	for _, word := range []string{
		"Hard",
		"HARD",
		"required",
		"requiredDuringSchedulingIgnoredDuringExecution",
		"Soft",
		"",
	} {
		t.Run("type="+word, func(t *testing.T) {
			msg := renderErr(t, "--set", "podAntiAffinity.type="+word)

			for _, want := range []string{"podAntiAffinity.type", "soft", "hard"} {
				if !strings.Contains(msg, want) {
					t.Errorf("the refusal of %q was %q; it has to name %q, because the operator cannot "+
						"guess the spelling from a message that does not offer it",
						word, strings.TrimSpace(msg), want)
				}
			}
		})
	}
}

// TestAntiAffinityTypeIsUnreadWhenTheBlockIsOff keeps the guard off the values it
// does not govern. With the block disabled nothing reads the word, and refusing an
// install over a value the render never consults is a refusal with no fix.
func TestAntiAffinityTypeIsUnreadWhenTheBlockIsOff(t *testing.T) {
	// A nodeAffinity of some kind, or the render has no affinity block to read at all.
	if anti := renderAntiAffinity(t,
		"--set", "podAntiAffinity.enabled=false",
		"--set", "podAntiAffinity.type=Hard",
		"--set", "affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution[0].weight=1",
	); anti != nil {
		t.Errorf("podAntiAffinity.enabled=false still rendered anti-affinity: %#v", anti)
	}
}
