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

// The two pods this chart installs should not disagree about seccomp. The
// manager has had RuntimeDefault since it shipped and Vector had nothing, which
// on a kubelet without seccompDefault means Unconfined. Only a render can be
// asked whether the pair still agrees, since neither pod's context is a value.
package chart

import (
	"bytes"
	"io"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// workloadPod is the pod template of a rendered Deployment or DaemonSet.
type workloadPod struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Spec struct {
		Template corev1.PodTemplateSpec `json:"template"`
	} `json:"spec"`
}

// pod returns the named workload's pod template, or fails. Not finding it is a
// failure, or every assertion below would pass on a render of nothing.
func pod(t *testing.T, sets []string, name string) corev1.PodSpec {
	t.Helper()
	out := renderRaw(t, sets...)

	var names []string
	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader([]byte(out)))
	for {
		var doc workloadPod
		switch err := dec.Decode(&doc); {
		case err == io.EOF:
			t.Fatalf("no workload named %q in the render; found %v", name, names)
		case err != nil:
			t.Fatalf("decode the render: %v", err)
		}
		if doc.Kind != "Deployment" && doc.Kind != "DaemonSet" {
			continue
		}
		names = append(names, doc.Metadata.Name)
		if doc.Metadata.Name == name {
			return doc.Spec.Template.Spec
		}
	}
}

// TestVectorPodCarriesTheRuntimeDefaultSeccompProfile holds the profile across
// the shapes that move the rest of Vector's pod context. runAsRoot=false is the
// one worth rendering: it rewrites the block this line sits in.
func TestVectorPodCarriesTheRuntimeDefaultSeccompProfile(t *testing.T) {
	shapes := map[string][]string{
		"default":      nil,
		"non-root":     {"--set", "logs.runAsRoot=false"},
		"s3 sink":      {"--set", "logs.sink.type=s3", "--set", "logs.sink.s3.bucket=b"},
		"no carve-out": {"--set", "logs.excludeNodeLabels=null"},
	}

	for name, sets := range shapes {
		t.Run(name, func(t *testing.T) {
			got := pod(t, sets, "connector-vector").SecurityContext
			if got == nil || got.SeccompProfile == nil {
				t.Fatal("the Vector pod has no seccompProfile, so a kubelet without seccompDefault " +
					"runs it Unconfined and the whole syscall table is reachable")
			}
			if got.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
				t.Errorf("seccompProfile.type = %q, want RuntimeDefault", got.SeccompProfile.Type)
			}
		})
	}
}

// TestBothPodsAgreeOnSeccomp guards an asymmetry: the manager had
// RuntimeDefault and the Vector pod had nothing, and nothing in the chart would
// tell anyone.
func TestBothPodsAgreeOnSeccomp(t *testing.T) {
	for _, name := range []string{"connector", "connector-vector"} {
		sc := pod(t, nil, name).SecurityContext
		if sc == nil || sc.SeccompProfile == nil ||
			sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
			t.Errorf("%s does not carry a RuntimeDefault seccompProfile", name)
		}
	}
}

// TestVectorContainerKeepsTheContextItAlreadyHad is here because seccomp is not
// a substitute for any of it. The syscall filter narrows what an uncapabilitied
// root process can ask the kernel for; it says nothing about the filesystem,
// and dropping any of these three on the strength of it would be a trade nobody
// made.
func TestVectorContainerKeepsTheContextItAlreadyHad(t *testing.T) {
	spec := pod(t, nil, "connector-vector")
	idx := slices.IndexFunc(spec.Containers, func(c corev1.Container) bool { return c.Name == "vector" })
	if idx < 0 {
		t.Fatal("no vector container in the DaemonSet")
	}
	sc := spec.Containers[idx].SecurityContext
	if sc == nil {
		t.Fatal("the vector container has no securityContext at all")
	}

	if sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem {
		t.Error("readOnlyRootFilesystem is gone; seccomp filters syscalls and does not make a filesystem read-only")
	}
	if sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation {
		t.Error("allowPrivilegeEscalation is back on; RuntimeDefault does not block a setuid binary")
	}
	if sc.Capabilities == nil || !slices.Contains(sc.Capabilities.Drop, corev1.Capability("ALL")) {
		t.Error("the container no longer drops ALL capabilities; seccomp and capabilities gate different things")
	}
}
