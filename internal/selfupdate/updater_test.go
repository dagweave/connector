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

package selfupdate

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// TestSwapImageTag pins the tag-swap logic: the repository (including any
// registry host:port) is always preserved and only the tag is replaced.
func TestSwapImageTag(t *testing.T) {
	cases := []struct {
		name  string
		image string
		tag   string
		want  string
	}{
		{"simple repo with tag", "ghcr.io/dagweave/connector:v1.0.0", "v1.1.0", "ghcr.io/dagweave/connector:v1.1.0"},
		{"repo without tag", "ghcr.io/dagweave/connector", "v1.1.0", "ghcr.io/dagweave/connector:v1.1.0"},
		{"registry with port and tag", "registry:5000/dagweave/connector:v1", "v2", "registry:5000/dagweave/connector:v2"},
		{"registry with port, no tag", "registry:5000/dagweave/connector", "v2", "registry:5000/dagweave/connector:v2"},
		{"bare name with tag", "connector:old", "new", "connector:new"},
		{"tag already equal", "ghcr.io/dagweave/connector:v1", "v1", "ghcr.io/dagweave/connector:v1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := swapImageTag(tc.image, tc.tag); got != tc.want {
				t.Fatalf("swapImageTag(%q, %q) = %q, want %q", tc.image, tc.tag, got, tc.want)
			}
		})
	}
}

// TestValidTag exercises the version-validation regex directly.
func TestValidTag(t *testing.T) {
	// The last three are the shapes build-image stamps into the binary and publishes as tags, so self-update has to accept them.
	valid := []string{"v1.2.3", "latest", "1.0.0-rc.1", "sha-abcdef", "a", "v0.2.0-14-g8d287a1", "8d287a1", "8d287a1-dirty"}
	for _, v := range valid {
		if !validTag.MatchString(v) {
			t.Errorf("validTag rejected valid tag %q", v)
		}
	}
	invalid := []string{"", "v1 2", "v1/../evil", "registry.io/img:tag", "tag$(rm -rf)", "a:b", string(make([]byte, 129))}
	for _, v := range invalid {
		if validTag.MatchString(v) {
			t.Errorf("validTag accepted invalid tag %q", v)
		}
	}
}

const (
	testContainer = "manager"
	testDepName   = "connector"
)

func newFakeClient(t *testing.T, dep *appsv1.Deployment) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}
	b := fake.NewClientBuilder().WithScheme(scheme)
	if dep != nil {
		b = b.WithObjects(dep)
	}
	return b.Build()
}

func managerDeployment(namespace, image string) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: testDepName},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "sidecar", Image: "busybox:1.0"},
						{Name: testContainer, Image: image},
					},
				},
			},
		},
	}
}

func currentImage(t *testing.T, c client.Client, ns, container string) string {
	t.Helper()
	var dep appsv1.Deployment
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: testDepName}, &dep); err != nil {
		t.Fatalf("get deployment: %v", err)
	}
	for _, ct := range dep.Spec.Template.Spec.Containers {
		if ct.Name == container {
			return ct.Image
		}
	}
	t.Fatalf("container %q not found", container)
	return ""
}

// TestApplyVersion_Patches proves the happy path: a different, valid version
// patches only the manager container's tag and preserves the repository.
func TestApplyVersion_Patches(t *testing.T) {
	c := newFakeClient(t, managerDeployment("connector-system", "ghcr.io/dagweave/connector:v1.0.0"))
	u := &Updater{Client: c, Reader: c, Namespace: "connector-system", Name: "connector", Container: testContainer}

	changed, err := u.ApplyVersion(context.Background(), "v1.2.0")
	if err != nil {
		t.Fatalf("ApplyVersion: %v", err)
	}
	if !changed {
		t.Fatal("ApplyVersion reported no change, want changed")
	}
	if got := currentImage(t, c, "connector-system", testContainer); got != "ghcr.io/dagweave/connector:v1.2.0" {
		t.Fatalf("manager image = %q, want ghcr.io/dagweave/connector:v1.2.0", got)
	}
	// The sidecar container must be untouched.
	if got := currentImage(t, c, "connector-system", "sidecar"); got != "busybox:1.0" {
		t.Fatalf("sidecar image = %q, want busybox:1.0 (must not be patched)", got)
	}
}

// TestApplyVersion_NoOpWhenCurrent covers the loop guard: requesting the version
// already running is a no-op.
func TestApplyVersion_NoOpWhenCurrent(t *testing.T) {
	c := newFakeClient(t, managerDeployment("ns", "ghcr.io/dagweave/connector:v1.0.0"))
	u := &Updater{Client: c, Reader: c, Namespace: "ns", Name: "connector", Container: testContainer}

	changed, err := u.ApplyVersion(context.Background(), "v1.0.0")
	if err != nil {
		t.Fatalf("ApplyVersion: %v", err)
	}
	if changed {
		t.Fatal("ApplyVersion reported a change for the already-current version")
	}
	if got := currentImage(t, c, "ns", testContainer); got != "ghcr.io/dagweave/connector:v1.0.0" {
		t.Fatalf("manager image = %q, want unchanged", got)
	}
}

// TestApplyVersion_RejectsInvalid proves a malformed version is rejected and
// nothing is patched.
func TestApplyVersion_RejectsInvalid(t *testing.T) {
	c := newFakeClient(t, managerDeployment("ns", "ghcr.io/dagweave/connector:v1.0.0"))
	u := &Updater{Client: c, Reader: c, Namespace: "ns", Name: "connector", Container: testContainer}

	for _, bad := range []string{"", "evil.io/img:tag", "v1 2", "../../escape"} {
		changed, err := u.ApplyVersion(context.Background(), bad)
		if err == nil {
			t.Fatalf("ApplyVersion(%q) = nil error, want rejection", bad)
		}
		if changed {
			t.Fatalf("ApplyVersion(%q) reported a change despite rejection", bad)
		}
	}
	if got := currentImage(t, c, "ns", testContainer); got != "ghcr.io/dagweave/connector:v1.0.0" {
		t.Fatalf("manager image = %q, want unchanged after rejected requests", got)
	}
}

// TestApplyVersion_RefusesDigestPin proves image.digest survives a directive: a tag swapped into a digest reference would leave the Deployment unpullable.
func TestApplyVersion_RefusesDigestPin(t *testing.T) {
	const pinned = "ghcr.io/dagweave/connector@sha256:3f79a2b1c4d5e6f708192a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f"
	c := newFakeClient(t, managerDeployment("ns", pinned))
	u := &Updater{Client: c, Reader: c, Namespace: "ns", Name: "connector", Container: testContainer}

	changed, err := u.ApplyVersion(context.Background(), "v1.2.0")
	if err == nil {
		t.Fatal("ApplyVersion on a digest-pinned image = nil error, want refusal")
	}
	if changed {
		t.Fatal("ApplyVersion reported a change for a digest-pinned image")
	}
	if got := currentImage(t, c, "ns", testContainer); got != pinned {
		t.Fatalf("manager image = %q, want unchanged %q", got, pinned)
	}
}

// TestApplyVersion_MissingContainer errors when the named container is absent.
func TestApplyVersion_MissingContainer(t *testing.T) {
	c := newFakeClient(t, managerDeployment("ns", "ghcr.io/dagweave/connector:v2.5.0"))
	u := &Updater{Client: c, Reader: c, Namespace: "ns", Name: "connector", Container: "does-not-exist"}

	if _, err := u.ApplyVersion(context.Background(), "v2.0.0"); err == nil {
		t.Fatal("ApplyVersion with missing container = nil error, want error")
	}
}
