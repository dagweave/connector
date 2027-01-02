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
	"time"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	appsac "k8s.io/client-go/applyconfigurations/apps/v1"
	coreac "k8s.io/client-go/applyconfigurations/core/v1"
	metaac "k8s.io/client-go/applyconfigurations/meta/v1"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// racingReader runs race once, after the first read.
type racingReader struct {
	client.Client
	race func()
}

func (r *racingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := r.Client.Get(ctx, key, obj, opts...)
	if race := r.race; race != nil {
		r.race = nil
		race()
	}
	return err
}

// TestApplyVersion_HelmCanStillUpgrade runs against a real apiserver: Helm 4 upgrades
// by server-side apply without force, which fails once another manager owns the image.
func TestApplyVersion_HelmCanStillUpgrade(t *testing.T) {
	env := &envtest.Environment{}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	c, err := client.New(cfg, client.Options{Scheme: scheme.Scheme})
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	ctx := context.Background()

	helmApply := func(name, image string) error {
		labels := map[string]string{"app": name}
		return c.Apply(ctx, appsac.Deployment(name, "default").WithSpec(appsac.DeploymentSpec().
			WithReplicas(2).
			WithSelector(metaac.LabelSelector().WithMatchLabels(labels)).
			WithTemplate(coreac.PodTemplateSpec().WithLabels(labels).WithSpec(coreac.PodSpec().WithContainers(
				coreac.Container().WithName(testContainer).WithImage(image).WithArgs("--a"))))),
			client.FieldOwner("helm"))
	}
	get := func(t *testing.T, name string) appsv1.Deployment {
		t.Helper()
		var dep appsv1.Deployment
		if err := c.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, &dep); err != nil {
			t.Fatalf("get: %v", err)
		}
		return dep
	}
	update := func(t *testing.T, name, version string) {
		t.Helper()
		u := &Updater{Client: c, Reader: c, Namespace: "default", Name: name, Container: testContainer}
		if changed, err := u.ApplyVersion(ctx, version); err != nil || !changed {
			t.Fatalf("ApplyVersion(%s) = %v, %v; want changed", version, changed, err)
		}
		dep := get(t, name)
		ct := dep.Spec.Template.Spec.Containers[0]
		if ct.Image != "repo/connector:"+version || len(ct.Args) != 1 || *dep.Spec.Replicas != 2 {
			t.Fatalf("after self-update: image %q args %v replicas %d", ct.Image, ct.Args, *dep.Spec.Replicas)
		}
	}
	upgrade := func(t *testing.T, name string) {
		t.Helper()
		if err := helmApply(name, "repo/connector:v3"); err != nil {
			t.Fatalf("helm upgrade after self-update: %v", err)
		}
		if got := get(t, name).Spec.Template.Spec.Containers[0].Image; got != "repo/connector:v3" {
			t.Fatalf("image after helm upgrade = %q", got)
		}
	}

	t.Run("installed by server-side apply", func(t *testing.T) {
		if err := helmApply("fresh", "repo/connector:v1"); err != nil {
			t.Fatalf("install: %v", err)
		}
		update(t, "fresh", "v2")
		upgrade(t, "fresh")
	})

	t.Run("image already taken by an earlier self-update", func(t *testing.T) {
		if err := helmApply("taken", "repo/connector:v1"); err != nil {
			t.Fatalf("install: %v", err)
		}
		dep := get(t, "taken")
		patch := client.MergeFrom(dep.DeepCopy())
		dep.Spec.Template.Spec.Containers[0].Image = "repo/connector:v1.5"
		if err := c.Patch(ctx, &dep, patch, client.FieldOwner("manager")); err != nil {
			t.Fatalf("old self-update: %v", err)
		}
		update(t, "taken", "v2")
		upgrade(t, "taken")
	})

	t.Run("a second applier also owns part of the container", func(t *testing.T) {
		if err := helmApply("shared", "repo/connector:v1"); err != nil {
			t.Fatalf("install: %v", err)
		}
		// managedFields order by time, to the second: this entry has to sort after Helm's.
		time.Sleep(1100 * time.Millisecond)
		err := c.Apply(ctx, appsac.Deployment("shared", "default").WithSpec(appsac.DeploymentSpec().
			WithTemplate(coreac.PodTemplateSpec().WithSpec(coreac.PodSpec().WithContainers(
				coreac.Container().WithName(testContainer).WithEnv(coreac.EnvVar().WithName("A").WithValue("b")))))),
			client.FieldOwner("injector"))
		if err != nil {
			t.Fatalf("second applier: %v", err)
		}
		update(t, "shared", "v2")
		upgrade(t, "shared")
	})

	t.Run("an upgrade lands between the read and the write", func(t *testing.T) {
		if err := helmApply("raced", "repo/connector:v1"); err != nil {
			t.Fatalf("install: %v", err)
		}
		reader := &racingReader{Client: c, race: func() {
			dep := get(t, "raced")
			replicas := appsac.Deployment("raced", "default").WithSpec(appsac.DeploymentSpec().WithReplicas(5))
			if err := c.Apply(ctx, replicas, client.FieldOwner("helm-next"), client.ForceOwnership); err != nil {
				t.Fatalf("concurrent write to %s: %v", dep.Name, err)
			}
		}}
		// The first applier's read is stale once the race has run, so its replicas must not return.
		u := &Updater{Client: c, Reader: reader, Namespace: "default", Name: "raced", Container: testContainer}
		if _, err := u.ApplyVersion(ctx, "v2"); err != nil {
			t.Fatalf("ApplyVersion: %v", err)
		}
		if got := *get(t, "raced").Spec.Replicas; got != 5 {
			t.Fatalf("replicas = %d, want the concurrent 5", got)
		}
	})

	t.Run("nobody applied the image and another applier owns part of the container", func(t *testing.T) {
		inject := func(name string) {
			t.Helper()
			err := c.Apply(ctx, appsac.Deployment(name, "default").WithSpec(appsac.DeploymentSpec().
				WithTemplate(coreac.PodTemplateSpec().WithSpec(coreac.PodSpec().WithContainers(
					coreac.Container().WithName(testContainer).WithEnv(coreac.EnvVar().WithName("A").WithValue("b")))))),
				client.FieldOwner("injector"))
			if err != nil {
				t.Errorf("second applier on %s: %v", name, err)
			}
		}

		// Helm applied the Deployment, and an earlier self-update took the image.
		if err := helmApply("taken-shared", "repo/connector:v1"); err != nil {
			t.Fatalf("install: %v", err)
		}
		taken := get(t, "taken-shared")
		patch := client.MergeFrom(taken.DeepCopy())
		taken.Spec.Template.Spec.Containers[0].Image = "repo/connector:v1.5"
		if err := c.Patch(ctx, &taken, patch, client.FieldOwner("manager")); err != nil {
			t.Fatalf("old self-update: %v", err)
		}
		// This entry has to sort after Helm's, as above.
		time.Sleep(1100 * time.Millisecond)
		inject("taken-shared")
		update(t, "taken-shared", "v2")
		inject("taken-shared")
		upgrade(t, "taken-shared")

		// Nobody applied the whole Deployment.
		labels := map[string]string{"app": "plain-shared"}
		plain := managerDeployment("default", "repo/connector:v1")
		plain.Name = "plain-shared"
		plain.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
		plain.Spec.Template.Labels = labels
		if err := c.Create(ctx, plain); err != nil {
			t.Fatalf("create: %v", err)
		}
		inject("plain-shared")
		u := &Updater{Client: c, Reader: c, Namespace: "default", Name: "plain-shared", Container: testContainer}
		if changed, err := u.ApplyVersion(ctx, "v2"); err != nil || !changed {
			t.Fatalf("ApplyVersion = %v, %v; want changed", changed, err)
		}
		inject("plain-shared")
	})

	t.Run("not installed by server-side apply", func(t *testing.T) {
		labels := map[string]string{"app": "plain"}
		dep := managerDeployment("default", "repo/connector:v1")
		dep.Name = "plain"
		dep.Spec.Selector = &metav1.LabelSelector{MatchLabels: labels}
		dep.Spec.Template.Labels = labels
		if err := c.Create(ctx, dep); err != nil {
			t.Fatalf("create: %v", err)
		}
		u := &Updater{Client: c, Reader: c, Namespace: "default", Name: "plain", Container: testContainer}
		if changed, err := u.ApplyVersion(ctx, "v2"); err != nil || !changed {
			t.Fatalf("ApplyVersion = %v, %v; want changed", changed, err)
		}
		if got := get(t, "plain").Spec.Template.Spec.Containers[1].Image; got != "repo/connector:v2" {
			t.Fatalf("manager image = %q", got)
		}
	})
}
