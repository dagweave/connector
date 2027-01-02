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

// Package selfupdate lets the connector patch its own Deployment's manager
// container image tag to a version dagweave requests over the heartbeat channel,
// and Kubernetes rolls the new image. This is a privileged, self-modifying
// capability, so the guards are conservative: it swaps only the image tag (never
// the repository), only the named container, and only when the requested tag is a
// well-formed value that differs from what is already running.
//
// The enabled/leader gates live at the call site (the channel Runner, which runs
// only on the elected leader and reads ConnectorConfig.spec.selfUpdate.enabled);
// this package owns the mechanical guards on the patch itself.
package selfupdate

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	appsac "k8s.io/client-go/applyconfigurations/apps/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// validTag bounds a requested version to a conservative image-tag shape. A
// Docker tag is at most 128 chars of [A-Za-z0-9._-]; anything outside that
// (paths, spaces, shell metacharacters, a registry override) is rejected so a
// hostile or malformed directive can never rewrite the image into something
// unexpected.
var validTag = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// Updater patches a single Deployment's container image tag. It is constructed
// from the connector's own Deployment identity (namespace + name) and the
// manager container name, and reused for the life of the process.
type Updater struct {
	// Client is the manager client used to patch the Deployment.
	Client client.Client
	// Reader must be uncached; a cached read would list and watch every Deployment.
	Reader client.Reader
	// Namespace and Name locate the connector's own Deployment.
	Namespace string
	Name      string
	// Container is the name of the manager container whose image tag is patched.
	Container string
}

// ApplyVersion patches the Updater's Deployment so the manager container runs
// requestedVersion, preserving the image repository. It reports whether it
// changed anything. All guards are enforced here:
//
//   - the requested version must match validTag, or it is rejected with an error
//     and nothing is patched;
//   - the manager container must exist, or it is an error;
//   - if the container's image tag already equals requestedVersion the call is a
//     no-op (changed=false), which prevents an update loop;
//   - an image pinned by digest is rejected with an error and nothing is
//     patched; a tag cannot be swapped into a digest reference;
//   - only the manager container's image changes: a server-side apply repeats
//     what that manager already applied, and otherwise a merge patch is computed
//     from a deep copy.
//
// Conflicts from a concurrent write are retried against a fresh read.
func (u *Updater) ApplyVersion(ctx context.Context, requestedVersion string) (bool, error) {
	if !validTag.MatchString(requestedVersion) {
		return false, fmt.Errorf("refusing self-update: requested version %q is not a valid image tag", requestedVersion)
	}

	var changed bool
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var dep appsv1.Deployment
		key := types.NamespacedName{Namespace: u.Namespace, Name: u.Name}
		if err := u.Reader.Get(ctx, key, &dep); err != nil {
			return fmt.Errorf("get own Deployment %s: %w", key, err)
		}

		idx := -1
		for i := range dep.Spec.Template.Spec.Containers {
			if dep.Spec.Template.Spec.Containers[i].Name == u.Container {
				idx = i
				break
			}
		}
		if idx < 0 {
			return fmt.Errorf("container %q not found in Deployment %s", u.Container, key)
		}

		current := dep.Spec.Template.Spec.Containers[idx].Image
		// A digest pin is the operator's deliberate version choice, and a tag cannot be swapped into a digest reference without corrupting it.
		if strings.Contains(current, "@") {
			return fmt.Errorf("refusing self-update: image %q is pinned by digest", current)
		}

		desired := swapImageTag(current, requestedVersion)
		if desired == current {
			changed = false
			return nil
		}

		if err := u.writeImage(ctx, &dep, idx, desired); err != nil {
			return fmt.Errorf("patch own Deployment %s: %w", key, err)
		}
		changed = true
		return nil
	})
	return changed, err
}

// writeImage sets the image under the field manager that server-side applied it or
// the whole Deployment, if any. Helm 4 upgrades by server-side apply, and fails with a field
// conflict once any other manager owns the image.
func (u *Updater) writeImage(ctx context.Context, dep *appsv1.Deployment, idx int, image string) error {
	applied, manager, err := u.applied(dep)
	if err != nil {
		return err
	}
	if applied == nil {
		patch := client.MergeFrom(dep.DeepCopy())
		dep.Spec.Template.Spec.Containers[idx].Image = image
		return u.Client.Patch(ctx, dep, patch)
	}
	for i := range applied.Spec.Template.Spec.Containers {
		if c := &applied.Spec.Template.Spec.Containers[i]; *c.Name == u.Container {
			c.WithImage(image)
		}
	}
	// The resourceVersion stops a configuration read before a concurrent upgrade from reverting it.
	applied.WithResourceVersion(dep.ResourceVersion)
	return u.Client.Apply(ctx, applied, client.FieldOwner(manager), client.ForceOwnership)
}

// applied returns what one manager last server-side applied for the Deployment, and
// that manager's name, preferring the one that still owns the image. An earlier
// self-update may have taken the image from it, so the manager that applied the
// container and the selector, which every whole Deployment has, will do. One that
// applied only part of the container will not: its next apply would drop the image.
// It returns nil when there is neither.
func (u *Updater) applied(dep *appsv1.Deployment) (found *appsac.DeploymentApplyConfiguration, manager string, err error) {
	for _, entry := range dep.ManagedFields {
		if entry.Operation != metav1.ManagedFieldsOperationApply || entry.Subresource != "" {
			continue
		}
		ac, err := appsac.ExtractDeployment(dep, entry.Manager)
		if err != nil {
			return nil, "", fmt.Errorf("read what %q applied: %w", entry.Manager, err)
		}
		if ac.Spec == nil || ac.Spec.Template == nil || ac.Spec.Template.Spec == nil {
			continue
		}
		for _, c := range ac.Spec.Template.Spec.Containers {
			if c.Name == nil || *c.Name != u.Container {
				continue
			}
			if c.Image != nil {
				return ac, entry.Manager, nil
			}
			if ac.Spec.Selector != nil {
				found, manager = ac, entry.Manager
			}
		}
	}
	return found, manager, nil
}

// swapImageTag returns image with its tag replaced by newTag, preserving the
// repository (including any registry host:port). The tag separator is the last
// colon that appears after the last slash; a colon inside a registry host:port
// (which precedes the final slash) is left alone, and an image with no tag gains
// one.
func swapImageTag(image, newTag string) string {
	lastSlash := strings.LastIndex(image, "/")
	lastColon := strings.LastIndex(image, ":")
	if lastColon > lastSlash {
		image = image[:lastColon]
	}
	return image + ":" + newTag
}
