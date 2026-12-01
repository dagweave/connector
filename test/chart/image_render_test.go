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

// Renders the chart and asserts which image it installs. The pin a published
// chart has is stamped by the release (helm package --app-version) and exists
// nowhere in this tree, so the only thing that can check what a checkout does is
// a render of the checkout.
package chart

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// chartGuards is requiredValues without the image tag: the two values the chart
// has always demanded, so a render can be asked what it does about the third.
var chartGuards = []string{
	"--set", "connectorConfig.dagweaveEndpoint=https://api.dagweave.example",
	"--set-string", "enrollment.token=example-token",
	// Named, because helm run inside a pod takes the pod's namespace instead of this one.
	"--namespace", releaseNamespace,
}

// floatingTags are the tags that name whatever moved last and not a build.
var floatingTags = []string{"latest", "main", "master", "edge", "stable", "dev", "nightly"}

// workload is the part of a rendered Deployment or DaemonSet these tests read.
type workload struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
	Spec struct {
		Template struct {
			Spec struct {
				Containers []struct {
					Name  string `json:"name"`
					Image string `json:"image"`
				} `json:"containers"`
			} `json:"spec"`
		} `json:"template"`
	} `json:"spec"`
}

// helmTemplate runs helm template and hands back stdout, or stderr and the error
// when helm refused. Refusing is a result here and not a failure, which is why
// this does not use render's fatal path.
//
// A missing helm is still a failure and not a skip: a skip would report a pass
// for an image nothing looked at.
func helmTemplate(t *testing.T, sets ...string) (string, error) {
	t.Helper()

	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	if _, err := exec.LookPath(helm); err != nil {
		t.Fatalf("helm is not on PATH (%v); the nix devshell provides it, or set HELM", err)
	}

	args := append([]string{"template", "connector", chartDir}, chartGuards...)
	args = append(args, sets...)
	cmd := exec.Command(helm, args...) //nolint:gosec // G204: args are this file's own literals
	cmd.Env = helmEnv()
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return string(exitErr.Stderr), err
		}
		return "", err
	}
	return string(out), nil
}

// containerImages returns every container image in a render, keyed by workload
// name and container name.
func containerImages(t *testing.T, out string) map[string]string {
	t.Helper()
	images := map[string]string{}
	dec := k8syaml.NewYAMLToJSONDecoder(bytes.NewReader([]byte(out)))
	for {
		var doc workload
		switch err := dec.Decode(&doc); {
		case err == io.EOF:
			return images
		case err != nil:
			t.Fatalf("decode the render: %v", err)
		}
		for _, c := range doc.Spec.Template.Spec.Containers {
			if c.Image != "" {
				images[doc.Metadata.Name+"/"+c.Name] = c.Image
			}
		}
	}
}

// TestCheckoutRenderNamesNoImage is the guard. A Chart.yaml appVersion of latest
// together with an empty image.tag in values.yaml resolves a working-tree render
// to ghcr.io/dagweave/oss/connector:latest without saying so, and a stale image can
// sit in a cluster for weeks.
//
// Put a resolvable appVersion back and this render succeeds, so this fails. It is
// not a check for the string latest: a checkout cannot name any build, floating
// or not, because no build was made from it.
func TestCheckoutRenderNamesNoImage(t *testing.T) {
	out, err := helmTemplate(t)
	if err == nil {
		t.Fatalf("a render with no image.tag succeeded, so the chart named a build a checkout has no way to know:\n%s",
			containerImages(t, out)["connector/manager"])
	}
	if !strings.Contains(out, "image.tag") {
		t.Errorf("the refusal does not name image.tag, so it does not say how to fix it:\n%s", out)
	}
}

// TestNamedBuildRendersThatBuild is the other half, and it is what stops the test
// above passing on a chart that cannot render at all. Both routes to a pinned
// image still work, and the digest one has to keep working without a tag, since
// it skips the branch the refusal lives in.
func TestNamedBuildRendersThatBuild(t *testing.T) {
	const digest = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
	for _, tc := range []struct {
		name string
		sets []string
		want string
	}{
		{"tag", []string{"--set", "image.tag=v0.6.0"}, "ghcr.io/dagweave/oss/connector:v0.6.0"},
		{"digest", []string{"--set", "image.digest=" + digest}, "ghcr.io/dagweave/oss/connector@" + digest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := helmTemplate(t, tc.sets...)
			if err != nil {
				t.Fatalf("helm template %s: %v\n%s", strings.Join(tc.sets, " "), err, out)
			}
			images := containerImages(t, out)
			if got := images["connector/manager"]; got != tc.want {
				t.Errorf("manager image = %q, want %q", got, tc.want)
			}
			if len(images) < 2 {
				t.Fatalf("the render carries %d container images, so the sweep below reads almost nothing", len(images))
			}
			for where, image := range images {
				_, tag, ok := strings.Cut(image, ":")
				if !ok {
					continue
				}
				for _, floating := range floatingTags {
					if tag == floating {
						t.Errorf("%s installs %q, a tag that names whatever moved last", where, image)
					}
				}
			}
		})
	}
}
