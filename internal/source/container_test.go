//go:build pg_integration || s3_integration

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

// container_test.go provisions the throwaway Docker services the source
// integration suites read from when nobody has handed them a service already:
// run the image detached, wait for it to serve, remove it in t.Cleanup. Given
// CONNECTOR_TEST_POSTGRES or CONNECTOR_TEST_S3 the suites take the address
// instead and none of this runs, so they can run in a pod with no daemon in it.
// Nothing here skips: both suites sit behind a build tag, so asking for one is
// asking for the service, and a run that never reached the service must not
// report ok.
package source

import (
	"bytes"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// containerReadyTimeout bounds how long a started container gets to serve. The images are
// small and local after the first pull, so more than this is a broken service.
const containerReadyTimeout = 60 * time.Second

// dockerOutput runs docker and returns its stdout alone. Stdout is kept apart from
// stderr because the caller reads a container id off it, and a docker warning
// folded in would corrupt the id.
func dockerOutput(args ...string) (string, error) {
	cmd := exec.Command("docker", args...) //nolint:gosec // arguments are this package's own constants
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, stderr.String())
	}
	return strings.TrimSpace(string(out)), nil
}

// runContainer starts image detached with containerPort published on a free
// loopback port and returns the host address that reaches it. Each env entry
// becomes a -e flag and cmd is the container's command. The container is removed
// in t.Cleanup, so a suite leaves nothing behind on the machine.
func runContainer(t *testing.T, image, containerPort string, env []string, cmd ...string) string {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Fatalf("docker is not on PATH, so there is no %s for this suite to read: %v", image, err)
	}

	// An ephemeral host port, so a port already held on the machine cannot fail the suite.
	args := make([]string, 0, 6+2*len(env)+len(cmd))
	args = append(args, "run", "-d", "--rm", "-p", "127.0.0.1::"+containerPort)
	for _, e := range env {
		args = append(args, "-e", e)
	}
	args = append(args, image)
	args = append(args, cmd...)

	cid, err := dockerOutput(args...)
	if err != nil {
		t.Fatalf("start %s: %v", image, err)
	}
	t.Cleanup(func() { _, _ = dockerOutput("rm", "-f", cid) })

	published, err := dockerOutput("port", cid, containerPort)
	if err != nil {
		t.Fatalf("read the published port of %s: %v", image, err)
	}
	addr, _, _ := strings.Cut(published, "\n")
	if addr == "" {
		t.Fatalf("docker published no host port for %s port %s", image, containerPort)
	}
	return addr
}

// waitReady polls until ready reports the service is serving. A container that
// never came up fails the test; skipping would leave the assertions that follow
// measuring the harness and not the driver.
func waitReady(t *testing.T, what string, ready func() error) {
	t.Helper()
	deadline := time.Now().Add(containerReadyTimeout)
	err := fmt.Errorf("%s never answered", what)
	for time.Now().Before(deadline) {
		if err = ready(); err == nil {
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	t.Fatalf("%s was not ready within %s: %v", what, containerReadyTimeout, err)
}
