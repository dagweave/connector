//go:build s3_integration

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

// The throwaway MinIO the upload suite writes to when CONNECTOR_TEST_S3 has not
// named one already. A copy of the harness in internal/source/container_test.go:
// a _test.go file cannot be shared across packages, and a non-test package
// holding two docker calls seemed worse than the duplication. Same rules as
// there. Nothing skips.
package artifacts

import (
	"bytes"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// containerReadyTimeout bounds how long a started container gets to serve.
const containerReadyTimeout = 60 * time.Second

// dockerOutput runs docker and returns its stdout alone, so a warning on stderr
// cannot be folded into the container id the caller reads.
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
// loopback port and returns the host address that reaches it.
func runContainer(t *testing.T, image, containerPort string, env []string, cmd ...string) string {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Fatalf("docker is not on PATH, so there is no %s for this suite to write to: %v", image, err)
	}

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
// never came up fails the test; skipping would leave the assertions after it
// measuring the harness.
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
