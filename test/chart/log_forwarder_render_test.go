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

// Renders the chart and asserts what the log forwarder value reaches. The port
// only exists if the manager was told to open it and the Service only points
// somewhere if both name the same port, and a template is the only thing that
// can be asked whether those two agree.
package chart

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
)

// renderRaw is the whole rendered chart as text, which is what a check for the
// absence of something has to read: a decoder can only see documents that exist.
func renderRaw(t *testing.T, sets ...string) string {
	t.Helper()

	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	if _, err := exec.LookPath(helm); err != nil {
		t.Fatalf("helm is not on PATH (%v); the nix devshell provides it, or set HELM", err)
	}

	args := append([]string{"template", "connector", chartDir}, requiredValues...)
	args = append(args, sets...)
	cmd := exec.Command(helm, args...) //nolint:gosec // G204: args are this file's own literals
	cmd.Env = helmEnv()
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			stderr = exitErr.Stderr
		}
		t.Fatalf("helm template %s: %v\n%s", strings.Join(sets, " "), err, stderr)
	}
	return string(out)
}

// renderErr is the message a render that must not succeed came back with.
func renderErr(t *testing.T, sets ...string) string {
	t.Helper()

	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	args := append([]string{"template", "connector", chartDir}, requiredValues...)
	args = append(args, sets...)
	cmd := exec.Command(helm, args...) //nolint:gosec // G204: args are this file's own literals
	cmd.Env = helmEnv()
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err == nil {
		t.Fatalf("helm template %s rendered, want a refusal", strings.Join(sets, " "))
	}
	return stderr.String()
}

// A stock install has no forwarder: no listener, no Service, no flag.
func TestLogForwarderIsOffInAStockInstall(t *testing.T) {
	out := renderRaw(t)

	for _, unwanted := range []string{"--log-forward-bind-address", "connector-logs", "logfwd"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("a stock install rendered %q; the forwarder is opt-in and this is a port nobody asked for", unwanted)
		}
	}
}

// Turned on, the flag and the Service have to name the same port, or the
// Service points at a listener that is not there and every batch is refused.
func TestLogForwarderPortIsTheSameOnBothSides(t *testing.T) {
	out := renderRaw(t, "--set", "logForwarder.enabled=true", "--set", "logForwarder.port=9099")

	for _, want := range []string{
		"--log-forward-bind-address=:9099",
		"containerPort: 9099",
		"port: 9099",
		"targetPort: logfwd",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("rendered chart is missing %q; the Service and the listener disagree about where a batch goes", want)
		}
	}
	if !strings.Contains(out, "name: connector-logs") {
		t.Error("no connector-logs Service rendered; nothing in the cluster can address the forwarder")
	}
}

// The forwarder is cluster-internal and there is no value that publishes it.
func TestLogForwarderIsNotReachableFromOutsideTheCluster(t *testing.T) {
	out := renderRaw(t, "--set", "logForwarder.enabled=true")

	for _, unwanted := range []string{"kind: Ingress", "nodePort", "LoadBalancer", "hostNetwork", "hostPort"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("turning the forwarder on rendered %q; this port mints dagweave assertions "+
				"and must not leave the cluster", unwanted)
		}
	}
}

// A forwarder with no Vector to push to it is a listener nobody calls, so the
// chart says so at render and does not install a port that stays silent.
func TestLogForwarderRefusesToRenderWithoutTheLogsFeature(t *testing.T) {
	msg := renderErr(t, "--set", "logForwarder.enabled=true", "--set", "features.logs=false")

	if !strings.Contains(msg, "features.logs") {
		t.Errorf("refusal was %q; it should name the feature the operator has to turn on", strings.TrimSpace(msg))
	}
}

// The OTLP policy selects the connector pods, so every ingress it does not name
// is denied. With both features on it has to name the forwarder's port too.
func TestOTLPPolicyStillAllowsTheForwarderPort(t *testing.T) {
	out := renderRaw(t,
		"--set", "logForwarder.enabled=true",
		"--set", "otlpReceiver.enabled=true",
		"--set", "otlpReceiver.networkPolicy.enabled=true",
		"--set", "otlpReceiver.networkPolicy.from[0].podSelector.matchLabels.app=workflow-controller",
	)

	policy := out[strings.Index(out, "kind: NetworkPolicy"):]
	if !strings.Contains(policy, "port: 8082") {
		t.Errorf("the OTLP NetworkPolicy does not allow the forwarder's port, "+
			"so turning both on kills log shipping silently:\n%s", policy)
	}
}
