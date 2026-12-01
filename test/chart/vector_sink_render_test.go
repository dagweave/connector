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

// Renders the chart and asserts where Vector's log sink points. Hosted mode's
// claim is that the tenant comes from a signature the connector holds and not
// from a line in a config file, and the config file is the thing that can
// contradict it, so these read the rendered Vector config itself.
package chart

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
)

// forwarderPath is the route the connector's listener serves. Vector's loki sink
// appends it to the endpoint, so the endpoint must not carry it.
const forwarderPath = "/loki/api/v1/push"

// renderedObject is the part of any rendered document these tests read: enough
// to find the Vector ConfigMap and the forwarder Service in one pass.
type renderedObject struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Data map[string]string `json:"data"`
	Spec struct {
		Ports []struct {
			Name string `json:"name"`
			Port int    `json:"port"`
		} `json:"ports"`
	} `json:"spec"`
}

// renderOrRefusal runs helm template and hands back stdout, or stderr and the
// error when the chart refused. A refusal is an answer here and not a failure:
// half these cases prove the chart says no.
//
// A missing helm is still a failure and not a skip, for the reason the sibling
// files give: a skip reports a pass for a sink nothing looked at.
func renderOrRefusal(t *testing.T, sets ...string) (string, string, error) {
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
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	return stdout.String(), stderr.String(), err
}

// renderObjects decodes every document in a render that these tests can read.
func renderObjects(t *testing.T, out, what string) []renderedObject {
	t.Helper()

	var objs []renderedObject
	dec := k8syaml.NewYAMLToJSONDecoder(strings.NewReader(out))
	for {
		var doc renderedObject
		switch err := dec.Decode(&doc); {
		case errors.Is(err, io.EOF):
			return objs
		case err != nil:
			t.Fatalf("decode the render of %s: %v", what, err)
		}
		objs = append(objs, doc)
	}
}

// vectorConfig is the vector.yaml out of the rendered ConfigMap, as text.
func vectorConfig(t *testing.T, out, what string) string {
	t.Helper()

	for _, obj := range renderObjects(t, out, what) {
		if obj.Kind == "ConfigMap" && obj.Data["vector.yaml"] != "" {
			return obj.Data["vector.yaml"]
		}
	}
	t.Fatalf("no Vector ConfigMap in the render of %s; every assertion below would pass on nothing", what)
	return ""
}

// vectorSink parses the sinks.out block out of the rendered Vector config. It is
// YAML inside a string inside YAML, so it is parsed twice, and reading the keys
// is the only way to assert that one of them is absent.
func vectorSink(t *testing.T, out, what string) map[string]any {
	t.Helper()

	var cfg struct {
		Sinks map[string]map[string]any `json:"sinks"`
	}
	if err := yaml.Unmarshal([]byte(vectorConfig(t, out, what)), &cfg); err != nil {
		t.Fatalf("the Vector config rendered by %s is not YAML: %v", what, err)
	}
	sink, ok := cfg.Sinks["out"]
	if !ok {
		t.Fatalf("the Vector config rendered by %s has no sinks.out", what)
	}
	return sink
}

// forwarderAddress is the address of the forwarder Service the same render
// created. It is built from the rendered object and not from a literal, so a
// rename or a port change cannot leave the sink pointing at a stale name.
func forwarderAddress(t *testing.T, out, what string) string {
	t.Helper()

	for _, obj := range renderObjects(t, out, what) {
		if obj.Kind != "Service" {
			continue
		}
		for _, p := range obj.Spec.Ports {
			if p.Name == "logfwd" {
				return fmt.Sprintf("http://%s.%s.svc:%d", obj.Metadata.Name, obj.Metadata.Namespace, p.Port)
			}
		}
	}
	t.Fatalf("no forwarder Service in the render of %s; hosted mode rendered a sink with nothing behind it", what)
	return ""
}

// hostedValues turns hosted mode on in the only shape the chart accepts.
var hostedValues = []string{
	"--set", "features.logs=true",
	"--set", "logs.sink.type=loki",
	"--set", "logs.sink.loki.dagweaveHosted=true",
	"--set", "logForwarder.enabled=true",
}

// Hosted mode ships to the connector's forwarder and to nothing else. The
// address is compared against the Service the same render created, so the two
// cannot drift apart the way a hand-typed endpoint could.
func TestHostedLogsShipToTheForwarderService(t *testing.T) {
	out, stderr, err := renderOrRefusal(t, hostedValues...)
	if err != nil {
		t.Fatalf("hosted mode with the forwarder on must render: %v\n%s", err, stderr)
	}

	want := forwarderAddress(t, out, "hosted mode")
	got, _ := vectorSink(t, out, "hosted mode")["endpoint"].(string)
	if got != want {
		t.Errorf("hosted sink endpoint = %q, want the forwarder Service %q; "+
			"anything else means the bytes skip the connector, and with them the signature", got, want)
	}
	if strings.Contains(got, forwarderPath) {
		t.Errorf("hosted sink endpoint = %q carries %q; Vector appends that itself, "+
			"so the push would land on a doubled path", got, forwarderPath)
	}
}

// The endpoint follows the Service when the release, the name and the port all
// move, because a sink that only matches under the default release name is a
// sink that breaks on the first install that renames anything.
func TestHostedEndpointFollowsTheServiceItPointsAt(t *testing.T) {
	sets := append([]string{
		"--set", "fullnameOverride=dw",
		"--set", "logForwarder.port=9099",
		"--namespace", "argo",
	}, hostedValues...)

	out, stderr, err := renderOrRefusal(t, sets...)
	if err != nil {
		t.Fatalf("a renamed release must still render: %v\n%s", err, stderr)
	}

	want := forwarderAddress(t, out, "a renamed release")
	if want != "http://dw-logs.argo.svc:9099" {
		t.Fatalf("the forwarder Service rendered as %q, so this test is no longer reading what it thinks", want)
	}
	got, _ := vectorSink(t, out, "a renamed release")["endpoint"].(string)
	if got != want {
		t.Errorf("hosted sink endpoint = %q, want %q; the sink does not follow the Service it depends on", got, want)
	}
}

// No tenant_id in the hosted branch. dagweave resolves the tenant from the
// connector row its assertion authenticated and drops whatever the request
// named, so a tenant written here is a value nothing reads that looks like a
// value something does. The sink is not the only place one could come back, and
// a commented-out one would still mislead every grep, so the second check covers
// the whole render and looks for the word and not just the key.
func TestHostedLogsNameNoTenant(t *testing.T) {
	out, stderr, err := renderOrRefusal(t, hostedValues...)
	if err != nil {
		t.Fatalf("hosted mode with the forwarder on must render: %v\n%s", err, stderr)
	}

	if _, found := vectorSink(t, out, "hosted mode")["tenant_id"]; found {
		t.Error("the hosted sink still writes tenant_id; the cluster does not choose the tenant any more, " +
			"and a config that says it does is wrong wherever it is read")
	}
	if strings.Contains(out, "tenant_id") {
		t.Errorf("tenant_id survives in the hosted render:\n%s", vectorConfig(t, out, "hosted mode"))
	}
}

// Every way an operator could ask for a Loki of their own under hosted mode.
//
// All of them are refused because logs.sink is closed. The chart's own guard
// catches the values it documents, and the schema catches a key nobody defined.
// Silently dropping a value someone set is how logs.vector.runAsRoot
// became a setting an operator could believe in. The rows that still render name
// no Loki at all, and they are checked against the forwarder address instead.
func TestHostedLogsCannotBePointedAtALokiDirectly(t *testing.T) {
	const mine = "http://loki.mine.example:3100"

	cases := []struct {
		name        string
		sets        []string
		wantRefusal string
	}{
		{"the documented endpoint", []string{"--set", "logs.sink.loki.endpoint=" + mine}, "logs.sink.loki.endpoint"},
		{"the endpoint as a string", []string{"--set-string", "logs.sink.loki.endpoint=" + mine}, "logs.sink.loki.endpoint"},
		{"the sink type that has no forwarder", []string{"--set", "logs.sink.type=http"}, "dagweaveHosted"},
		{"an endpoint set back to empty", []string{"--set", "logs.sink.loki.endpoint="}, ""},
		{"a key the chart never defined", []string{"--set", "logs.sink.loki.pushEndpoint=" + mine}, "pushEndpoint"},
		{"the http sink's uri", []string{"--set", "logs.sink.http.uri=" + mine}, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, stderr, err := renderOrRefusal(t, append(append([]string{}, hostedValues...), tc.sets...)...)

			if tc.wantRefusal != "" {
				if err == nil {
					t.Fatalf("this rendered; a value the chart documents must be refused rather than quietly dropped, "+
						"or an operator reads it back and believes it did something:\n%s", vectorConfig(t, out, tc.name))
				}
				if !strings.Contains(stderr, tc.wantRefusal) {
					t.Errorf("the refusal was %q; it should name %q, the value that fixes it",
						strings.TrimSpace(stderr), tc.wantRefusal)
				}
				return
			}

			if err != nil {
				t.Fatalf("this must still render: %v\n%s", err, stderr)
			}
			if strings.Contains(out, mine) {
				t.Fatalf("%s reached the rendered chart; hosted mode must not be able to name a Loki", mine)
			}
			want := forwarderAddress(t, out, tc.name)
			got, _ := vectorSink(t, out, tc.name)["endpoint"].(string)
			if got != want {
				t.Errorf("hosted sink endpoint = %q, want the forwarder Service %q", got, want)
			}
		})
	}
}

// Hosted mode with the forwarder off would render a sink addressed at a Service
// this install never creates: Vector retries into a name that does not resolve,
// the DaemonSet stays Ready, and no log ever arrives. The chart says so at
// render instead, the same way the forwarder refuses without features.logs.
func TestHostedLogsRefuseWithoutTheForwarder(t *testing.T) {
	_, stderr, err := renderOrRefusal(t,
		"--set", "features.logs=true",
		"--set", "logs.sink.type=loki",
		"--set", "logs.sink.loki.dagweaveHosted=true",
	)
	if err == nil {
		t.Fatal("hosted mode rendered with logForwarder.enabled=false; the sink points at a Service that is not there")
	}
	if !strings.Contains(stderr, "logForwarder.enabled") {
		t.Errorf("the refusal was %q; it should name the value that fixes it", strings.TrimSpace(stderr))
	}
}

// An operator shipping to their own Loki is untouched by any of the above.
func TestCustomerLokiSinkIsUnchanged(t *testing.T) {
	const theirs = "http://loki.monitoring:3100"

	out, stderr, err := renderOrRefusal(t,
		"--set", "features.logs=true",
		"--set", "logs.sink.type=loki",
		"--set", "logs.sink.loki.endpoint="+theirs,
	)
	if err != nil {
		t.Fatalf("a user-owned Loki must still render: %v\n%s", err, stderr)
	}

	sink := vectorSink(t, out, "a user-owned Loki")
	if got, _ := sink["endpoint"].(string); got != theirs {
		t.Errorf("user sink endpoint = %q, want %q", got, theirs)
	}
	if got, _ := sink["type"].(string); got != "loki" {
		t.Errorf("user sink type = %q, want loki", got)
	}
	labels, _ := sink["labels"].(map[string]any)
	if _, found := labels["namespace"]; !found {
		t.Errorf("the user sink lost its namespace stream label; labels are %v", labels)
	}
	encoding, _ := sink["encoding"].(map[string]any)
	if got, _ := encoding["codec"].(string); got != "json" {
		t.Errorf("user sink codec = %q, want json", got)
	}
}

// Installing the forwarder does not redirect an operator's own sink. The two
// values are independent and an operator who turns the listener on while
// shipping to their own Loki keeps shipping to their own Loki.
func TestForwarderDoesNotHijackACustomerSink(t *testing.T) {
	const theirs = "http://loki.monitoring:3100"

	out, stderr, err := renderOrRefusal(t,
		"--set", "features.logs=true",
		"--set", "logs.sink.type=loki",
		"--set", "logs.sink.loki.endpoint="+theirs,
		"--set", "logForwarder.enabled=true",
	)
	if err != nil {
		t.Fatalf("the forwarder alongside a user sink must render: %v\n%s", err, stderr)
	}

	if got, _ := vectorSink(t, out, "the forwarder alongside a user sink")["endpoint"].(string); got != theirs {
		t.Errorf("user sink endpoint = %q, want %q; turning the listener on moved someone else's logs", got, theirs)
	}
}
