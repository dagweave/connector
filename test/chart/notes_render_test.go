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

// Reads the NOTES an operator is shown at install and asserts what it tells them
// about the scope of the rules they just accepted. The other files here render
// manifests; this one renders prose, and prose is the only place a default
// install admits it is cluster-scoped.
package chart

import (
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

// renderNotes is the NOTES.txt an install prints, and nothing above it.
//
// helm template drops NOTES.txt, which is why the rest of this package cannot see
// this file at all. A client-side dry-run install renders it, nothing is written,
// and the text that comes back is the text the operator reads.
//
// It needs helm 4, not a cluster. helm 3 asks the apiserver for its version
// before it will render a --dry-run=client install and helm 4 does not, so on
// helm 3.20.2 this reads "Kubernetes cluster unreachable" against a server that
// is not listening and on 4.2.3 it renders. flake.lock pins the nixpkgs that
// resolves kubernetes-helm to 4.2.3.
func renderNotes(t *testing.T, sets ...string) string {
	t.Helper()

	helm := os.Getenv("HELM")
	if helm == "" {
		helm = "helm"
	}
	if _, err := exec.LookPath(helm); err != nil {
		t.Fatalf("helm is not on PATH (%v); the nix devshell provides it, or set HELM", err)
	}
	requireHelm4(t, helm)

	args := append([]string{"install", "connector", chartDir, "--dry-run=client"}, requiredValues...)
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
		t.Fatalf("helm install --dry-run=client %s: %v\n%s", strings.Join(sets, " "), err, stderr)
	}

	_, notes, found := strings.Cut(string(out), "\nNOTES:\n")
	if !found {
		t.Fatalf("the dry-run install of %q printed no NOTES section at all, so the operator is told nothing:\n%s",
			strings.Join(sets, " "), out)
	}
	return notes
}

// requireHelm4 asks the version and does not trust the comment above, because
// nothing else here stops a helm 3 being used. helm 3 fetches the apiserver
// version before it renders a client dry-run, so on helm 3 this file reports
// "Kubernetes cluster unreachable" and sends the reader to a cluster that was
// never involved, or renders against whichever one they were pointed at.
// The devshell pins 4.2.3; the plain `helm` on a laptop PATH may be older.
func requireHelm4(t *testing.T, helm string) {
	t.Helper()

	// G204: helm is a path this file already resolved.
	cmd := exec.Command(helm, "version", "--template={{.Version}}") //nolint:gosec
	cmd.Env = helmEnv()
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s version: %v", helm, err)
	}
	got := strings.TrimSpace(string(out))
	major, err := strconv.Atoi(strings.SplitN(strings.TrimPrefix(got, "v"), ".", 2)[0])
	if err != nil {
		t.Fatalf("cannot read a major version out of %q from %s", got, helm)
	}
	if major < 4 {
		t.Fatalf("these tests render NOTES through a client dry-run, which needs helm 4; %s is %s. "+
			"Run them in the dev shell (`direnv exec . go test ./test/chart/`) or point HELM at a 4.x binary.", helm, got)
	}
}

// TestNotesSayAStockInstallIsClusterScoped holds the sentence standing between a
// default install and a permission nobody chose. targetNamespaces ships empty,
// which makes every feature rule a ClusterRole, and with artifacts on that is
// secrets get in every namespace there is or ever will be.
//
// Nothing else the operator sees says so. rbac_render_test.go pins the rule; this
// pins whether anyone is told about it.
func TestNotesSayAStockInstallIsClusterScoped(t *testing.T) {
	notes := renderNotes(t)

	for _, want := range []string{
		"Namespaces served: all of them",
		"targetNamespaces is empty",
		"ClusterRole",
		"Secret get in every namespace",
	} {
		if !strings.Contains(notes, want) {
			t.Errorf("a stock install never says %q, so the operator reads nothing about the scope of "+
				"what they just installed:\n%s", want, notes)
		}
	}
	if strings.Contains(notes, "Roles in those namespaces") {
		t.Errorf("a stock install tells the operator its rules are namespaced Roles, and they are not:\n%s", notes)
	}
}

// hostedForwarder is the one mode where Vector pushes at the connector itself, and
// so the only mode that can lose the startup race with it.
var hostedForwarder = []string{
	"--set", "logForwarder.enabled=true",
	"--set", "logs.sink.type=loki",
	"--set", "logs.sink.loki.dagweaveHosted=true",
}

// TestNotesExplainTheForwarderHealthcheckFailure covers an error the install
// prints that an operator would otherwise not expect. The DaemonSet and the
// manager that serves the forwarder come up together, so Vector runs its one
// startup healthcheck into a port that is not bound yet and logs Connection
// refused.
//
// Measured, not assumed: with a listener bound late, vector keeps running,
// retries, and delivers the whole backlog once the port answers. So the cost of
// the race is this line and nothing else, and the fix is telling the operator
// that instead of putting an initContainer on every node. The NOTES have to say
// both halves, because a warning that only says "expected" leaves someone with a
// genuinely dead forwarder reading it as reassurance.
func TestNotesExplainTheForwarderHealthcheckFailure(t *testing.T) {
	notes := renderNotes(t, hostedForwarder...)

	for _, want := range []string{
		"Healthcheck failed",
		"Connection refused",
		"Nothing is lost",
		// The line that does mean the forwarder is unreachable.
		"Retrying after error",
	} {
		if !strings.Contains(notes, want) {
			t.Errorf("a hosted-forwarder install never says %q, so the operator meets the error with "+
				"nothing to read it against:\n%s", want, notes)
		}
	}
}

// TestNotesKeepTheHealthcheckWarningToTheModeThatHasIt is the other side. Every
// other sink writes somewhere the operator already runs, so there is no race to
// warn about, and a warning about a component this install does not have teaches
// an operator to skim the section.
func TestNotesKeepTheHealthcheckWarningToTheModeThatHasIt(t *testing.T) {
	for name, sets := range map[string][]string{
		"stock install":  nil,
		"user loki":      {"--set", "logs.sink.type=loki", "--set", "logs.sink.loki.endpoint=http://loki.monitoring:3100"},
		"forwarder only": {"--set", "logForwarder.enabled=true"},
	} {
		t.Run(name, func(t *testing.T) {
			if notes := renderNotes(t, sets...); strings.Contains(notes, "Healthcheck failed") {
				t.Errorf("this install has no dagweave-hosted sink, and the NOTES still warn about the "+
					"forwarder healthcheck:\n%s", notes)
			}
		})
	}
}

// TestNotesNameTheNamespacesWhenTheInstallIsScoped is the other branch, and it is
// what catches a rename of the value or a condition read the wrong way round.
// Both of those leave the stock text rendering correctly by accident, because an
// unset value and an unread one look the same from the empty side.
func TestNotesNameTheNamespacesWhenTheInstallIsScoped(t *testing.T) {
	notes := renderNotes(t, "--set", "targetNamespaces={argo,team-a}")

	for _, want := range []string{
		"Namespaces served: argo, team-a",
		"Roles in those namespaces",
	} {
		if !strings.Contains(notes, want) {
			t.Errorf("an install scoped to argo and team-a never says %q:\n%s", want, notes)
		}
	}
	for _, unwanted := range []string{"ClusterRole", "Secret get in every namespace", "all of them"} {
		if strings.Contains(notes, unwanted) {
			t.Errorf("an install scoped to argo and team-a still says %q, which is the warning for the "+
				"install the operator declined:\n%s", unwanted, notes)
		}
	}
}

// An entry with features is a map, and the NOTES must print its name, not the map.
func TestNotesNamePerNamespaceEntries(t *testing.T) {
	notes := renderNotes(t, valuesFile(t, perNamespaceValues)...)
	for _, want := range []string{
		"Namespaces served: argo, reporting",
		`ArgoConnection "default-reporting" serves reporting`,
	} {
		if !strings.Contains(notes, want) {
			t.Errorf("NOTES never say %q:\n%s", want, notes)
		}
	}
}
