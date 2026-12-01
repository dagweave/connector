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

// Renders podLabelGuard and reads what the API server would be handed. The two
// ways this feature fails are silent: a policy that names an identity no request
// carries admits every forged label, and one that names the wrong identity
// refuses the workflow-controller's own pods and stops every run. Both look like
// a clean install, so the assertions here are about the exact match expression
// and the exact username, not about the objects being present.
package chart

import (
	"strings"
	"testing"
)

// guardOn is a working guard: the gate plus the one identity that may stamp.
var guardOn = []string{
	"--set", "podLabelGuard.enabled=true",
	"--set", "podLabelGuard.allowedServiceAccounts={argo/argo}",
}

// A stock install has no policy. It needs 1.30 and the chart's floor is 1.25.
func TestPodLabelGuardIsOffInAStockInstall(t *testing.T) {
	if strings.Contains(renderRaw(t), "ValidatingAdmissionPolicy") {
		t.Error("a stock install rendered an admission policy; the guard is opt-in and " +
			"the chart still installs on 1.25, where the kind does not exist")
	}
}

// The username is the whole policy. system:serviceaccount:<ns>:<name> is what
// the API server puts in request.userInfo for a ServiceAccount, and the entry is
// namespace/name because that is what an operator can read off the controller
// Deployment; anything else here matches nothing while looking like it matches.
func TestPodLabelGuardMatchesTheServiceAccountUsername(t *testing.T) {
	out := renderRaw(t, guardOn...)

	if !strings.Contains(out, `request.userInfo.username in ["system:serviceaccount:argo:argo"]`) {
		t.Errorf("the policy does not match system:serviceaccount:argo:argo, so the identity that "+
			"really creates workflow pods is not the one allowed:\n%s", policyOf(t, out))
	}
}

// A label added after creation reaches Loki the same way one set at creation
// does, and a merge patch through the status subresource sets labels on 1.30.
// Both have to be in matchConstraints or the guard is a speed bump.
func TestPodLabelGuardCoversUpdateAndTheStatusSubresource(t *testing.T) {
	policy := policyOf(t, renderRaw(t, guardOn...))

	for _, want := range []string{`"CREATE", "UPDATE"`, `"pods", "pods/status"`} {
		if !strings.Contains(policy, want) {
			t.Errorf("matchConstraints is missing %s; a pod can then be created bare and stamped "+
				"a second later:\n%s", want, policy)
		}
	}
}

// Only a request that puts a label there is refused. A pod that already carries
// them is patched constantly, by the kubelet on every status write and by Argo
// when it labels a completed pod, and refusing those would stop every run.
func TestPodLabelGuardOnlyRefusesAChangeToTheLabels(t *testing.T) {
	policy := policyOf(t, renderRaw(t, guardOn...))

	if !strings.Contains(policy, "!(l in variables.oldLabels) || variables.oldLabels[l] != variables.labels[l]") {
		t.Errorf("the policy does not compare the label against the object as it was, so it refuses "+
			"every write to a pod that already carries one:\n%s", policy)
	}
}

// Both labels, not just the one the read selector keys on. Vector's hosted
// filter drops an event unless workflow and owner are both there, so a pod
// stamped with only one is useless to a forger today, and one guarded label
// would leave that a rewrite of the Vector config away from being wrong.
func TestPodLabelGuardGuardsBothLabels(t *testing.T) {
	policy := policyOf(t, renderRaw(t, guardOn...))

	for _, label := range []string{"dagweave.io/workflow-id", "dagweave.io/owner-id"} {
		if !strings.Contains(policy, "'"+label+"'") {
			t.Errorf("%s is not in the guarded set, so anyone may set it:\n%s", label, policy)
		}
	}
}

// An expression that errors has to refuse the pod. Ignore would admit it, which
// is the guard silently not running, and this policy exists to end that state.
func TestPodLabelGuardFailsClosed(t *testing.T) {
	policy := policyOf(t, renderRaw(t, guardOn...))

	if !strings.Contains(policy, "failurePolicy: Fail") {
		t.Errorf("the policy does not fail closed, so an expression that errors admits the pod:\n%s", policy)
	}
}

// The binding follows targetNamespaces, which is also the only place Vector
// tails. Named, it is scoped to those; empty, it covers the cluster, because
// that is the reach Vector has then.
func TestPodLabelGuardBindingFollowsTargetNamespaces(t *testing.T) {
	scoped := renderRaw(t, append(guardOn, "--set", "targetNamespaces={argo,ci}")...)
	binding := scoped[strings.Index(scoped, "kind: ValidatingAdmissionPolicyBinding"):]

	for _, want := range []string{"kubernetes.io/metadata.name", "operator: In", `- "argo"`, `- "ci"`} {
		if !strings.Contains(binding, want) {
			t.Errorf("the binding is missing %q, so it refuses pods in namespaces this connector "+
				"does not serve and whose logs Vector never reads:\n%s", want, binding)
		}
	}

	wide := renderRaw(t, guardOn...)
	wideBinding := wide[strings.Index(wide, "kind: ValidatingAdmissionPolicyBinding"):]
	if strings.Contains(wideBinding, "namespaceSelector") {
		t.Errorf("targetNamespaces is empty but the binding still selects namespaces; empty means "+
			"every namespace everywhere else in this chart:\n%s", wideBinding)
	}
}

// Below 1.30 the kind does not exist, so rendering it would install nothing and
// report success. The refusal has to say the version it saw, because under helm
// template that version is helm's own default and not any cluster's.
func TestPodLabelGuardRefusesBelow130(t *testing.T) {
	msg := renderErr(t, append(guardOn, "--kube-version", "1.25.0")...)

	for _, want := range []string{"1.25.0", "1.30", "--kube-version"} {
		if !strings.Contains(msg, want) {
			t.Errorf("refusal was %q; it has to name %q or the operator cannot tell which cluster "+
				"version was read", strings.TrimSpace(msg), want)
		}
	}
}

// An empty list is the outage shape: the policy would refuse the pods the
// workflow-controller creates for every dagweave run.
func TestPodLabelGuardRefusesAnEmptyAllowList(t *testing.T) {
	msg := renderErr(t, "--set", "podLabelGuard.enabled=true")

	if !strings.Contains(msg, "podLabelGuard.allowedServiceAccounts") {
		t.Errorf("refusal was %q; it has to name the value that is missing", strings.TrimSpace(msg))
	}
}

// An entry that is not namespace/name cannot become a username, and a policy
// that matches nothing admits every forged label.
func TestPodLabelGuardRefusesAnEntryThatIsNotNamespaceSlashName(t *testing.T) {
	msg := renderErr(t, "--set", "podLabelGuard.enabled=true",
		"--set", "podLabelGuard.allowedServiceAccounts={argo}")

	if !strings.Contains(msg, "namespace/name") {
		t.Errorf("refusal was %q; it has to say what shape the entry should be", strings.TrimSpace(msg))
	}
}

// policyOf is the ValidatingAdmissionPolicy document out of a rendered chart.
func policyOf(t *testing.T, out string) string {
	t.Helper()
	start := strings.Index(out, "kind: ValidatingAdmissionPolicy\n")
	if start < 0 {
		t.Fatalf("no ValidatingAdmissionPolicy in the rendered chart:\n%s", out)
	}
	end := strings.Index(out[start:], "kind: ValidatingAdmissionPolicyBinding")
	if end < 0 {
		return out[start:]
	}
	return out[start : start+end]
}
