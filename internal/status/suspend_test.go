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

package status

import (
	"testing"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	corev1 "k8s.io/api/core/v1"
)

func suspendTmpl(name, duration string) wfv1.Template {
	return wfv1.Template{Name: name, Suspend: &wfv1.SuspendTemplate{Duration: duration}}
}

func suspendNode(id, template string) wfv1.NodeStatus {
	return wfv1.NodeStatus{ID: id, DisplayName: id, Type: wfv1.NodeTypeSuspend, TemplateName: template, TemplateScope: "local/" + logWF}
}

// wantDurations checks the duration sent for every node; a node missing from want must have none.
func wantDurations(t *testing.T, wf *wfv1.Workflow, want map[string]string) {
	t.Helper()
	for _, n := range workflowToStatusUpdate(wf, "", nil, nil, nil).GetNodes() {
		w, ok := want[n.GetId()]
		if (n.SuspendDuration != nil) != ok || n.GetSuspendDuration() != w {
			t.Errorf("node %s: suspend_duration = %v, want %q (set %v)", n.GetId(), n.SuspendDuration, w, ok)
		}
	}
}

func TestSuspendDurationFromTheSpec(t *testing.T) {
	pod := suspendNode("pod", "wait")
	pod.Type = wfv1.NodeTypePod
	wf := &wfv1.Workflow{
		Spec: wfv1.WorkflowSpec{Templates: []wfv1.Template{
			suspendTmpl("wait", "30"),
			suspendTmpl("param", "{{workflow.parameters.wait}}"),
			suspendTmpl("approve", ""),
		}},
		Status: wfv1.WorkflowStatus{Nodes: wfv1.Nodes{
			"timed":   suspendNode("timed", "wait"),
			"param":   suspendNode("param", "param"),
			"approve": suspendNode("approve", "approve"),
			"missing": suspendNode("missing", "gone"),
			"pod":     pod,
		}},
	}
	wf.Name = logWF
	wantDurations(t, wf, map[string]string{"timed": "30", "param": "{{workflow.parameters.wait}}"})
}

// An inline template has no name, so it is found on the step or task that declares it.
func TestSuspendDurationFromAnInlineTemplate(t *testing.T) {
	inline := func(d string) *wfv1.Template { t := suspendTmpl("", d); return &t }
	// The display name is no guide to the step: a template can set its own.
	child := func(id, name, boundary string) wfv1.NodeStatus {
		n := suspendNode(id, "")
		n.Name, n.DisplayName, n.BoundaryID = name, "Wait a bit", boundary
		return n
	}
	wf := &wfv1.Workflow{
		Spec: wfv1.WorkflowSpec{Templates: []wfv1.Template{
			{Name: "main", Steps: []wfv1.ParallelSteps{{Steps: []wfv1.WorkflowStep{
				{Name: "pause", Inline: inline("1m")},
				{Name: "approve", Inline: inline("")},
				{Name: "nested", Inline: &wfv1.Template{DAG: &wfv1.DAGTemplate{Tasks: []wfv1.DAGTask{{Name: "deep", Inline: inline("2m")}}}}},
			}}}},
		}},
		Status: wfv1.WorkflowStatus{Nodes: wfv1.Nodes{
			"root":    {ID: "root", Name: logWF, Type: wfv1.NodeTypeSteps, TemplateName: "main", TemplateScope: "local/" + logWF},
			"plain":   child("plain", logWF+"[0].pause", "root"),
			"looped":  child("looped", logWF+"[0].pause(0:a)", "root"),
			"approve": child("approve", logWF+"[0].approve", "root"),
			"nested":  {ID: "nested", Name: logWF + "[0].nested(0)", DisplayName: "Nested", Type: wfv1.NodeTypeDAG, BoundaryID: "root", TemplateScope: "local/" + logWF},
			"deep":    child("deep", logWF+"[0].nested(0).deep", "nested"),
			"orphan":  child("orphan", logWF+"[0].pause", "gone"),
		}},
	}
	wf.Name = logWF
	wantDurations(t, wf, map[string]string{"plain": "1m", "looped": "1m", "deep": "2m"})
}

func TestSuspendDurationFromAStoredTemplate(t *testing.T) {
	ref := suspendNode("ref", "")
	ref.TemplateRef = &wfv1.TemplateRef{Name: "lib", Template: "wait"}
	wf := &wfv1.Workflow{Status: wfv1.WorkflowStatus{
		StoredTemplates: map[string]wfv1.Template{"namespaced/lib/wait": suspendTmpl("wait", "5m")},
		Nodes:           wfv1.Nodes{"ref": ref},
	}}
	wf.Name = logWF
	wantDurations(t, wf, map[string]string{"ref": "5m"})
}

func TestSuspendDurationForOffloadedNodes(t *testing.T) {
	wf, _ := offloadedWF(t)
	wf.Spec.Templates = []wfv1.Template{suspendTmpl("wait", "30")}
	nodes := wfv1.Nodes{"n1": suspendNode("n1", "wait")}
	ref := &corev1.SecretReference{Namespace: logNS, Name: "offload"}

	su := reconcileOffload(t, offloadConn(ref), wf, staticOffloadReader{nodes: nodes}).snapshot()[0]

	if len(su.GetNodes()) != 1 || su.GetNodes()[0].GetSuspendDuration() != "30" {
		t.Fatalf("nodes = %v, want one with suspend_duration 30", su.GetNodes())
	}
}
