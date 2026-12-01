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
	"encoding/json"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// realisticWorkflowJSON is a finished Workflow the size and shape of the ones a
// busy cluster retains (about 83 KB in memory): a spec and a stored copy of it, stored
// templates, a node per step with its outputs, managed fields and the
// last-applied annotation.
func realisticWorkflowJSON(t testing.TB, i int) []byte {
	t.Helper()
	const steps = 12
	tmpl := func(name string) wfv1.Template {
		return wfv1.Template{
			Name:      name,
			Container: &corev1.Container{Name: "main", Image: "registry.example.com/team/report-runner:1.42.0", Command: []string{"python", "-m", "report"}, Args: []string{"--day", "{{workflow.parameters.day}}"}},
			Inputs: wfv1.Inputs{Parameters: []wfv1.Parameter{
				{Name: "message", Value: wfv1.AnyStringPtr("a parameter value of a believable length for a step")},
			}},
			Metadata: wfv1.Metadata{Labels: map[string]string{"team": "data", "step": name}},
		}
	}
	spec := wfv1.WorkflowSpec{Entrypoint: "main"}
	stored := map[string]wfv1.Template{}
	nodes := wfv1.Nodes{}
	for s := range steps {
		name := fmt.Sprintf("step-%d", s)
		tpl := tmpl(name)
		spec.Templates = append(spec.Templates, tpl)
		stored["ns/"+name] = tpl
		id := fmt.Sprintf("wf-%d-%d", i, s)
		nodes[id] = wfv1.NodeStatus{
			ID: id, Name: fmt.Sprintf("wf-%d[0].%s", i, name), DisplayName: name,
			Type: wfv1.NodeTypePod, TemplateName: name, Phase: wfv1.NodeSucceeded,
			StartedAt: metav1.Now(), FinishedAt: metav1.Now(), HostNodeName: "ip-10-0-12-34.eu-west-1.compute.internal",
			Outputs: &wfv1.Outputs{ExitCode: new(string)},
			Inputs:  &wfv1.Inputs{Parameters: []wfv1.Parameter{{Name: "message", Value: wfv1.AnyStringPtr("a parameter value of a believable length for a step")}}},
		}
	}
	spec.Templates = append(spec.Templates, wfv1.Template{Name: "main", Steps: []wfv1.ParallelSteps{{Steps: []wfv1.WorkflowStep{{Name: "a", Template: "step-0"}}}}})
	wf := wfv1.Workflow{
		TypeMeta: metav1.TypeMeta{APIVersion: "argoproj.io/v1alpha1", Kind: "Workflow"},
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("daily-report-%05d", i), Namespace: "argo", UID: "00000000-0000-0000-0000-000000000001",
			ResourceVersion: fmt.Sprint(1000 + i),
			Labels:          map[string]string{"workflows.argoproj.io/phase": "Succeeded", "dagweave.com/run": fmt.Sprint(i)},
			Annotations:     map[string]string{"kubectl.kubernetes.io/last-applied-configuration": strings.Repeat("y", 8000)},
			ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "workflow-controller", Operation: metav1.ManagedFieldsOperationUpdate, FieldsV1: metav1.NewFieldsV1(`{"f:status":{"f:note":"` + strings.Repeat("x", 6000) + `"}}`)}},
		},
		Spec: spec,
		Status: wfv1.WorkflowStatus{
			Phase: wfv1.WorkflowSucceeded, StartedAt: metav1.Now(), FinishedAt: metav1.Now(),
			Nodes: nodes, StoredTemplates: stored, StoredWorkflowSpec: &spec,
		},
	}
	b, err := json.Marshal(&wf)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func heapInUse() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// TestWorkflowCacheHeapIsBounded pushes thousands of retained Workflows through
// the Workflow informer's transform, keeping what it keeps, and holds the heap
// to a bound that fits the chart's 128Mi limit with room. Without the transform
// the same Workflows take about 400 MB.
func TestWorkflowCacheHeapIsBounded(t *testing.T) {
	const n = 5000
	const bound = 24 << 20

	transform := WorkflowCache(nil).Transform
	if transform == nil {
		t.Fatal("the Workflow informer has no transform, so it caches every Workflow whole")
	}
	sample := realisticWorkflowJSON(t, 0)
	t.Logf("one Workflow is %d bytes of JSON", len(sample))

	before := heapInUse()
	held := make([]any, 0, n)
	for i := range n {
		var wf wfv1.Workflow
		if err := json.Unmarshal(realisticWorkflowJSON(t, i), &wf); err != nil {
			t.Fatal(err)
		}
		slim, err := transform(&wf)
		if err != nil {
			t.Fatal(err)
		}
		held = append(held, slim)
	}
	after := heapInUse()
	used := after - before
	t.Logf("%d Workflows held in %.1f MiB (%d bytes each)", n, float64(used)/(1<<20), used/n)
	if used > bound {
		t.Errorf("%d Workflows hold %.1f MiB, want under %d MiB", n, float64(used)/(1<<20), bound>>20)
	}
	runtime.KeepAlive(held)
}

// TestSlimWorkflowKeepsWhatTheWatchReads holds the fields reconcileWorkflow and
// resync read from the cache: dropping one silently turns every finished
// Workflow into a new report or a skipped one.
func TestSlimWorkflowKeepsWhatTheWatchReads(t *testing.T) {
	var wf wfv1.Workflow
	if err := json.Unmarshal(realisticWorkflowJSON(t, 7), &wf); err != nil {
		t.Fatal(err)
	}
	got, err := SlimWorkflow(&wf)
	if err != nil {
		t.Fatal(err)
	}
	slim := got.(*wfv1.Workflow)
	if slim.Name != wf.Name || slim.Namespace != wf.Namespace || slim.UID != wf.UID || slim.ResourceVersion != wf.ResourceVersion {
		t.Errorf("identity lost: %+v", slim.ObjectMeta)
	}
	if !slim.Status.Phase.Completed() || !slim.Status.FinishedAt.Equal(&wf.Status.FinishedAt) {
		t.Errorf("phase %q finishedAt %v lost", slim.Status.Phase, slim.Status.FinishedAt)
	}
	if len(slim.Status.Nodes) != 0 || len(slim.Status.StoredTemplates) != 0 || slim.Status.StoredWorkflowSpec != nil {
		t.Error("the bulk of status was kept")
	}
}

func TestSlimWorkflowKeepsRunningWhole(t *testing.T) {
	var wf wfv1.Workflow
	if err := json.Unmarshal(realisticWorkflowJSON(t, 7), &wf); err != nil {
		t.Fatal(err)
	}
	wf.Status.Phase = wfv1.WorkflowRunning
	got, err := SlimWorkflow(&wf)
	if err != nil {
		t.Fatal(err)
	}
	if got.(*wfv1.Workflow) != &wf || len(wf.Status.Nodes) == 0 {
		t.Error("a running Workflow was cut down")
	}
}

func TestPastResyncAge(t *testing.T) {
	now := time.Now()
	w := &Watcher{now: func() time.Time { return now }}
	at := func(d time.Duration) *wfv1.Workflow {
		return &wfv1.Workflow{Status: wfv1.WorkflowStatus{FinishedAt: metav1.NewTime(now.Add(-d))}}
	}
	if w.pastResyncAge(at(time.Hour)) {
		t.Error("a Workflow finished an hour ago is recent")
	}
	if !w.pastResyncAge(at(48 * time.Hour)) {
		t.Error("a Workflow finished two days ago is past the cut")
	}
	if w.pastResyncAge(&wfv1.Workflow{}) {
		t.Error("a Workflow with no finish time counts as recent")
	}
}
