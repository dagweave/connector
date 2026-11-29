/*
Copyright 2026 dagweave.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package status

import (
	"strings"
	"testing"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
)

func param(name, value string) wfv1.Parameter {
	return wfv1.Parameter{Name: name, Value: wfv1.AnyStringPtr(value)}
}

func TestWorkflowOutputsReadsTheWorkflowAndItsNodes(t *testing.T) {
	wf := &wfv1.Workflow{}
	wf.Status.Outputs = &wfv1.Outputs{Parameters: []wfv1.Parameter{param("env-url", "https://pr-123.example.com")}}
	nodes := wfv1.Nodes{
		"n2": {ID: "n2", Outputs: &wfv1.Outputs{Parameters: []wfv1.Parameter{param("count", "3")}}},
		"n1": {ID: "n1", Outputs: &wfv1.Outputs{Parameters: []wfv1.Parameter{{Name: "pending"}}}},
		"n0": {ID: "n0"},
	}
	top, perNode := workflowOutputs(wf, nodes)
	if len(top) != 1 || top[0].GetName() != "env-url" || top[0].GetValue() != "https://pr-123.example.com" {
		t.Fatalf("workflow outputs = %v", top)
	}
	// n1's only parameter has no value yet, so n1 is not listed.
	if len(perNode) != 1 || perNode[0].GetNodeId() != "n2" || perNode[0].GetParameters()[0].GetValue() != "3" {
		t.Fatalf("node outputs = %v", perNode)
	}
}

func TestOutputsDropWhatLooksLikeASecret(t *testing.T) {
	wf := &wfv1.Workflow{}
	wf.Status.Outputs = &wfv1.Outputs{Parameters: []wfv1.Parameter{
		param("db-password", "hunter2"),
		param("url", "https://admin:hunter2@db.example.com"),
		param("key", "AKIAABCDEFGHIJKLMNOP"), // gitleaks:allow
		param("pem", "-----BEGIN RSA PRIVATE KEY-----\nabc"),
		param("plain", "https://pr-1.example.com"),
	}}
	top, _ := workflowOutputs(wf, nil)
	for _, p := range top[:4] {
		if !p.GetRedacted() || p.GetValue() != "" {
			t.Errorf("%s: want redacted with no value, got %v", p.GetName(), p)
		}
	}
	if top[4].GetRedacted() || top[4].GetValue() == "" {
		t.Errorf("plain: want the value sent, got %v", top[4])
	}
}

func TestOutputsAreCapped(t *testing.T) {
	wf := &wfv1.Workflow{}
	long := strings.Repeat("é", maxOutputValueBytes)
	ps := make([]wfv1.Parameter, 0, maxOutputParams+6)
	ps = append(ps, param("long", long))
	for range maxOutputParams + 5 {
		ps = append(ps, param("p", "v"))
	}
	wf.Status.Outputs = &wfv1.Outputs{Parameters: ps}
	top, _ := workflowOutputs(wf, nil)
	if len(top) != maxOutputParams {
		t.Fatalf("got %d parameters, want the cap of %d", len(top), maxOutputParams)
	}
	v := top[0].GetValue()
	if !top[0].GetTruncated() || len(v) > maxOutputValueBytes || !strings.HasSuffix(v, "é") {
		t.Fatalf("long value: truncated=%v len=%d, want cut on a rune boundary", top[0].GetTruncated(), len(v))
	}
}

func TestNodeOutputsStopAtTheReportBudget(t *testing.T) {
	nodes := wfv1.Nodes{}
	big := strings.Repeat("x", maxOutputValueBytes)
	for i := range 40 {
		id := "n" + string(rune('a'+i/26)) + string(rune('a'+i%26))
		nodes[id] = wfv1.NodeStatus{ID: id, Outputs: &wfv1.Outputs{Parameters: []wfv1.Parameter{param("v", big)}}}
	}
	_, perNode := workflowOutputs(&wfv1.Workflow{}, nodes)
	total := 0
	for _, n := range perNode {
		for _, p := range n.GetParameters() {
			total += len(p.GetValue())
		}
	}
	if total > maxOutputBytes || len(perNode) >= 40 {
		t.Fatalf("sent %d bytes across %d nodes, want at most %d bytes", total, len(perNode), maxOutputBytes)
	}
}
