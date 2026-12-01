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

package executor

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

func submitStamped(manifest string, annotations, labels map[string]string) *connectorv1.Command {
	return &connectorv1.Command{
		CommandId: "c-stamp",
		Payload: &connectorv1.Command_SubmitWorkflow{
			SubmitWorkflow: &connectorv1.SubmitWorkflow{
				Target:         &connectorv1.ResourceTarget{Namespace: "target-ns", ArgoInstanceId: "argo-a"},
				ManifestYaml:   []byte(manifest),
				RunAnnotations: annotations,
				RunLabels:      labels,
			},
		},
	}
}

func TestSubmitWritesTheRunStampOntoTheWorkflow(t *testing.T) {
	e, c := newExecutor(t, allOn())
	stamp := map[string]string{"dagweave.com/triggered-by": "user:ana@example.com", "dagweave.com/run-id": "r1"}
	if _, err := e.DispatchCommand(context.Background(), submitStamped(workflowYAML, stamp, map[string]string{"dagweave.com/run-id": "r1"})); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("argoproj.io/v1alpha1")
	u.SetKind("Workflow")
	if err := c.Get(context.Background(), types.NamespacedName{Namespace: "target-ns", Name: "hello"}, u); err != nil {
		t.Fatalf("get: %v", err)
	}
	if got := u.GetAnnotations()["dagweave.com/triggered-by"]; got != "user:ana@example.com" {
		t.Fatalf("triggered-by annotation = %q", got)
	}
	if got := u.GetLabels()["dagweave.com/run-id"]; got != "r1" {
		t.Fatalf("run-id label = %q", got)
	}
}

// The manifest is the part a workflow author wrote. Nothing in it may carry a
// reserved key that the stamp beside it does not vouch for.
func TestSubmitRefusesAReservedKeyTheStampDidNotSend(t *testing.T) {
	forgedTop := strings.Replace(workflowYAML, "  name: hello\n",
		"  name: hello\n  annotations:\n    dagweave.com/triggered-by: user:boss@example.com\n", 1)
	forgedWorkflowMetadata := strings.Replace(workflowYAML, "  entrypoint: main\n",
		"  entrypoint: main\n  workflowMetadata:\n    labels:\n      dagweave.com/team: other\n", 1)
	forgedPod := strings.Replace(workflowYAML, "  - name: main\n",
		"  - name: main\n    metadata:\n      annotations:\n        dagweave.com/run-id: x\n", 1)
	stamp := map[string]string{"dagweave.com/triggered-by": "user:ana@example.com"}

	for name, manifest := range map[string]string{
		"top-level value differs": forgedTop,
		"workflowMetadata label":  forgedWorkflowMetadata,
		"template pod annotation": forgedPod,
	} {
		t.Run(name, func(t *testing.T) {
			e, _ := newExecutor(t, allOn())
			_, err := e.DispatchCommand(context.Background(), submitStamped(manifest, stamp, nil))
			if err == nil || !strings.Contains(err.Error(), "dagweave.com/") {
				t.Fatalf("want a refusal naming the reserved key, got %v", err)
			}
		})
	}
}

// An older dagweave sends no stamp and no reserved keys; that Workflow goes as it always did.
func TestSubmitWithoutAStampIsUnchanged(t *testing.T) {
	e, _ := newExecutor(t, allOn())
	if _, err := e.DispatchCommand(context.Background(), submitStamped(workflowYAML, nil, nil)); err != nil {
		t.Fatalf("dispatch: %v", err)
	}
}

// The stamp is dagweave's to set, and dagweave may only set its own prefix through it.
func TestSubmitRefusesAStampOutsideThePrefix(t *testing.T) {
	e, _ := newExecutor(t, allOn())
	_, err := e.DispatchCommand(context.Background(), submitStamped(workflowYAML, map[string]string{"example.com/env": "prod"}, nil))
	if err == nil {
		t.Fatal("want a refusal for a stamp key outside dagweave.com/")
	}
}

func TestApplyRefusesAReservedKeyInACronWorkflow(t *testing.T) {
	e, _ := newExecutor(t, allOn())
	forged := strings.Replace(cronWorkflowYAML, "  workflowSpec:\n",
		"  workflowMetadata:\n    annotations:\n      dagweave.com/triggered-by: user:boss@example.com\n  workflowSpec:\n", 1)
	cmd := &connectorv1.Command{
		CommandId: "c-cron",
		Payload: &connectorv1.Command_ApplyCronWorkflow{
			ApplyCronWorkflow: &connectorv1.ApplyCronWorkflow{
				Target:       &connectorv1.ResourceTarget{Namespace: "target-ns", ArgoInstanceId: "argo-a"},
				ManifestYaml: []byte(forged),
			},
		},
	}
	if _, err := e.DispatchCommand(context.Background(), cmd); err == nil {
		t.Fatal("want the CronWorkflow refused")
	}
}
