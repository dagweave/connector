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
	"fmt"
	"maps"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ReservedPrefix is the metadata prefix only dagweave's run stamp may write. An
// admission policy trusts dagweave.com/triggered-by and the rest because nothing
// but this file puts them on a Workflow the connector creates, so every manifest
// that reaches the cluster through here is checked for them.
const ReservedPrefix = "dagweave.com/"

// metadataMaps are the keys whose map values Kubernetes or Argo turn into
// labels or annotations on some object: metadata, workflowMetadata, podMetadata
// and every template's metadata all spell them this way.
var metadataMaps = map[string]bool{"labels": true, "annotations": true, "labelsFrom": true}

// runStamp is the trusted metadata a SubmitWorkflow carries beside its manifest.
type runStamp struct {
	annotations map[string]string
	labels      map[string]string
}

// applyRunStamp refuses a Workflow carrying a reserved key dagweave did not put
// in the stamp, then writes the stamp onto its metadata. A reserved key at the
// top level is allowed only when it matches the stamp, because a dagweave that
// also writes the stamp into the manifest keeps older connectors stamping too.
func applyRunStamp(obj *unstructured.Unstructured, s runStamp) error {
	for _, m := range []map[string]string{s.annotations, s.labels} {
		for k := range m {
			if !strings.HasPrefix(k, ReservedPrefix) {
				return fmt.Errorf("executor: run stamp key %q is outside %s", k, ReservedPrefix)
			}
		}
	}
	if err := refuseReservedBelowMetadata(obj); err != nil {
		return err
	}
	if err := checkTopLevel("annotation", obj.GetAnnotations(), s.annotations); err != nil {
		return err
	}
	if err := checkTopLevel("label", obj.GetLabels(), s.labels); err != nil {
		return err
	}
	obj.SetAnnotations(merged(obj.GetAnnotations(), s.annotations))
	obj.SetLabels(merged(obj.GetLabels(), s.labels))
	return nil
}

// refuseReserved refuses any reserved key anywhere in a manifest, the rule for
// everything but a stamped submit: a WorkflowTemplate or CronWorkflow carrying
// one in its workflowMetadata would hand it to every Workflow made from it.
func refuseReserved(obj *unstructured.Unstructured) error {
	if k := firstReserved(obj.Object); k != "" {
		return reservedErr(obj, k)
	}
	return nil
}

func refuseReservedBelowMetadata(obj *unstructured.Unstructured) error {
	for key, v := range obj.Object {
		if key == "metadata" {
			continue
		}
		if k := firstReserved(v); k != "" {
			return reservedErr(obj, k)
		}
	}
	return nil
}

func reservedErr(obj *unstructured.Unstructured, key string) error {
	return fmt.Errorf("executor: refusing %s %q: it sets %q, and only dagweave's run stamp may set %s keys",
		obj.GetKind(), obj.GetName(), key, ReservedPrefix)
}

func checkTopLevel(what string, have, stamp map[string]string) error {
	for k, v := range have {
		if !strings.HasPrefix(k, ReservedPrefix) {
			continue
		}
		if want, ok := stamp[k]; !ok || want != v {
			return fmt.Errorf("executor: refusing Workflow: %s %q does not match the run stamp dagweave sent", what, k)
		}
	}
	return nil
}

// firstReserved walks a manifest tree and returns the first reserved key it
// finds in a labels, annotations or labelsFrom map, in a stable order.
func firstReserved(v any) string {
	switch t := v.(type) {
	case map[string]any:
		for _, k := range slices.Sorted(maps.Keys(t)) {
			if m, ok := t[k].(map[string]any); ok && metadataMaps[k] {
				for mk := range m {
					if strings.HasPrefix(mk, ReservedPrefix) {
						return mk
					}
				}
			}
			if found := firstReserved(t[k]); found != "" {
				return found
			}
		}
	case []any:
		for _, e := range t {
			if found := firstReserved(e); found != "" {
				return found
			}
		}
	}
	return ""
}

func merged(base, over map[string]string) map[string]string {
	if len(over) == 0 {
		return base
	}
	out := make(map[string]string, len(base)+len(over))
	maps.Copy(out, base)
	maps.Copy(out, over)
	return out
}
