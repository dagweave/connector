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

package artifacts

import (
	"slices"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// wfv1Nodes aliases Argo's node map so the resolver signature reads cleanly and
// callers can pass either the inline status.nodes or offloaded nodes.
type wfv1Nodes = wfv1.Nodes

// extract pulls the S3 output artifacts out of a workflow's nodes into
// ArtifactRefs (name/bucket/key only; no presigning here).
//
// Only S3 artifacts are surfaced. Other artifact repositories Argo supports
// (GCS, OSS, Azure, HTTP, Git, ...) are skipped because the ArtifactRef proto
// models an S3 location; see the package doc for the scope note. An artifact
// that omits its own bucket falls back to defaultBucket (the connection's
// configured repo bucket). Order is deterministic: nodes sorted by id, artifacts
// in the order the node declares them.
func extract(nodes wfv1Nodes, defaultBucket string) []*connectorv1.ArtifactRef {
	if len(nodes) == 0 {
		return nil
	}
	ids := make([]string, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	var out []*connectorv1.ArtifactRef
	for _, id := range ids {
		n := nodes[id]
		if n.Outputs == nil {
			continue
		}
		for _, a := range n.Outputs.Artifacts {
			if a.S3 == nil {
				continue
			}
			bucket := a.S3.Bucket
			if bucket == "" {
				bucket = defaultBucket
			}
			out = append(out, &connectorv1.ArtifactRef{
				Name:     a.Name,
				S3Bucket: bucket,
				S3Key:    a.S3.Key,
			})
		}
	}
	return out
}
