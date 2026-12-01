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

package artifacts

import (
	"testing"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
)

// s3Art builds an Argo output Artifact backed by an S3 location.
func s3Art(name, bucket, key string) wfv1.Artifact {
	return wfv1.Artifact{
		Name: name,
		ArtifactLocation: wfv1.ArtifactLocation{
			S3: &wfv1.S3Artifact{
				S3Bucket: wfv1.S3Bucket{Bucket: bucket},
				Key:      key,
			},
		},
	}
}

func TestExtractS3Artifacts(t *testing.T) {
	nodes := wfv1.Nodes{
		// Deliberately out of id order so we assert the sort.
		"n2": {
			ID: "n2",
			Outputs: &wfv1.Outputs{Artifacts: wfv1.Artifacts{
				s3Art("report", "bucket-b", "runs/report.html"),
			}},
		},
		"n1": {
			ID: "n1",
			Outputs: &wfv1.Outputs{Artifacts: wfv1.Artifacts{
				s3Art("model", "bucket-a", "runs/model.pkl"),
				s3Art("metrics", "bucket-a", "runs/metrics.json"),
			}},
		},
	}

	refs := extract(nodes, "")
	if len(refs) != 3 {
		t.Fatalf("refs = %d, want 3", len(refs))
	}
	// n1 (sorted first) declares model then metrics; n2 declares report.
	if refs[0].GetName() != "model" || refs[0].GetS3Bucket() != "bucket-a" || refs[0].GetS3Key() != "runs/model.pkl" {
		t.Errorf("refs[0] = %+v", refs[0])
	}
	if refs[1].GetName() != "metrics" || refs[1].GetS3Key() != "runs/metrics.json" {
		t.Errorf("refs[1] = %+v", refs[1])
	}
	if refs[2].GetName() != "report" || refs[2].GetS3Bucket() != "bucket-b" {
		t.Errorf("refs[2] = %+v", refs[2])
	}
	// Nothing is presigned by extraction alone.
	for _, r := range refs {
		if r.GetPresignedUrl() != "" {
			t.Errorf("extract must not presign, got %q for %s", r.GetPresignedUrl(), r.GetName())
		}
	}
}

func TestExtractDefaultBucketFallback(t *testing.T) {
	nodes := wfv1.Nodes{
		"n1": {
			ID: "n1",
			Outputs: &wfv1.Outputs{Artifacts: wfv1.Artifacts{
				s3Art("no-bucket", "", "out/a.txt"),
			}},
		},
	}
	refs := extract(nodes, "fallback-bucket")
	if len(refs) != 1 || refs[0].GetS3Bucket() != "fallback-bucket" {
		t.Fatalf("expected fallback bucket, got %+v", refs)
	}
}

func TestExtractSkipsNonS3AndEmpty(t *testing.T) {
	nodes := wfv1.Nodes{
		// GCS artifact: skipped (proto models S3 only).
		"n1": {
			ID: "n1",
			Outputs: &wfv1.Outputs{Artifacts: wfv1.Artifacts{{
				Name:             "gcs-out",
				ArtifactLocation: wfv1.ArtifactLocation{GCS: &wfv1.GCSArtifact{Key: "k"}},
			}}},
		},
		// Node with no outputs: skipped.
		"n2": {ID: "n2"},
		// A parameter-only output, no artifacts: skipped.
		"n3": {ID: "n3", Outputs: &wfv1.Outputs{}},
	}
	if refs := extract(nodes, ""); len(refs) != 0 {
		t.Fatalf("expected no S3 refs, got %+v", refs)
	}
	if refs := extract(nil, ""); refs != nil {
		t.Fatalf("nil nodes should yield nil, got %+v", refs)
	}
}
