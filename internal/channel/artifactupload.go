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

package channel

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/artifacts"
	"github.com/dagweave/connector/internal/features"
)

// reportUploadRunArtifact puts one attached file into the user's object store
// and acks it correlated by command_id. dagweave blocks the dispatch on this ack:
// the key it carries is the location the workflow's artifact argument is missing.
//
// Four gates stand in front of the store and all four belong to the operator: an
// Uploads seam wired at all, a connection serving this target, its
// artifactUploads toggle, and an artifactRepoRef Secret to read credentials from.
// Each refusal names the value that fixes it, because every one of them is
// something the operator has to set, not a bug to report.
func (r *Runner) reportUploadRunArtifact(
	ctx context.Context, cmd *connectorv1.Command, m *connectorv1.UploadRunArtifact, sink StatusSink,
) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.UploadRunArtifactResult{}

	obj, err := r.uploadRunArtifact(ctx, cmd.GetCommandId(), m)
	if err != nil {
		log.Error(err, "upload run artifact failed", "commandID", cmd.GetCommandId(),
			"namespace", m.GetTarget().GetNamespace())
		result.Error = err.Error()
	} else {
		result.Ok = true
		result.Bucket = obj.Bucket
		result.Key = obj.Key
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), UploadRunArtifactResult: result})
}

// uploadRunArtifact runs the gates, reads the operator's credentials and writes
// the object. It returns where the bytes landed, and only ever after the store
// has taken the whole object.
func (r *Runner) uploadRunArtifact(
	ctx context.Context, commandID string, m *connectorv1.UploadRunArtifact,
) (artifacts.Object, error) {
	if r.Uploads == nil {
		return artifacts.Object{}, fmt.Errorf("artifact uploads are not enabled on this connector")
	}
	conn, err := r.Executor.ResolveConnection(ctx, m.GetTarget())
	if err != nil {
		return artifacts.Object{}, fmt.Errorf("artifact uploads: %w", err)
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.ArtifactUploads) {
		return artifacts.Object{}, fmt.Errorf(
			"artifact uploads: the artifactUploads feature is off for argo instance %q; a file cannot be written to "+
				"your object store until an operator turns it on", conn.Spec.ArgoInstanceID)
	}
	ref := conn.Spec.ArtifactRepoRef
	if ref == nil {
		return artifacts.Object{}, fmt.Errorf(
			"artifact uploads: argo instance %q has no artifactRepoRef, so there is no store to write to",
			conn.Spec.ArgoInstanceID)
	}

	var secret corev1.Secret
	// Uncached, or naming one Secret would start an informer over every Secret in reach.
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &secret); err != nil {
		return artifacts.Object{}, fmt.Errorf("artifact uploads: read %s/%s: %w", ref.Namespace, ref.Name, err)
	}
	cfg, err := artifacts.ConfigFromSecret(secret.Data)
	if err != nil {
		return artifacts.Object{}, fmt.Errorf("artifact uploads: %w", err)
	}

	return r.Uploads.Upload(ctx, ref.Namespace+"/"+ref.Name, cfg, artifacts.Request{
		Namespace: m.GetTarget().GetNamespace(),
		CommandID: commandID,
		Filename:  m.GetFilename(),
		Content:   m.GetContent(),
	})
}
