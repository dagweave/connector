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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/artifacts"
	"github.com/dagweave/connector/internal/features"
)

// reportFetchArtifact reads one artifact out of the user's object store and
// answers with the bytes, correlated by command_id. dagweave serves them from
// its own artifact origin under a Content-Type and a CSP it chose, which is the
// only reason the bytes come this way instead of the browser fetching a
// presigned URL: neither header can be signed into one.
//
// The gates are the upload path's, minus the ones only a write needs: a Fetches
// seam wired at all, a connection serving this target, and its artifacts toggle.
// Each refusal names the value that fixes it. What comes out of the store is
// flattened instead, and log.Error below is where that detail stays.
func (r *Runner) reportFetchArtifact(
	ctx context.Context, cmd *connectorv1.Command, m *connectorv1.FetchArtifact, sink StatusSink,
) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.FetchArtifactResult{}

	content, err := r.fetchArtifact(ctx, m)
	if err != nil {
		log.Error(err, "fetch artifact failed", "commandID", cmd.GetCommandId(),
			"namespace", m.GetTarget().GetNamespace(), "bucket", m.GetS3Bucket(), "key", m.GetS3Key())
		result.Error = artifacts.PublicMessage(err)
	} else {
		result.Ok = true
		result.Content = content
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), FetchArtifactResult: result})
}

// fetchArtifact runs the gates, reads the operator's credentials and returns the
// object. Everything it refuses itself is safe to relay in full; everything it
// gets back from the store is not, and PublicMessage draws that line.
func (r *Runner) fetchArtifact(ctx context.Context, m *connectorv1.FetchArtifact) ([]byte, error) {
	if r.Fetches == nil {
		return nil, artifacts.Refuse("artifact reads are not enabled on this connector")
	}
	conn, err := r.Executor.ResolveConnection(ctx, m.GetTarget())
	if err != nil {
		return nil, artifacts.Refuse("artifact reads: %v", err)
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.Artifacts) {
		return nil, artifacts.Refuse(
			"artifact reads: the artifacts feature is off for argo instance %q; an artifact cannot be opened "+
				"until an operator turns it on", conn.Spec.ArgoInstanceID)
	}
	ref := conn.Spec.ArtifactRepoRef
	if ref == nil {
		return nil, artifacts.Refuse(
			"artifact reads: argo instance %q has no artifactRepoRef, so there is no store to read from",
			conn.Spec.ArgoInstanceID)
	}

	var secret corev1.Secret
	// Uncached, for the reason the upload path is: naming one Secret would start an informer over every Secret in reach.
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &secret); err != nil {
		return nil, artifacts.Refuse("artifact reads: read %s/%s: %v", ref.Namespace, ref.Name, err)
	}
	cfg, err := artifacts.ConfigFromSecret(secret.Data)
	if err != nil {
		return nil, artifacts.Refuse("artifact reads: %v", err)
	}

	// Clamped while it is still unsigned: past int64 the narrowing would land negative, which is not a smaller number.
	maxBytes := min(m.GetMaxBytes(), artifacts.MaxFetchBytes)

	return r.Fetches.Fetch(ctx, ref.Namespace+"/"+ref.Name, cfg, artifacts.FetchRequest{
		Bucket: m.GetS3Bucket(),
		Key:    m.GetS3Key(),
		//nolint:gosec // G115: the min above puts this under MaxFetchBytes, so it cannot overflow
		MaxBytes: int64(maxBytes),
	})
}
