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
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/artifacts"
	"github.com/dagweave/connector/internal/features"
)

// reportRenewArtifactLink signs a fresh download URL for one object and answers
// with it, correlated by command_id. It takes the same gates as the read: a
// Renews seam wired at all, a connection serving this target, its artifacts
// toggle and an artifactRepoRef. Signing touches the store not at all.
func (r *Runner) reportRenewArtifactLink(
	ctx context.Context, cmd *connectorv1.Command, m *connectorv1.RenewArtifactLink, sink StatusSink,
) {
	log := logf.FromContext(ctx).WithName("channel")
	result := &connectorv1.RenewArtifactLinkResult{}

	url, expires, err := r.renewArtifactLink(ctx, m)
	if err != nil {
		log.Error(err, "renew artifact link failed", "commandID", cmd.GetCommandId(),
			"namespace", m.GetTarget().GetNamespace(), "bucket", m.GetS3Bucket(), "key", m.GetS3Key())
		result.Error = artifacts.PublicMessage(err)
	} else {
		result.Ok = true
		result.Url = url
		result.ExpiresAtUnix = expires.Unix()
	}
	sink.Send(&connectorv1.StatusUpdate{CommandId: cmd.GetCommandId(), RenewArtifactLinkResult: result})
}

func (r *Runner) renewArtifactLink(ctx context.Context, m *connectorv1.RenewArtifactLink) (string, time.Time, error) {
	if r.Renews == nil {
		return "", time.Time{}, artifacts.Refuse("artifact links are not enabled on this connector")
	}
	conn, err := r.Executor.ResolveConnection(ctx, m.GetTarget())
	if err != nil {
		return "", time.Time{}, artifacts.Refuse("artifact links: %v", err)
	}
	if !features.FromToggles(conn.Spec.Features).Enabled(features.Artifacts) {
		return "", time.Time{}, artifacts.Refuse(
			"artifact links: the artifacts feature is off for argo instance %q; a link cannot be signed "+
				"until an operator turns it on", conn.Spec.ArgoInstanceID)
	}
	ref := conn.Spec.ArtifactRepoRef
	if ref == nil {
		return "", time.Time{}, artifacts.Refuse(
			"artifact links: argo instance %q has no artifactRepoRef, so there is no store to sign for",
			conn.Spec.ArgoInstanceID)
	}

	var secret corev1.Secret
	// Uncached, for the reason the upload path is.
	if err := r.Reader.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &secret); err != nil {
		return "", time.Time{}, artifacts.Refuse("artifact links: read %s/%s: %v", ref.Namespace, ref.Name, err)
	}
	cfg, err := artifacts.ConfigFromSecret(secret.Data)
	if err != nil {
		return "", time.Time{}, artifacts.Refuse("artifact links: %v", err)
	}
	return r.Renews.Renew(ctx, ref.Namespace+"/"+ref.Name, cfg, m.GetS3Bucket(), m.GetS3Key())
}
