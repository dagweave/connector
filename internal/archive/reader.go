package archive

import (
	"context"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/status"
)

// Reader adapts a Client to the channel's ArchiveReader.
type Reader struct{ Client *Client }

// ListArchived reads the archive and maps each workflow onto a StatusUpdate. The
// Argo instance id is left for the caller, which knows the serving connection.
func (r Reader) ListArchived(ctx context.Context, namespace, prefix string, limit int) ([]*connectorv1.StatusUpdate, error) {
	wfs, err := r.Client.List(ctx, namespace, prefix, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*connectorv1.StatusUpdate, 0, len(wfs))
	for _, wf := range wfs {
		out = append(out, status.ArchivedStatusUpdate(wf, ""))
	}
	return out, nil
}
