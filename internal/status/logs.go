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
	"path"
	"slices"
	"strings"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/features"
)

// logsEnabled reports whether the connection has the logs feature switched on.
func logsEnabled(conn *connectorv1alpha1.ArgoConnection) bool {
	return features.FromToggles(conn.Spec.Features).Enabled(features.Logs)
}

// workflowLogs builds one LogRef per node pointing at where the log-collection
// DaemonSet (feature "logs") ships that node's pod logs.
//
// It mirrors the artifacts path: refs surface so dagweave learns each node's
// logs exist, and a fetchable location is attached only when it can be derived.
// Returns nil unless the logs feature is on for this connection and spec.logSink
// is configured, so status updates carry no LogRefs otherwise.
//
// Location convention (s3 sink): s3://<bucket>/<keyPrefix>/<namespace>/<workflow>/<nodeId>.
// This mirrors the workflow/namespace/node fields Vector's remap promotes from
// kubernetes_logs (see charts/connector vector-config.yaml). It is a stable
// pointer under the sink's keyPrefix, not the exact object key: Vector's aws_s3
// sink appends its own time-partition and object id, so the ref addresses the
// node's log location rather than a single object. Non-s3 sinks (console/loki/
// http) have no per-node object convention today, so their refs carry a node id
// but an empty location.
func workflowLogs(conn *connectorv1alpha1.ArgoConnection, wf *wfv1.Workflow, nodes wfv1.Nodes) []*connectorv1.LogRef {
	if !logsEnabled(conn) || conn.Spec.LogSink == nil || len(nodes) == 0 {
		return nil
	}

	ids := make([]string, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	out := make([]*connectorv1.LogRef, 0, len(ids))
	for _, id := range ids {
		out = append(out, &connectorv1.LogRef{
			NodeId:   nodes[id].ID,
			Location: logLocation(conn.Spec.LogSink, wf.Namespace, wf.Name, nodes[id].ID),
		})
	}
	return out
}

// logLocation renders the sink-specific fetch location for one node's logs, or
// "" when the sink type has no per-node addressing convention.
func logLocation(sink *connectorv1alpha1.LogSink, namespace, workflow, nodeID string) string {
	if sink.Type == connectorv1alpha1.LogSinkS3 && sink.S3 != nil {
		prefix := strings.Trim(sink.S3.KeyPrefix, "/")
		key := path.Join(prefix, namespace, workflow, nodeID)
		return "s3://" + sink.S3.Bucket + "/" + key
	}
	return ""
}
