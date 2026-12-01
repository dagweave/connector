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
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// Output parameters leave the cluster, so they are bounded here: a value is cut at maxOutputValueBytes, a list stops at
// trusted to be small: a value is cut at maxOutputValueBytes, a list stops at
// maxOutputParams, and the whole report stops adding once maxOutputBytes of
// values have gone in. Workflow-level outputs go first, so a fan-out's node
// outputs never crowd out the ones a caller asked the workflow to return.
const (
	maxOutputValueBytes = 4096
	maxOutputParams     = 50
	maxOutputBytes      = 64 << 10
)

// workflowOutputs reads the workflow's own output parameters and every node's,
// from nodes rather than wf.Status.Nodes so an offloaded status is read too.
func workflowOutputs(wf *wfv1.Workflow, nodes wfv1.Nodes) ([]*connectorv1.OutputParameter, []*connectorv1.NodeOutputs) {
	budget := maxOutputBytes
	top := outputParams(wf.Status.Outputs, &budget)

	ids := make([]string, 0, len(nodes))
	for id, n := range nodes {
		if n.Outputs != nil && len(n.Outputs.Parameters) > 0 {
			ids = append(ids, id)
		}
	}
	// Map order would make the budget cut a different node on every report.
	slices.Sort(ids)
	var perNode []*connectorv1.NodeOutputs
	for _, id := range ids {
		if budget <= 0 {
			break
		}
		n := nodes[id]
		if ps := outputParams(n.Outputs, &budget); len(ps) > 0 {
			perNode = append(perNode, &connectorv1.NodeOutputs{NodeId: id, Parameters: ps})
		}
	}
	return top, perNode
}

func outputParams(out *wfv1.Outputs, budget *int) []*connectorv1.OutputParameter {
	if out == nil {
		return nil
	}
	var ps []*connectorv1.OutputParameter
	for _, p := range out.Parameters {
		if len(ps) == maxOutputParams || *budget <= 0 {
			break
		}
		// No value yet is a node that has not finished; Argo fills it in later.
		if p.Value == nil {
			continue
		}
		op := &connectorv1.OutputParameter{Name: p.Name}
		v := p.Value.String()
		if looksSecret(p.Name, v) {
			op.Redacted = true
		} else {
			op.Value, op.Truncated = capValue(v, min(maxOutputValueBytes, *budget))
		}
		*budget -= len(op.Value)
		ps = append(ps, op)
	}
	return ps
}

// capValue cuts v to at most limit bytes without splitting a UTF-8 sequence.
func capValue(v string, limit int) (string, bool) {
	if len(v) <= limit {
		return v, false
	}
	cut := limit
	for cut > 0 && !utf8.RuneStart(v[cut]) {
		cut--
	}
	return v[:cut], true
}

// secretNameParts are the words a parameter named for a credential carries.
var secretNameParts = []string{
	"password", "passwd", "secret", "token", "apikey", "api_key", "api-key",
	"credential", "private_key", "private-key", "privatekey", "access_key", "access-key",
}

// secretValue matches the shapes credentials are issued in: PEM blocks, JWTs,
// AWS, GitHub, Slack, Google and sk- style keys, and a URL with a password in it.
var secretValue = regexp.MustCompile(
	`-----BEGIN [A-Z ]*PRIVATE KEY-----` +
		`|\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*` +
		`|\b(AKIA|ASIA)[0-9A-Z]{16}\b` +
		`|\bgh[pousr]_[A-Za-z0-9]{30,}` +
		`|\bgithub_pat_[A-Za-z0-9_]{20,}` +
		`|\bxox[abposr]-[A-Za-z0-9-]{10,}` +
		`|\bAIza[0-9A-Za-z_-]{35}` +
		`|\bsk-[A-Za-z0-9_-]{20,}` +
		`|://[^/\s:@]+:[^/\s@]+@`)

// looksSecret errs towards hiding: a parameter wrongly redacted is still named,
// and the value is in the Workflow's status for anyone with cluster access.
func looksSecret(name, value string) bool {
	lower := strings.ToLower(name)
	for _, part := range secretNameParts {
		if strings.Contains(lower, part) {
			return true
		}
	}
	return secretValue.MatchString(value)
}
