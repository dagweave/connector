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
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// listKinds is the order ListResources enumerates in, and the order a cursor
// resumes in. Plain Workflows are excluded: they are run instances,
// not definitions to import. ClusterWorkflowTemplates are not in a namespace, so
// they come back with every namespace's enumeration, and only where the chart's
// clusterWorkflowTemplates feature grants list on them.
var listKinds = []string{kindWorkflowTemplate, kindCronWorkflow, kindClusterWorkflowTemplate}

// listPageItems is how many definitions one page carries, sized so one
// StatusUpdate stays small.
//
// The budget is 1 MiB of manifest per page. That is a quarter of the 4 MiB of
// manifest dagweave takes off one reply, so that clip stays a backstop and does
// not become what ends a page. It is a twenty-fourth of the 24 MiB connect-go
// read limit, over which dagweave discards the message whole and the answer is
// lost. And at 8.4 Mbit it crosses a 0.5 Mbit/s cluster uplink inside
// dagweave's 20-second list timeout, where a reply near the read limit needs
// 10 Mbit/s.
//
// The weight comes from the vendored argoproj examples, the only measured
// population of real definitions: the importable ones run 2,163 bytes at the
// mean and 6,025 at p90 once exported the way the connector exports them.
// 1 MiB / 6,025 = 174. This repo's own list fixtures export at 285 and 337
// bytes (a single container and nothing else), which is the floor of that
// distribution; sizing on them would give a page of 3,600.
//
// So a p90 page weighs 1,048,350 bytes, a mean page 376 KiB, and a page of the
// largest definition in that corpus 1.6 MiB. Every item would have to reach
// 24 KiB, 2.6x the largest one there is, before a page hit dagweave's clip.
const listPageItems = 174

// listCursorVersion is stamped on every cursor this build issues. A connector
// that changes what a cursor carries bumps it and refuses the old shape, which
// costs a restart; reading an old shape as a new meaning costs a wrong answer.
const listCursorVersion = 1

// fingerprintLen is how much of a digest a fingerprint keeps. These catch a
// cursor arriving somewhere it does not belong, not an attacker: dagweave could
// forge one at any length, and 48 bits is far more than an accident needs.
const fingerprintLen = 12

// listCursor is the decoded form of the opaque string ListResources hands back
// and takes again. Kubernetes' own continue token cannot be the whole cursor:
// the enumeration walks listKinds in order and a token says nothing about which
// kind it came from. The field names are short because they are wire bytes;
// nothing outside this package reads them.
type listCursor struct {
	// Format version; see listCursorVersion.
	V int `json:"v"`
	// The kind to resume, by name, so a decoded cursor reads as itself.
	K string `json:"k"`
	// The Kubernetes continue token for that kind; empty starts it.
	C string `json:"c"`
	// Which target issued this; see targetFingerprint.
	T string `json:"t"`
	// Which kind list issued this; see kindsFingerprint.
	KF string `json:"kf"`
}

// encodeListCursor renders a cursor as the opaque string dagweave carries.
// base64url without padding survives a proto string, a URL and a log line.
func encodeListCursor(c listCursor) (string, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return "", fmt.Errorf("executor: encode page cursor: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// resumeAt turns a caller's cursor into the index in listKinds to resume from
// and the continue token to resume that kind with; an empty cursor is the first
// page. Anything that does not belong to this enumeration is refused, and the
// refusal reaches dagweave as list_result.error, so it starts again from an
// empty cursor and gets a complete answer instead of keeping a wrong one.
//
// Two of the refusals matter most. A continue token is scoped to one
// namespace on one apiserver, so replayed against another target it reads from
// wherever it lands, which gives a wrong answer instead of a failure; this is
// caught before any List runs. And an upgrade can change which kinds are
// enumerated and in what order, leaving a cursor that names a position in the
// old list. It would still resume, because the name resolves, but a kind
// inserted ahead of that position would be skipped silently.
func resumeAt(target *connectorv1.ResourceTarget, cursor string) (int, string, error) {
	if cursor == "" {
		return 0, "", nil
	}

	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return 0, "", fmt.Errorf("executor: page cursor is not one this connector issued (bad encoding)")
	}
	var c listCursor
	if err := json.Unmarshal(raw, &c); err != nil {
		return 0, "", fmt.Errorf("executor: page cursor is not one this connector issued (bad contents)")
	}
	if c.V != listCursorVersion {
		return 0, "", fmt.Errorf("executor: page cursor is version %d and this connector issues version %d; "+
			"restart the enumeration from an empty cursor", c.V, listCursorVersion)
	}
	if c.T != targetFingerprint(target) {
		return 0, "", fmt.Errorf("executor: page cursor was issued for a different target than %q; "+
			"restart the enumeration from an empty cursor", target.GetNamespace())
	}
	if c.KF != kindsFingerprint() {
		return 0, "", fmt.Errorf("executor: the connector's resource kinds changed since this page cursor was issued; " +
			"restart the enumeration from an empty cursor")
	}

	i := slices.Index(listKinds, c.K)
	if i < 0 {
		return 0, "", fmt.Errorf("executor: page cursor names kind %q, which this connector does not enumerate", c.K)
	}
	return i, c.C, nil
}

// targetFingerprint identifies the cluster/namespace an enumeration belongs to.
// A digest keeps the cursor a fixed-size blob and leaves nothing downstream
// tempted to parse a namespace back out of it.
func targetFingerprint(target *connectorv1.ResourceTarget) string {
	return fingerprint(target.GetArgoInstanceId(), target.GetNamespace())
}

// kindsFingerprint identifies the kind list a cursor was issued against, so a
// build enumerating a different set refuses cursors from the old one.
func kindsFingerprint() string {
	return fingerprint(listKinds...)
}

// fingerprint digests parts, NUL-separated so ("a","bc") and ("ab","c") differ.
func fingerprint(parts ...string) string {
	h := sha256.New()
	_, _ = h.Write([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(h.Sum(nil))[:fingerprintLen]
}
