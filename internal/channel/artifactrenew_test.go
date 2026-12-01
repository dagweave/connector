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
	"strings"
	"testing"
	"time"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/artifacts"
)

// spyRenewer stands in for the signer, so a gate that holds shows as a signature that never happened.
type spyRenewer struct {
	calls       int
	bucket, key string
	cfg         artifacts.Config
	url         string
	err         error
}

func (s *spyRenewer) Renew(_ context.Context, _ string, cfg artifacts.Config, bucket, key string) (string, time.Time, error) {
	s.calls++
	s.cfg, s.bucket, s.key = cfg, bucket, key
	return s.url, time.Unix(1_900_000_000, 0), s.err
}

func renewCommand() (*connectorv1.Command, *connectorv1.RenewArtifactLink) {
	m := &connectorv1.RenewArtifactLink{
		Target:   &connectorv1.ResourceTarget{Namespace: fetchNS, ArgoInstanceId: testInstance},
		S3Bucket: "reports",
		S3Key:    "runs/1/report.html",
	}
	return &connectorv1.Command{CommandId: "cmd-renew-1", Payload: &connectorv1.Command_RenewArtifactLink{RenewArtifactLink: m}}, m
}

func renewResult(t *testing.T, sink *captureSink) *connectorv1.RenewArtifactLinkResult {
	t.Helper()
	if len(sink.updates) != 1 {
		t.Fatalf("sent %d status updates, want exactly one result", len(sink.updates))
	}
	res := sink.updates[0].GetRenewArtifactLinkResult()
	if res == nil {
		t.Fatal("the update carries no renew_artifact_link_result")
	}
	return res
}

func TestRenewArtifactLinkAnswersWithAFreshURL(t *testing.T) {
	r, _ := runnerWithFetches(t, true, true)
	spy := &spyRenewer{url: "https://store.example/reports/runs/1/report.html?X-Amz-Signature=abc"}
	r.Renews = spy
	sink := &captureSink{}
	cmd, m := renewCommand()

	r.reportRenewArtifactLink(context.Background(), cmd, m, sink)

	res := renewResult(t, sink)
	if !res.GetOk() || res.GetUrl() != spy.url || res.GetExpiresAtUnix() != 1_900_000_000 {
		t.Fatalf("result = %+v", res)
	}
	if sink.updates[0].GetCommandId() != cmd.GetCommandId() {
		t.Errorf("correlated to %q, want %q", sink.updates[0].GetCommandId(), cmd.GetCommandId())
	}
	if spy.bucket != "reports" || spy.key != "runs/1/report.html" || spy.cfg.Endpoint != "s3.internal.corp:9000" {
		t.Errorf("signer asked for %q %q with endpoint %q", spy.bucket, spy.key, spy.cfg.Endpoint)
	}
}

func TestRenewArtifactLinkIsRefusedWithTheGateClosed(t *testing.T) {
	for name, tc := range map[string]struct {
		enabled, repoRef, wired bool
		want                    string
	}{
		"feature off":      {false, true, true, "artifacts feature is off"},
		"no artifact repo": {true, false, true, "artifactRepoRef"},
		"no signer wired":  {true, true, false, "not enabled"},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := runnerWithFetches(t, tc.enabled, tc.repoRef)
			spy := &spyRenewer{url: "https://x"}
			if tc.wired {
				r.Renews = spy
			}
			sink := &captureSink{}
			cmd, m := renewCommand()

			r.reportRenewArtifactLink(context.Background(), cmd, m, sink)

			res := renewResult(t, sink)
			if res.GetOk() || res.GetUrl() != "" {
				t.Fatal("a link was signed with the gate closed")
			}
			if spy.calls != 0 {
				t.Errorf("signed %d times with the gate closed", spy.calls)
			}
			if !strings.Contains(res.GetError(), tc.want) {
				t.Errorf("refusal %q does not contain %q", res.GetError(), tc.want)
			}
		})
	}
}

func TestRenewArtifactLinkFlattensAStoreError(t *testing.T) {
	r, _ := runnerWithFetches(t, true, true)
	r.Renews = &spyRenewer{err: context.DeadlineExceeded}
	sink := &captureSink{}
	cmd, m := renewCommand()

	r.reportRenewArtifactLink(context.Background(), cmd, m, sink)

	res := renewResult(t, sink)
	if res.GetOk() || strings.Contains(res.GetError(), "deadline") {
		t.Errorf("result = %+v, want a flattened failure", res)
	}
}
