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
	"strings"
	"testing"

	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/selflog"
)

// fakeTail records the line count asked for so the caps can be checked.
type fakeTail struct {
	lines     []string
	truncated bool
	gotN      int
}

func (f *fakeTail) Tail(n int) ([]string, bool) {
	f.gotN = n
	return f.lines, f.truncated
}

func logsCommand(tail uint32) *connectorv1.Command {
	return &connectorv1.Command{
		CommandId: "cmd-logs",
		Payload: &connectorv1.Command_GetConnectorLogs{
			GetConnectorLogs: &connectorv1.GetConnectorLogs{TailLines: tail},
		},
	}
}

func TestReportConnectorLogsRepliesWithTheTail(t *testing.T) {
	tail := &fakeTail{lines: []string{"one", "two"}, truncated: true}
	r := &Runner{Logs: tail, PodName: "connector-0"}
	sink := &captureSink{}

	r.reportConnectorLogs(logsCommand(50), logsCommand(50).GetGetConnectorLogs(), sink)

	if len(sink.updates) != 1 {
		t.Fatalf("sent %d updates, want 1", len(sink.updates))
	}
	u := sink.updates[0]
	if u.GetCommandId() != "cmd-logs" {
		t.Fatalf("command id = %q, want cmd-logs", u.GetCommandId())
	}
	res := u.GetConnectorLogsResult()
	if res == nil {
		t.Fatal("reply carried no connector_logs_result")
	}
	if strings.Join(res.GetLines(), ",") != "one,two" {
		t.Fatalf("lines = %q, want [one two]", res.GetLines())
	}
	if !res.GetTruncated() {
		t.Fatal("truncated was dropped on the way out")
	}
	if res.GetPodName() != "connector-0" {
		t.Fatalf("pod name = %q, want connector-0", res.GetPodName())
	}
	if res.GetError() != "" {
		t.Fatalf("error = %q, want none", res.GetError())
	}
	if tail.gotN != 50 {
		t.Fatalf("asked the buffer for %d lines, want 50", tail.gotN)
	}
}

// A request naming no count gets the default, and an oversized one gets clamped,
// so no caller can pull an unbounded transfer across the perimeter.
func TestReportConnectorLogsBoundsTheRequest(t *testing.T) {
	for _, tc := range []struct {
		name string
		ask  uint32
		want int
	}{
		{"zero means default", 0, defaultLogTailLines},
		{"oversized is clamped", maxLogTailLines * 10, maxLogTailLines},
		{"in range is honoured", 7, 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tail := &fakeTail{}
			r := &Runner{Logs: tail}
			cmd := logsCommand(tc.ask)
			r.reportConnectorLogs(cmd, cmd.GetGetConnectorLogs(), &captureSink{})
			if tail.gotN != tc.want {
				t.Fatalf("asked for %d lines, want %d", tail.gotN, tc.want)
			}
		})
	}
}

// An unwired tail is an error result, not a dropped command: dagweave is blocked
// on a reply and would otherwise wait out its whole timeout.
func TestReportConnectorLogsWithoutATailStillReplies(t *testing.T) {
	r := &Runner{}
	sink := &captureSink{}
	cmd := logsCommand(0)

	r.reportConnectorLogs(cmd, cmd.GetGetConnectorLogs(), sink)

	if len(sink.updates) != 1 {
		t.Fatalf("sent %d updates, want 1", len(sink.updates))
	}
	res := sink.updates[0].GetConnectorLogsResult()
	if res.GetError() == "" {
		t.Fatal("an unwired tail must say so in the result error")
	}
	if len(res.GetLines()) != 0 {
		t.Fatalf("lines = %q, want none alongside an error", res.GetLines())
	}
}

// What the connector logged is what dagweave gets.
func TestReportConnectorLogsOverARealBuffer(t *testing.T) {
	buf := selflog.New(10, 0)
	_, _ = buf.Write([]byte("reconciling ArgoConnection\nsubmit refused: forbidden\n"))
	r := &Runner{Logs: buf, PodName: "connector-1"}
	sink := &captureSink{}
	cmd := logsCommand(0)

	r.reportConnectorLogs(cmd, cmd.GetGetConnectorLogs(), sink)

	got := strings.Join(sink.updates[0].GetConnectorLogsResult().GetLines(), "|")
	if got != "reconciling ArgoConnection|submit refused: forbidden" {
		t.Fatalf("lines = %q, want the two lines written to the buffer", got)
	}
}
