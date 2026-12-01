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

package archive

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestListReadsEachWorkflowWholeWithTheBearer(t *testing.T) {
	var gotAuth, gotQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		switch r.URL.Path {
		case "/api/v1/archived-workflows":
			gotQuery = r.URL.RawQuery
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"uid":"u1","name":"wf-1","namespace":"argo"}},{"metadata":{"name":"no-uid"}}]}`))
		case "/api/v1/archived-workflows/u1":
			_, _ = w.Write([]byte(`{"metadata":{"uid":"u1","name":"wf-1","namespace":"argo"},"status":{"phase":"Failed","nodes":{"n1":{"id":"n1","phase":"Failed"}}}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c, err := New(srv.URL+"/", "", " tok ")
	if err != nil {
		t.Fatal(err)
	}
	wfs, err := c.List(context.Background(), "argo", "wf-", 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(wfs) != 1 || len(wfs[0].Status.Nodes) != 1 {
		t.Fatalf("workflows = %v, want the one with a uid, nodes included", wfs)
	}
	if gotAuth != "Bearer tok" {
		t.Errorf("Authorization = %q", gotAuth)
	}
	for _, want := range []string{"namespace=argo", "namePrefix=wf-", "listOptions.limit=7"} {
		if !strings.Contains(gotQuery, want) {
			t.Errorf("query %q lacks %q", gotQuery, want)
		}
	}
}

func TestListReportsArgoServerFailures(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) }))
	defer srv.Close()
	c, _ := New(srv.URL, "", "")
	if _, err := c.List(context.Background(), "", "", 1); err == nil {
		t.Error("a 403 from argo-server produced no error")
	}
}

func TestNewRefusesANonHTTPURL(t *testing.T) {
	if _, err := New("argo-server:2746", "", ""); err == nil {
		t.Error("a bare host was accepted")
	}
}
