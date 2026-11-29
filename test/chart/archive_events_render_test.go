/*
Copyright 2026 dagweave.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package chart

import (
	"slices"
	"strings"
	"testing"
)

func eventVerbs(t *testing.T, sets ...string) ([]string, bool) {
	t.Helper()
	for _, r := range render(t, sets...) {
		for _, rule := range r.Rules {
			// Leader election has its own events rule that only writes.
			core := slices.Contains(rule.APIGroups, "")
			if core && slices.Contains(rule.Resources, "events") && slices.Contains(rule.Verbs, "list") {
				return rule.Verbs, true
			}
		}
	}
	return nil, false
}

// The events panel reads Events through the status feature's grant, so the grant
// follows that feature and carries nothing beyond get and list.
func TestEventsGrantFollowsTheStatusFeature(t *testing.T) {
	verbs, found := eventVerbs(t, "--set", "features.status=true")
	if !found {
		t.Fatal("features.status=true renders no events rule, so the pod events panel is refused by the API server")
	}
	if !slices.Equal(verbs, []string{"get", "list"}) {
		t.Errorf("events verbs = %v, want exactly get and list", verbs)
	}
	if _, found := eventVerbs(t, "--set", "features.status=false"); found {
		t.Error("features.status=false still renders an events rule")
	}
}

// Opting in to the archive adds an env var, and a CA and a token ride Secrets.
func TestArgoServerSettingsReachTheConnector(t *testing.T) {
	out := renderRaw(t, "--set", "argoServer.url=https://argo-server.argo.svc:2746",
		"--set", "argoServer.caSecret.name=argo-ca", "--set", "argoServer.tokenSecret.name=argo-token")
	for _, want := range []string{
		"name: ARGO_SERVER_URL",
		"https://argo-server.argo.svc:2746",
		"name: ARGO_SERVER_CA_FILE",
		"mountPath: /etc/argo-server-ca",
		"secretName: argo-ca",
		"name: ARGO_SERVER_TOKEN",
		"name: argo-token",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("a chart given an argo-server does not render %q", want)
		}
	}
}

func TestNoArgoServerMeansNoTraceOfOne(t *testing.T) {
	out := renderRaw(t)
	for _, unwanted := range []string{"ARGO_SERVER_", "argo-server-ca"} {
		if strings.Contains(out, unwanted) {
			t.Errorf("a default install renders %q, which nobody asked for", unwanted)
		}
	}
}

func TestArgoServerURLMustBeHTTP(t *testing.T) {
	if renderErr(t, "--set", "argoServer.url=argo-server:2746") == "" {
		t.Error("a bare host is accepted as the argo-server URL")
	}
}
