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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
)

// recordingUpdater is a test SelfUpdater that records whether and how it was
// called, so the channel-level gates can be asserted without a real Deployment.
type recordingUpdater struct {
	called  bool
	version string
	changed bool
	err     error
}

func (r *recordingUpdater) ApplyVersion(_ context.Context, v string) (bool, error) {
	r.called = true
	r.version = v
	return r.changed, r.err
}

func runnerWithConfig(t *testing.T, enabled bool, updater SelfUpdater) *Runner {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := connectorv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("connector scheme: %v", err)
	}
	cfg := &connectorv1alpha1.ConnectorConfig{
		ObjectMeta: metav1.ObjectMeta{Name: "cluster"},
		Spec: connectorv1alpha1.ConnectorConfigSpec{
			DagweaveEndpoint: "https://example.test",
			SelfUpdate:       connectorv1alpha1.SelfUpdateSpec{Enabled: enabled},
		},
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cfg).Build()
	return &Runner{Client: c, SelfUpdater: updater}
}

// TestHandleDirectives_EnabledApplies proves that when ConnectorConfig enables
// self-update and a version is requested, the SelfUpdater is invoked with it.
func TestHandleDirectives_EnabledApplies(t *testing.T) {
	up := &recordingUpdater{changed: true}
	r := runnerWithConfig(t, true, up)

	r.handleDirectives(context.Background(), &connectorv1.Directives{RequestedUpdateVersion: "v2.0.0"})

	if !up.called {
		t.Fatal("SelfUpdater was not called with selfUpdate enabled")
	}
	if up.version != "v2.0.0" {
		t.Fatalf("SelfUpdater called with %q, want v2.0.0", up.version)
	}
}

// TestHandleDirectives_DisabledNoOp proves the ConnectorConfig gate: with
// selfUpdate disabled, an update directive is ignored.
func TestHandleDirectives_DisabledNoOp(t *testing.T) {
	up := &recordingUpdater{}
	r := runnerWithConfig(t, false, up)

	r.handleDirectives(context.Background(), &connectorv1.Directives{RequestedUpdateVersion: "v2.0.0"})

	if up.called {
		t.Fatal("SelfUpdater was called despite selfUpdate being disabled")
	}
}

// TestHandleDirectives_EmptyVersionNoOp proves a heartbeat with no requested
// version never touches the updater (and never reads config).
func TestHandleDirectives_EmptyVersionNoOp(t *testing.T) {
	up := &recordingUpdater{}
	r := runnerWithConfig(t, true, up)

	r.handleDirectives(context.Background(), &connectorv1.Directives{})
	// A nil Directives (no directives block at all) must also be safe.
	r.handleDirectives(context.Background(), nil)

	if up.called {
		t.Fatal("SelfUpdater was called for an empty update directive")
	}
}

// TestHandleDirectives_NilUpdaterNoOp proves that when self-update is not
// configured (no Deployment identity), a directive is ignored without a panic.
func TestHandleDirectives_NilUpdaterNoOp(t *testing.T) {
	r := runnerWithConfig(t, true, nil)
	// Must not panic and must not attempt anything.
	r.handleDirectives(context.Background(), &connectorv1.Directives{RequestedUpdateVersion: "v2.0.0"})
}
