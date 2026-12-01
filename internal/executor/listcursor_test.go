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
	"context"
	"encoding/base64"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/features"
)

// cursorTarget is the target every case in this file enumerates.
func cursorTarget() *connectorv1.ResourceTarget {
	return &connectorv1.ResourceTarget{Namespace: "argo", ArgoInstanceId: "argo-a"}
}

// liveCursor mints the cursor this build would hand back partway through kind.
func liveCursor(t *testing.T, kind, cont string) string {
	t.Helper()
	c, err := encodeListCursor(listCursor{
		V: listCursorVersion, K: kind, C: cont,
		T: targetFingerprint(cursorTarget()), KF: kindsFingerprint(),
	})
	if err != nil {
		t.Fatalf("encode cursor: %v", err)
	}
	return c
}

// TestListResourcesRefusesACursorItDidNotIssue covers the shapes that reach the
// connector as bytes rather than as a cursor: a client's own invention, a
// truncated one, and one from a build that encoded something else.
func TestListResourcesRefusesACursorItDidNotIssue(t *testing.T) {
	e, _ := newExecutor(t, features.Set{features.Status: true})

	cases := []struct {
		name   string
		cursor string
	}{
		{"not base64 at all", "not-a-cursor!!"},
		{"base64 of something that is not a cursor", base64.RawURLEncoding.EncodeToString([]byte("hello"))},
		{"a cursor from a future format version", func() string {
			c, err := encodeListCursor(listCursor{
				V: listCursorVersion + 1, K: kindWorkflowTemplate,
				T: targetFingerprint(cursorTarget()), KF: kindsFingerprint(),
			})
			if err != nil {
				t.Fatalf("encode cursor: %v", err)
			}
			return c
		}()},
		{"a cursor naming a kind this build does not enumerate", func() string {
			c, err := encodeListCursor(listCursor{
				V: listCursorVersion, K: "Workflow",
				T: targetFingerprint(cursorTarget()), KF: kindsFingerprint(),
			})
			if err != nil {
				t.Fatalf("encode cursor: %v", err)
			}
			return c
		}()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			items, next, err := e.ListResources(context.Background(), cursorTarget(), tc.cursor)
			if err == nil {
				t.Fatalf("the cursor was answered with %d items and next %q instead of refused", len(items), next)
			}
		})
	}
}

// TestListResourcesRefusesACursorFromAnotherKindList is the connector-upgrade
// case: a cursor outlives the build that issued it and names a position in a
// kind list that has since changed. Resuming it would enumerate whatever now
// sits at that position and skip anything inserted ahead of it, in silence.
func TestListResourcesRefusesACursorFromAnotherKindList(t *testing.T) {
	e, _ := newExecutor(t, features.Set{features.Status: true})
	cursor := liveCursor(t, kindWorkflowTemplate, "some-continue-token")

	was := listKinds
	t.Cleanup(func() { listKinds = was })
	listKinds = []string{kindClusterWorkflowTemplate, kindWorkflowTemplate, kindCronWorkflow}

	_, _, err := e.ListResources(context.Background(), cursorTarget(), cursor)
	if err == nil {
		t.Fatal("a cursor issued against a different kind list was resumed instead of refused")
	}
	if !strings.Contains(err.Error(), "kinds changed") {
		t.Errorf("the refusal %q does not say the kind list moved, which is what the operator has to know", err)
	}
}

// TestListResourcesRefusesACursorFromAnotherTarget pins the guard without a live
// continue token, so it still holds if the paging suite's apiserver is not run.
func TestListResourcesRefusesACursorFromAnotherTarget(t *testing.T) {
	e, _ := newExecutor(t, features.Set{features.Status: true})
	cursor := liveCursor(t, kindWorkflowTemplate, "some-continue-token")

	other := &connectorv1.ResourceTarget{Namespace: "other-ns", ArgoInstanceId: "argo-a"}
	_, _, err := e.ListResources(context.Background(), other, cursor)
	if err == nil {
		t.Fatal("a cursor issued for another namespace was resumed against this one")
	}
	if !strings.Contains(err.Error(), "other-ns") {
		t.Errorf("the refusal %q does not name the target it was asked about", err)
	}
}

// TestListResourcesRefusesAnExpiredContinueToken is the 410 the apiserver
// answers once it has compacted the snapshot a cursor is reading. It offers a
// token that resumes from a newer one, and taking that offer would let a
// definition be listed twice or not at all across the seam. So the connector
// refuses and says to restart, which is the only answer that stays complete.
func TestListResourcesRefusesAnExpiredContinueToken(t *testing.T) {
	conn := argoConn("argo-a", "argo-a", nil, connectorv1alpha1.FeatureToggles{Status: true})
	expired := apierrors.NewResourceExpired("continue parameter is too old to display a consistent list result")
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(conn).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				// The resolver's own ArgoConnection read has to still work.
				if _, ok := list.(*unstructured.UnstructuredList); !ok {
					return cl.List(ctx, list, opts...)
				}
				return expired
			},
		}).
		Build()
	e := New(c, NewClientResolver(c))

	_, _, err := e.ListResources(context.Background(), cursorTarget(),
		liveCursor(t, kindWorkflowTemplate, "stale-continue-token"))
	if err == nil {
		t.Fatal("an expired continue token was answered instead of refused")
	}
	if !strings.Contains(err.Error(), "restart the enumeration") {
		t.Errorf("the refusal %q does not tell the caller to start again, which is the only way back to a whole answer", err)
	}
}
