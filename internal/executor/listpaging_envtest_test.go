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
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
)

// The namespaces this suite seeds. The controller-runtime fake client ignores
// Limit and Continue entirely, answering every page with the whole namespace, so
// it would call this code correct whatever it did; paging can only be tested
// against a real apiserver, and only with more definitions than fit in a page.
const (
	// pagingBigNS holds more WorkflowTemplates than two pages and enough
	// CronWorkflows that the kind boundary lands inside a page, not on its edge.
	pagingBigNS = "paging-big"
	pagingBigWT = 2*listPageItems + 1
	pagingBigCW = listPageItems + 1
	pagingPages = 4

	// pagingEdgeNS holds exactly one page of WorkflowTemplates, so the kind
	// boundary falls on a page boundary: the last page of one kind, then the
	// first page of the next.
	pagingEdgeNS = "paging-edge"
	pagingEdgeWT = listPageItems
	pagingEdgeCW = 3

	// pagingSmallNS is the namespace that never pages at all.
	pagingSmallNS = "paging-small"
	pagingSmallWT = 2
	pagingSmallCW = 1
)

// page is one ListResources answer, kept whole so a test can assert about the
// shape of the paging and not only about the items that fell out of it.
type page struct {
	items []ListItem
	next  string
}

// TestListResourcesPaging drives the cursor against a real apiserver. One
// envtest serves every case: starting an apiserver per case would dominate the
// suite, and the cases differ only in which namespace they read.
func TestListResourcesPaging(t *testing.T) {
	e, k8s := startPagingEnvtest(t)
	ctx := context.Background()

	seedNamespace(t, ctx, k8s, pagingBigNS, pagingBigWT, pagingBigCW)
	seedNamespace(t, ctx, k8s, pagingEdgeNS, pagingEdgeWT, pagingEdgeCW)
	seedNamespace(t, ctx, k8s, pagingSmallNS, pagingSmallWT, pagingSmallCW)

	for _, tc := range []struct {
		name string
		run  func(*testing.T, context.Context, *Executor)
	}{
		{"a namespace larger than one page comes back whole", wholeAcrossPages},
		{"the kind boundary is crossed inside a page", boundaryInsideAPage},
		{"a kind ending on a page edge hands the next page to the next kind", boundaryOnAPageEdge},
		{"an empty cursor with nothing to page is one exhausted page", oneExhaustedPage},
		{"a live cursor pointed at another namespace is refused", cursorFromAnotherNamespace},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, ctx, e) })
	}
}

func wholeAcrossPages(t *testing.T, ctx context.Context, e *Executor) {
	pages := drain(t, ctx, e, pagingBigNS)
	if len(pages) != pagingPages {
		t.Fatalf("the namespace came back in %d pages, want %d; it has to actually page or this proves nothing",
			len(pages), pagingPages)
	}
	for i, p := range pages {
		last := i == len(pages)-1
		if last {
			if p.next != "" {
				t.Errorf("the last page handed back cursor %q, so the enumeration never ends", p.next)
			}
			continue
		}
		if len(p.items) != listPageItems {
			t.Errorf("page %d carries %d items, want a full page of %d", i, len(p.items), listPageItems)
		}
		if p.next == "" {
			t.Errorf("page %d filled but handed back no cursor, so the rest is unreachable", i)
		}
	}
	assertEveryDefinitionExactlyOnce(t, pages, pagingBigWT, pagingBigCW)
}

func boundaryInsideAPage(t *testing.T, ctx context.Context, e *Executor) {
	pages := drain(t, ctx, e, pagingBigNS)
	flat := flatten(pages)

	boundary := -1
	for i, it := range flat {
		if it.Kind == kindCronWorkflow {
			boundary = i
			break
		}
	}
	if boundary != pagingBigWT {
		t.Fatalf("the first CronWorkflow is at position %d, want %d: the kinds are interleaved or one is short",
			boundary, pagingBigWT)
	}
	if flat[boundary-1].Kind != kindWorkflowTemplate {
		t.Errorf("the item before the boundary is a %s, want a WorkflowTemplate", flat[boundary-1].Kind)
	}
	for _, it := range flat[boundary:] {
		if it.Kind != kindCronWorkflow {
			t.Fatalf("a %s %q turned up after the boundary", it.Kind, it.Name)
		}
	}
	// A page cut at the kind instead of filled across it would land here.
	if boundary%listPageItems == 0 {
		t.Fatalf("the boundary at %d is on a page edge, so this case is not testing what it says", boundary)
	}
	holder := boundary / listPageItems
	if holder >= len(pages) {
		t.Fatalf("the boundary at %d falls past the last of %d pages", boundary, len(pages))
	}
	if len(pages[holder].items) != listPageItems {
		t.Errorf("the page holding the boundary carries %d items, want it filled across the boundary to %d",
			len(pages[holder].items), listPageItems)
	}
}

func boundaryOnAPageEdge(t *testing.T, ctx context.Context, e *Executor) {
	pages := drain(t, ctx, e, pagingEdgeNS)
	if len(pages) != 2 {
		t.Fatalf("got %d pages, want 2: one full of WorkflowTemplates and one of CronWorkflows", len(pages))
	}
	if len(pages[0].items) != pagingEdgeWT {
		t.Errorf("the WorkflowTemplate page carries %d items, want %d", len(pages[0].items), pagingEdgeWT)
	}
	for _, it := range pages[0].items {
		if it.Kind != kindWorkflowTemplate {
			t.Fatalf("the last page of WorkflowTemplates carries a %s %q", it.Kind, it.Name)
		}
	}
	for _, it := range pages[1].items {
		if it.Kind != kindCronWorkflow {
			t.Fatalf("the first page of CronWorkflows carries a %s %q", it.Kind, it.Name)
		}
	}
	assertEveryDefinitionExactlyOnce(t, pages, pagingEdgeWT, pagingEdgeCW)
}

func oneExhaustedPage(t *testing.T, ctx context.Context, e *Executor) {
	items, next, err := e.ListResources(ctx, pagingTarget(pagingSmallNS), "")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if next != "" {
		t.Errorf("next cursor = %q, want empty: %d definitions fit in one page of %d",
			next, pagingSmallWT+pagingSmallCW, listPageItems)
	}
	if len(items) != pagingSmallWT+pagingSmallCW {
		t.Errorf("got %d definitions, want %d", len(items), pagingSmallWT+pagingSmallCW)
	}
}

func cursorFromAnotherNamespace(t *testing.T, ctx context.Context, e *Executor) {
	_, next, err := e.ListResources(ctx, pagingTarget(pagingBigNS), "")
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	if next == "" {
		t.Fatal("the big namespace answered in one page, so there is no live cursor to misdirect")
	}
	_, _, err = e.ListResources(ctx, pagingTarget(pagingEdgeNS), next)
	if err == nil {
		t.Fatal("a cursor holding another namespace's continue token was answered instead of refused")
	}
	if !strings.Contains(err.Error(), pagingEdgeNS) {
		t.Errorf("the refusal %q does not name the target it was asked about", err)
	}
}

// drain walks every page of one namespace, the way dagweave's importer will.
func drain(t *testing.T, ctx context.Context, e *Executor, ns string) []page {
	t.Helper()
	var pages []page
	cursor := ""
	for {
		items, next, err := e.ListResources(ctx, pagingTarget(ns), cursor)
		if err != nil {
			t.Fatalf("page %d of %s: %v", len(pages), ns, err)
		}
		pages = append(pages, page{items: items, next: next})
		if next == "" {
			return pages
		}
		// A cursor that never empties would otherwise hang the suite.
		if len(pages) > 2*pagingPages {
			t.Fatalf("%s is still handing back cursors after %d pages; the enumeration does not terminate",
				ns, len(pages))
		}
		cursor = next
	}
}

func flatten(pages []page) []ListItem {
	var all []ListItem
	for _, p := range pages {
		all = append(all, p.items...)
	}
	return all
}

// assertEveryDefinitionExactlyOnce checks the property paging has to keep: the pages
// together hold what one unpaged call held, with nothing seen twice and nothing
// missing.
func assertEveryDefinitionExactlyOnce(t *testing.T, pages []page, wantWT, wantCW int) {
	t.Helper()
	seen := map[string]int{}
	for _, it := range flatten(pages) {
		seen[it.Kind+"/"+it.Name]++
		if len(it.ManifestYAML) == 0 {
			t.Errorf("%s %q came back with no manifest", it.Kind, it.Name)
		}
	}
	for i := range wantWT {
		key := kindWorkflowTemplate + "/" + definitionName("wt", i)
		if seen[key] != 1 {
			t.Errorf("%s appeared %d times across the pages, want exactly 1", key, seen[key])
		}
		delete(seen, key)
	}
	for i := range wantCW {
		key := kindCronWorkflow + "/" + definitionName("cw", i)
		if seen[key] != 1 {
			t.Errorf("%s appeared %d times across the pages, want exactly 1", key, seen[key])
		}
		delete(seen, key)
	}
	for key, n := range seen {
		t.Errorf("%s turned up %d times and was never seeded", key, n)
	}
}

func pagingTarget(ns string) *connectorv1.ResourceTarget {
	return &connectorv1.ResourceTarget{Namespace: ns, ArgoInstanceId: "argo-a"}
}

// definitionName zero-pads so the apiserver's own name ordering matches the
// order the seeding loop ran in, which is what makes a missing item obvious.
func definitionName(prefix string, i int) string {
	return fmt.Sprintf("%s-%04d", prefix, i)
}

// startPagingEnvtest brings up an apiserver holding the connector's own CRDs, a
// WorkflowTemplate and CronWorkflow CRD for the executor to enumerate, and the
// ArgoConnection that lets a read past requireStatus.
func startPagingEnvtest(t *testing.T, extra ...*apiextensionsv1.CustomResourceDefinition) (*Executor, client.Client) {
	t.Helper()
	scheme := testScheme(t)
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatalf("clientgo scheme: %v", err)
	}

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
		CRDs: append([]*apiextensionsv1.CustomResourceDefinition{
			pagingCRD("workflowtemplates", "workflowtemplate", kindWorkflowTemplate),
			pagingCRD("cronworkflows", "cronworkflow", kindCronWorkflow),
		}, extra...),
		Scheme: scheme,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	k8s, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("build client: %v", err)
	}

	ctx := context.Background()
	mkPagingNamespace(t, ctx, k8s, "connector-system")
	conn := argoConn("argo-a", "argo-a", nil, connectorv1alpha1.FeatureToggles{Submit: true, Status: true})
	if err := k8s.Create(ctx, conn); err != nil {
		t.Fatalf("create ArgoConnection: %v", err)
	}
	return New(k8s, NewClientResolver(k8s)), k8s
}

// seedNamespace fills one namespace with definitions. The creates run in
// parallel because several pages' worth of them serially is most of the time
// this suite takes.
func seedNamespace(t *testing.T, ctx context.Context, k8s client.Client, ns string, templates, crons int) {
	t.Helper()
	mkPagingNamespace(t, ctx, k8s, ns)

	work := make(chan *unstructured.Unstructured, templates+crons)
	for i := range templates {
		work <- pagingDefinition(kindWorkflowTemplate, ns, definitionName("wt", i))
	}
	for i := range crons {
		work <- pagingDefinition(kindCronWorkflow, ns, definitionName("cw", i))
	}
	close(work)

	var wg sync.WaitGroup
	errs := make(chan error, templates+crons)
	for range 16 {
		wg.Go(func() {
			for obj := range work {
				if err := k8s.Create(ctx, obj); err != nil {
					errs <- fmt.Errorf("create %s %s/%s: %w", obj.GetKind(), ns, obj.GetName(), err)
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("seed %s: %v", ns, err)
	}
}

// pagingDefinition builds one importable definition. Its spec is the smallest
// the executor's own fixtures use: this suite is about counting and ordering,
// and listPageItems already carries the argument about weight.
func pagingDefinition(kind, ns, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "argoproj.io/v1alpha1",
		"kind":       kind,
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"spec": map[string]any{
			"entrypoint": "main",
			"templates": []any{map[string]any{
				"name":      "main",
				"container": map[string]any{"image": "busybox"},
			}},
		},
	}}
}

func mkPagingNamespace(t *testing.T, ctx context.Context, k8s client.Client, name string) {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}
	if err := k8s.Create(ctx, ns); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("create namespace %s: %v", name, err)
	}
}

// pagingCRD is a preserve-unknown-fields CRD, which is all the apiserver needs
// to store and page the definitions this suite enumerates.
// TestListResourcesIncludesClusterWorkflowTemplates checks that a namespace's
// enumeration carries the cluster's ClusterWorkflowTemplates after its own
// definitions. The suite above runs without that CRD, which is the case of a
// cluster that has none to show.
func TestListResourcesIncludesClusterWorkflowTemplates(t *testing.T) {
	cwt := pagingCRD("clusterworkflowtemplates", "clusterworkflowtemplate", kindClusterWorkflowTemplate)
	cwt.Spec.Scope = apiextensionsv1.ClusterScoped
	e, k8s := startPagingEnvtest(t, cwt)
	ctx := context.Background()
	seedNamespace(t, ctx, k8s, pagingSmallNS, 1, 0)
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(argo.GroupVersion.WithKind(kindClusterWorkflowTemplate))
	obj.SetName("shared")
	if err := k8s.Create(ctx, obj); err != nil {
		t.Fatalf("create ClusterWorkflowTemplate: %v", err)
	}

	items, next, err := e.ListResources(ctx, pagingTarget(pagingSmallNS), "")
	if err != nil || next != "" {
		t.Fatalf("list: items %d, next %q, err %v", len(items), next, err)
	}
	if len(items) != 2 || items[1].Kind != kindClusterWorkflowTemplate || items[1].Name != "shared" || items[1].Namespace != "" {
		t.Fatalf("want the WorkflowTemplate then ClusterWorkflowTemplate shared, got %+v", items)
	}
}

func pagingCRD(plural, singular, kind string) *apiextensionsv1.CustomResourceDefinition {
	preserve := true
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: plural + ".argoproj.io"},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: argo.GroupVersion.Group,
			Names: apiextensionsv1.CustomResourceDefinitionNames{
				Plural:   plural,
				Singular: singular,
				Kind:     kind,
				ListKind: kind + "List",
			},
			Scope: apiextensionsv1.NamespaceScoped,
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name:    argo.GroupVersion.Version,
				Served:  true,
				Storage: true,
				Schema: &apiextensionsv1.CustomResourceValidation{
					OpenAPIV3Schema: &apiextensionsv1.JSONSchemaProps{
						Type:                   "object",
						XPreserveUnknownFields: &preserve,
					},
				},
			}},
		},
	}
}
