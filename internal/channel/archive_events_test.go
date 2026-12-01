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
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/executor"
)

type fakeArchive struct {
	updates []*connectorv1.StatusUpdate
	err     error
	ns      string
	prefix  string
	limit   int
}

func (f *fakeArchive) ListArchived(_ context.Context, ns, prefix string, limit int) ([]*connectorv1.StatusUpdate, error) {
	f.ns, f.prefix, f.limit = ns, prefix, limit
	return f.updates, f.err
}

func archiveRunner(t *testing.T, status bool, objs ...client.Object) *Runner {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, connectorv1alpha1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("scheme: %v", err)
		}
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo-a", Namespace: "default"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: testInstance,
			Namespaces:     []string{fetchNS},
			Features:       connectorv1alpha1.FeatureToggles{Status: status},
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(append(objs, conn)...).
		WithIndex(&corev1.Event{}, "involvedObject.name", func(o client.Object) []string {
			return []string{o.(*corev1.Event).InvolvedObject.Name}
		}).
		WithIndex(&corev1.Event{}, "involvedObject.kind", func(o client.Object) []string {
			return []string{o.(*corev1.Event).InvolvedObject.Kind}
		}).Build()
	return &Runner{Client: c, Reader: c, Executor: executor.New(c, executor.NewClientResolver(c))}
}

func podEvent(name, pod, reason string, last time.Time) *corev1.Event {
	return &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: name, Namespace: fetchNS},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: pod, Namespace: fetchNS},
		Type:           "Warning", Reason: reason, Message: reason + " happened", Count: 3,
		FirstTimestamp: metav1.NewTime(last.Add(-time.Minute)), LastTimestamp: metav1.NewTime(last),
	}
}

func TestPodEventsAreThatPodsOnlyOldestFirst(t *testing.T) {
	now := time.Now()
	r := archiveRunner(t, true,
		podEvent("e2", "step-a", "BackOff", now),
		podEvent("e1", "step-a", "Pulling", now.Add(-time.Hour)),
		podEvent("e3", "step-b", "Other", now),
	)
	sink := &captureSink{}
	cmd := &connectorv1.Command{CommandId: "c1"}
	r.reportPodEvents(context.Background(), cmd, &connectorv1.GetPodEvents{
		Target: &connectorv1.ResourceTarget{Namespace: fetchNS, ArgoInstanceId: testInstance}, PodName: "step-a",
	}, sink)

	res := sink.updates[0].GetPodEventsResult()
	if sink.updates[0].GetCommandId() != "c1" || res.GetError() != "" {
		t.Fatalf("update = %v", sink.updates[0])
	}
	if len(res.Events) != 2 || res.Events[0].Reason != "Pulling" || res.Events[1].Reason != "BackOff" || res.Events[1].Count != 3 {
		t.Errorf("events = %v, want that pod's two, oldest first", res.Events)
	}
}

func TestPodEventsRefusedWithoutTheStatusFeature(t *testing.T) {
	r := archiveRunner(t, false, podEvent("e1", "step-a", "BackOff", time.Now()))
	sink := &captureSink{}
	r.reportPodEvents(context.Background(), &connectorv1.Command{CommandId: "c1"}, &connectorv1.GetPodEvents{
		Target: &connectorv1.ResourceTarget{Namespace: fetchNS, ArgoInstanceId: testInstance}, PodName: "step-a",
	}, sink)
	res := sink.updates[0].GetPodEventsResult()
	if res.GetError() == "" || len(res.Events) != 0 {
		t.Errorf("result = %v, want a refusal", res)
	}
}

func archived(ns, name string) *connectorv1.StatusUpdate {
	return &connectorv1.StatusUpdate{WorkflowRef: &connectorv1.WorkflowRef{Namespace: ns, Name: name, Uid: name + "-uid"}}
}

func TestArchiveListStampsInstanceAndDropsUnservedNamespaces(t *testing.T) {
	r := archiveRunner(t, true)
	fa := &fakeArchive{updates: []*connectorv1.StatusUpdate{archived(fetchNS, "kept"), archived("elsewhere", "dropped")}}
	r.Archive = fa
	sink := &captureSink{}
	r.reportListArchived(context.Background(), &connectorv1.Command{CommandId: "c1"}, &connectorv1.ListArchivedWorkflows{
		NamePrefix: "ke", Limit: 5000,
	}, sink)

	res := sink.updates[0].GetListArchivedWorkflowsResult()
	if res.GetError() != "" || len(res.Workflows) != 1 || res.Workflows[0].WorkflowRef.Name != "kept" ||
		res.Workflows[0].WorkflowRef.ArgoInstanceId != testInstance {
		t.Fatalf("result = %v", res)
	}
	if fa.prefix != "ke" || fa.limit != maxArchiveLimit {
		t.Errorf("asked for prefix %q limit %d, want ke and the cap %d", fa.prefix, fa.limit, maxArchiveLimit)
	}
}

func TestArchiveRefusedWhenUnsetOrNamespaceHasNoStatus(t *testing.T) {
	sink := &captureSink{}
	r := archiveRunner(t, true)
	r.reportListArchived(context.Background(), &connectorv1.Command{CommandId: "c1"}, &connectorv1.ListArchivedWorkflows{}, sink)
	if sink.updates[0].GetListArchivedWorkflowsResult().GetError() == "" {
		t.Error("a connector with no argo-server URL answered without an error")
	}

	r = archiveRunner(t, false)
	r.Archive = &fakeArchive{err: errors.New("must not be called")}
	r.reportListArchived(context.Background(), &connectorv1.Command{CommandId: "c2"}, &connectorv1.ListArchivedWorkflows{
		Target: &connectorv1.ResourceTarget{Namespace: fetchNS},
	}, sink)
	if got := sink.updates[1].GetListArchivedWorkflowsResult().GetError(); got == "" || r.Archive.(*fakeArchive).ns != "" {
		t.Errorf("error %q, archive asked for %q; a namespace with status off must be refused before argo-server is asked", got, r.Archive.(*fakeArchive).ns)
	}
}
