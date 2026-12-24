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
	"io"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/executor"
)

// fakePodLogs serves one log per container of one pod.
type fakePodLogs struct {
	pod  string
	logs map[string]string
	tail int64
}

func (f *fakePodLogs) Stream(_ context.Context, _, pod string, o *corev1.PodLogOptions) (io.ReadCloser, error) {
	if pod != f.pod {
		return nil, apierrors.NewNotFound(schema.GroupResource{Resource: "pods"}, pod)
	}
	text, ok := f.logs[o.Container]
	if !ok {
		return nil, apierrors.NewBadRequest("container " + o.Container + " is not valid for pod " + pod)
	}
	if o.TailLines != nil {
		f.tail = *o.TailLines
	}
	return io.NopCloser(strings.NewReader(text)), nil
}

func podLogsRunner(t *testing.T, logsOn bool, f *fakePodLogs) *Runner {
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
			Features:       connectorv1alpha1.FeatureToggles{Status: true, Logs: logsOn},
		},
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(conn).Build()
	return &Runner{Client: c, Reader: c, PodLogs: f, Executor: executor.New(c, executor.NewClientResolver(c))}
}

func readPodLogs(t *testing.T, r *Runner, g *connectorv1.GetPodLogs) *connectorv1.PodLogsResult {
	t.Helper()
	g.Target = &connectorv1.ResourceTarget{Namespace: fetchNS, ArgoInstanceId: testInstance}
	sink := &captureSink{}
	r.reportPodLogs(context.Background(), &connectorv1.Command{CommandId: "c1"}, g, sink)
	if sink.updates[0].GetCommandId() != "c1" {
		t.Fatalf("update = %v", sink.updates[0])
	}
	return sink.updates[0].GetPodLogsResult()
}

func TestPodLogsReturnTheMainContainerByDefault(t *testing.T) {
	f := &fakePodLogs{pod: "p", logs: map[string]string{"main": "one\ntwo\n", "wait": "noise\n"}}
	res := readPodLogs(t, podLogsRunner(t, true, f), &connectorv1.GetPodLogs{PodName: "p", TailLines: 200})
	if res.GetError() != "" || string(res.GetContent()) != "one\ntwo\n" || res.GetTruncated() {
		t.Fatalf("result = %v", res)
	}
	if f.tail != 200 {
		t.Errorf("asked the API for tail %d, want 200", f.tail)
	}
}

func TestPodLogsOfSeveralContainersAreTaggedAndAMissingOneSkipped(t *testing.T) {
	f := &fakePodLogs{pod: "p", logs: map[string]string{"main": "out\n", "wait": "w1\nw2\n"}}
	res := readPodLogs(t, podLogsRunner(t, true, f), &connectorv1.GetPodLogs{PodName: "p", Containers: []string{"init", "main", "wait"}})
	if want := "[main] out\n[wait] w1\n[wait] w2\n"; string(res.GetContent()) != want {
		t.Errorf("content = %q, want %q", res.GetContent(), want)
	}
}

func TestPodLogsKeepTheEndOfALongLog(t *testing.T) {
	f := &fakePodLogs{pod: "p", logs: map[string]string{"main": strings.Repeat("0123456789\n", 1000)}}
	res := readPodLogs(t, podLogsRunner(t, true, f), &connectorv1.GetPodLogs{PodName: "p", MaxBytes: 500})
	if !res.GetTruncated() || len(res.GetContent()) > 500 || !strings.HasSuffix(string(res.GetContent()), "0123456789\n") ||
		!strings.HasPrefix(string(res.GetContent()), "0123456789\n") {
		t.Errorf("truncated=%v len=%d, want the last whole lines within 500 bytes", res.GetTruncated(), len(res.GetContent()))
	}
}

func TestPodLogsSayWhenThePodIsGone(t *testing.T) {
	res := readPodLogs(t, podLogsRunner(t, true, &fakePodLogs{pod: "p"}), &connectorv1.GetPodLogs{PodName: "other"})
	if !res.GetNotFound() || res.GetError() != "" {
		t.Errorf("result = %v, want not_found", res)
	}
}

func TestPodLogsRefusedWithoutTheLogsFeature(t *testing.T) {
	f := &fakePodLogs{pod: "p", logs: map[string]string{"main": "secret\n"}}
	res := readPodLogs(t, podLogsRunner(t, false, f), &connectorv1.GetPodLogs{PodName: "p"})
	if res.GetError() == "" || len(res.GetContent()) != 0 {
		t.Errorf("result = %v, want a refusal", res)
	}
}
