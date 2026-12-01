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

// The gates in front of the read, and the line the reply may not cross. Each
// test takes one gate away and checks the command comes back refused with the
// value that fixes it named, and that the store was never reached. The ceiling
// itself lives in internal/artifacts with the code that owns it.
package channel

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	fakeclient "sigs.k8s.io/controller-runtime/pkg/client/fake"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	connectorv1 "github.com/dagweave/connector/gen/dagweave/connector/v1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/artifacts"
	"github.com/dagweave/connector/internal/executor"
)

const fetchNS = "prod"

// spyFetcher stands in for the object store, so "the feature is off" can be
// asserted as a read that never happened rather than as an error string.
type spyFetcher struct {
	calls   int
	req     artifacts.FetchRequest
	cfg     artifacts.Config
	content []byte
	err     error
}

func (f *spyFetcher) Fetch(
	_ context.Context, _ string, cfg artifacts.Config, req artifacts.FetchRequest,
) ([]byte, error) {
	f.calls++
	f.cfg, f.req = cfg, req
	return f.content, f.err
}

// runnerWithFetches wires a Runner whose artifacts toggle and artifactRepoRef
// the test controls, over a fake cluster holding the operator's Secret.
func runnerWithFetches(t *testing.T, enabled, withRepoRef bool) (*Runner, *spyFetcher) {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, connectorv1alpha1.AddToScheme, argo.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatalf("scheme: %v", err)
		}
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "artifact-repo", Namespace: "argo-system"},
		Data: map[string][]byte{
			"bucket":          []byte("argo-artifacts"),
			"endpoint":        []byte("s3.internal.corp:9000"),
			"accessKeyID":     []byte("key"),
			"secretAccessKey": []byte("secret"),
		},
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo-a", Namespace: "default"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: testInstance,
			Namespaces:     []string{fetchNS},
			Features:       connectorv1alpha1.FeatureToggles{Submit: true, Artifacts: enabled},
		},
	}
	if withRepoRef {
		conn.Spec.ArtifactRepoRef = &corev1.SecretReference{Name: secret.Name, Namespace: secret.Namespace}
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(secret, conn).Build()

	f := &spyFetcher{content: []byte("<!doctype html><html></html>")}
	return &Runner{
		Client:   c,
		Reader:   c,
		Executor: executor.New(c, executor.NewClientResolver(c)),
		Fetches:  f,
	}, f
}

func fetchCommand() (*connectorv1.Command, *connectorv1.FetchArtifact) {
	m := &connectorv1.FetchArtifact{
		Target:   &connectorv1.ResourceTarget{Namespace: fetchNS, ArgoInstanceId: testInstance},
		S3Bucket: "reports",
		S3Key:    "runs/1/report.html",
		MaxBytes: 20 << 20,
	}
	return &connectorv1.Command{CommandId: "cmd-fetch-1", Payload: &connectorv1.Command_FetchArtifact{FetchArtifact: m}}, m
}

// lastFetchResult returns the one result the runner sent.
func lastFetchResult(t *testing.T, sink *captureSink) *connectorv1.FetchArtifactResult {
	t.Helper()
	if len(sink.updates) != 1 {
		t.Fatalf("sent %d status updates, want exactly one result", len(sink.updates))
	}
	res := sink.updates[0].GetFetchArtifactResult()
	if res == nil {
		t.Fatal("the update carries no fetch_artifact_result")
	}
	return res
}

func TestFetchArtifactReturnsTheBytes(t *testing.T) {
	r, f := runnerWithFetches(t, true, true)
	sink := &captureSink{}
	cmd, m := fetchCommand()

	r.reportFetchArtifact(context.Background(), cmd, m, sink)

	res := lastFetchResult(t, sink)
	if !res.GetOk() {
		t.Fatalf("refused with %q", res.GetError())
	}
	if string(res.GetContent()) != "<!doctype html><html></html>" {
		t.Errorf("content is %q", res.GetContent())
	}
	if sink.updates[0].GetCommandId() != cmd.GetCommandId() {
		t.Errorf("result is correlated to %q, want %q", sink.updates[0].GetCommandId(), cmd.GetCommandId())
	}
	// The command's own numbers reach the store rather than being reinvented on the way.
	if f.req.Bucket != "reports" || f.req.Key != "runs/1/report.html" || f.req.MaxBytes != 20<<20 {
		t.Errorf("the store was asked for %+v", f.req)
	}
	// Read out of the operator's Secret, which is the only place an endpoint ever comes from.
	if f.cfg.Endpoint != "s3.internal.corp:9000" {
		t.Errorf("config endpoint is %q", f.cfg.Endpoint)
	}
}

func TestFetchArtifactIsRefusedWithTheFeatureOff(t *testing.T) {
	r, f := runnerWithFetches(t, false, true)
	sink := &captureSink{}
	cmd, m := fetchCommand()

	r.reportFetchArtifact(context.Background(), cmd, m, sink)

	res := lastFetchResult(t, sink)
	if res.GetOk() || len(res.GetContent()) != 0 {
		t.Fatal("the store was served with the artifacts feature off")
	}
	if f.calls != 0 {
		t.Errorf("the store was read %d times with the feature off", f.calls)
	}
	// The refusal has to name the toggle, because turning it on is the fix.
	if !strings.Contains(res.GetError(), "artifacts feature is off") {
		t.Errorf("refusal %q does not name the toggle", res.GetError())
	}
}

func TestFetchArtifactIsRefusedWithNoArtifactRepoRef(t *testing.T) {
	r, f := runnerWithFetches(t, true, false)
	sink := &captureSink{}
	cmd, m := fetchCommand()

	r.reportFetchArtifact(context.Background(), cmd, m, sink)

	res := lastFetchResult(t, sink)
	if res.GetOk() {
		t.Fatal("a read succeeded with no store configured")
	}
	if f.calls != 0 {
		t.Errorf("the store was read %d times with no artifactRepoRef", f.calls)
	}
	if !strings.Contains(res.GetError(), "artifactRepoRef") {
		t.Errorf("refusal %q does not name the missing ref", res.GetError())
	}
}

func TestFetchArtifactIsRefusedWithNoReaderWired(t *testing.T) {
	r, _ := runnerWithFetches(t, true, true)
	r.Fetches = nil
	sink := &captureSink{}
	cmd, m := fetchCommand()

	r.reportFetchArtifact(context.Background(), cmd, m, sink)

	if res := lastFetchResult(t, sink); res.GetOk() {
		t.Fatal("a build with no reader wired answered a fetch")
	}
}

// The perimeter, at the point it actually crosses. dagweave sent the bucket and
// the key and had both from this connector already; the endpoint it has never
// been told, and a minio error opens with it.
func TestAStoreFailureCrossesFlattened(t *testing.T) {
	r, f := runnerWithFetches(t, true, true)
	f.err = errors.New(`Get "https://s3.internal.corp:9000/reports/runs/1/report.html": dial tcp: no route to host`)
	sink := &captureSink{}
	cmd, m := fetchCommand()

	r.reportFetchArtifact(context.Background(), cmd, m, sink)

	res := lastFetchResult(t, sink)
	if res.GetOk() {
		t.Fatal("a failed read reported ok")
	}
	if strings.Contains(res.GetError(), "s3.internal.corp") {
		t.Errorf("the endpoint crossed the perimeter in %q", res.GetError())
	}
}
