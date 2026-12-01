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

// The gates in front of the only write the connector does outside Kubernetes.
// Each test takes one away and checks the command comes back refused with the
// value that fixes it named, and, more to the point, that the store was never
// reached. A refusal that arrives after the object exists is not a refusal. The
// size ceiling and the filename rules live in internal/artifacts with the code
// that owns them.
package channel

import (
	"context"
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

const uploadNS = "prod"

// spyUploader stands in for the object store. It records what it was asked to
// write, so "the feature is off" can be asserted as a bucket nothing reached
// rather than as an error string.
type spyUploader struct {
	calls int
	req   artifacts.Request
	cfg   artifacts.Config
}

func (u *spyUploader) Upload(
	_ context.Context, _ string, cfg artifacts.Config, req artifacts.Request,
) (artifacts.Object, error) {
	u.calls++
	u.cfg, u.req = cfg, req
	return artifacts.Object{Bucket: cfg.Bucket, Key: "uploads/" + req.Namespace + "/uuid/" + req.Filename}, nil
}

// runnerWithUploads wires a Runner whose feature toggle and artifactRepoRef the
// test controls, over a fake cluster holding the operator's Secret.
func runnerWithUploads(t *testing.T, enabled, withRepoRef bool) (*Runner, *spyUploader) {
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
			"endpoint":        []byte("s3.example:9000"),
			"accessKeyID":     []byte("key"),
			"secretAccessKey": []byte("secret"),
		},
	}
	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "argo-a", Namespace: "default"},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID: testInstance,
			Namespaces:     []string{uploadNS},
			Features:       connectorv1alpha1.FeatureToggles{Submit: true, Artifacts: true, ArtifactUploads: enabled},
		},
	}
	if withRepoRef {
		conn.Spec.ArtifactRepoRef = &corev1.SecretReference{Name: secret.Name, Namespace: secret.Namespace}
	}
	c := fakeclient.NewClientBuilder().WithScheme(scheme).WithObjects(secret, conn).Build()

	up := &spyUploader{}
	return &Runner{
		Client:   c,
		Reader:   c,
		Executor: executor.New(c, executor.NewClientResolver(c)),
		Uploads:  up,
	}, up
}

func uploadCommand() (*connectorv1.Command, *connectorv1.UploadRunArtifact) {
	m := &connectorv1.UploadRunArtifact{
		Target:   &connectorv1.ResourceTarget{Namespace: uploadNS, ArgoInstanceId: testInstance},
		Filename: "seed.csv",
		Content:  []byte("id\n1\n"),
	}
	return &connectorv1.Command{CommandId: "cmd-up-1", Payload: &connectorv1.Command_UploadRunArtifact{UploadRunArtifact: m}}, m
}

// lastUploadResult returns the upload ack the runner sent.
func lastUploadResult(t *testing.T, sink *captureSink) *connectorv1.UploadRunArtifactResult {
	t.Helper()
	if len(sink.updates) != 1 {
		t.Fatalf("sent %d status updates, want exactly one ack", len(sink.updates))
	}
	res := sink.updates[0].GetUploadRunArtifactResult()
	if res == nil {
		t.Fatal("the ack carries no upload_run_artifact_result")
	}
	return res
}

// The happy path, with the operator's gates open.
func TestUploadRunArtifactWritesTheFile(t *testing.T) {
	r, up := runnerWithUploads(t, true, true)
	cmd, m := uploadCommand()
	sink := &captureSink{}
	r.reportUploadRunArtifact(context.Background(), cmd, m, sink)

	res := lastUploadResult(t, sink)
	if !res.GetOk() {
		t.Fatalf("ack = %+v, want ok", res)
	}
	if res.GetBucket() != "argo-artifacts" || !strings.HasSuffix(res.GetKey(), "/seed.csv") {
		t.Errorf("ack = %+v, want the bucket and key the connector wrote", res)
	}
	if up.calls != 1 {
		t.Fatalf("the store was written to %d times, want once", up.calls)
	}
	if up.cfg.Endpoint != "s3.example:9000" {
		t.Errorf("the uploader was given endpoint %q; it has to come from the operator's Secret", up.cfg.Endpoint)
	}
	if up.req.CommandID != "cmd-up-1" {
		t.Errorf("command id reached the key builder as %q, so a redelivery would not land on the same object",
			up.req.CommandID)
	}
}

// The core test for the feature flag. Off is the default, and off has to mean
// the store is never touched, not that the write happens and the answer is a
// refusal.
func TestUploadRunArtifactRefusedWhenTheFeatureIsOff(t *testing.T) {
	r, up := runnerWithUploads(t, false, true)
	cmd, m := uploadCommand()
	sink := &captureSink{}
	r.reportUploadRunArtifact(context.Background(), cmd, m, sink)

	res := lastUploadResult(t, sink)
	if res.GetOk() {
		t.Fatal("a file was uploaded with the feature toggled off")
	}
	if up.calls != 0 {
		t.Fatalf("the store was written to %d times with the feature off; the flag is not in front of the write",
			up.calls)
	}
	if !strings.Contains(res.GetError(), "artifactUploads") {
		t.Errorf("the refusal does not name the toggle: %q", res.GetError())
	}
	if res.GetKey() != "" || res.GetBucket() != "" {
		t.Errorf("the refusal still carries a location (%+v), which dagweave would put on a workflow", res)
	}
}

// A connector with no uploader wired has the write path absent rather than
// merely refused, and it must answer instead of panicking.
func TestUploadRunArtifactAnswersWhenUnwired(t *testing.T) {
	r := &Runner{}
	cmd, m := uploadCommand()
	sink := &captureSink{}
	r.reportUploadRunArtifact(context.Background(), cmd, m, sink)

	if res := lastUploadResult(t, sink); res.GetOk() || !strings.Contains(res.GetError(), "not enabled") {
		t.Fatalf("ack = %+v, want a refusal saying the feature is not enabled", res)
	}
}

// The toggle on with no artifactRepoRef is the half-configured install, and the
// answer has to name the field rather than fail somewhere inside minio-go.
func TestUploadRunArtifactNeedsAnArtifactRepoRef(t *testing.T) {
	r, up := runnerWithUploads(t, true, false)
	cmd, m := uploadCommand()
	sink := &captureSink{}
	r.reportUploadRunArtifact(context.Background(), cmd, m, sink)

	res := lastUploadResult(t, sink)
	if res.GetOk() || up.calls != 0 {
		t.Fatalf("ack = %+v after %d writes, want a refusal and no write", res, up.calls)
	}
	if !strings.Contains(res.GetError(), "artifactRepoRef") {
		t.Errorf("the refusal does not say which field to set: %q", res.GetError())
	}
}

// Routing is the same decision the apply path makes: a namespace this connection
// does not serve is not a place dagweave gets to write on its behalf.
func TestUploadRunArtifactRefusesAnUnservedNamespace(t *testing.T) {
	r, up := runnerWithUploads(t, true, true)
	cmd, m := uploadCommand()
	m.Target.Namespace = "kube-system"
	sink := &captureSink{}
	r.reportUploadRunArtifact(context.Background(), cmd, m, sink)

	res := lastUploadResult(t, sink)
	if res.GetOk() || up.calls != 0 {
		t.Fatalf("ack = %+v after %d writes, want a refusal and no write", res, up.calls)
	}
	if !strings.Contains(res.GetError(), "kube-system") {
		t.Errorf("the refusal does not name the namespace: %q", res.GetError())
	}
}
