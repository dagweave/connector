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

package status

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"testing"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
	"github.com/minio/minio-go/v7"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	connectorv1alpha1 "github.com/dagweave/connector/api/v1alpha1"
	"github.com/dagweave/connector/internal/argo"
	"github.com/dagweave/connector/internal/artifacts"
)

// stubPresigner returns a deterministic URL and a deterministic HEAD so the
// status integration asserts the presign and stat wiring without any object
// store. Metadata is what a store's response headers land in, so a type read
// from anywhere else shows up here as empty.
type stubPresigner struct{}

func (stubPresigner) PresignedGetObject(_ context.Context, bucket, object string, _ time.Duration, _ url.Values) (*url.URL, error) {
	return &url.URL{Scheme: "https", Host: "store.example", Path: "/" + bucket + "/" + object, RawQuery: "X-Amz-Signature=abc"}, nil
}

func (stubPresigner) StatObject(context.Context, string, string, minio.StatObjectOptions) (minio.ObjectInfo, error) {
	return minio.ObjectInfo{
		Size:     2048,
		Metadata: http.Header{"Content-Type": []string{"application/x-python-pickle"}},
	}, nil
}

// noSecretClient refuses every Secret Get and passes everything else through, standing in for the cached manager client once the ClusterRole grants secrets get with no list or watch.
type noSecretClient struct {
	client.Client
}

func (c noSecretClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*corev1.Secret); ok {
		return fmt.Errorf("cached Secret Get would start a cluster-wide informer")
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

func artifactsScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, connectorv1alpha1.AddToScheme, argo.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("build scheme: %v", err)
		}
	}
	return scheme
}

// wfWithArtifact is a Succeeded workflow whose single node emits one S3 artifact.
func wfWithArtifact(ns, name string) *wfv1.Workflow {
	return &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: "uid-art"},
		Status: wfv1.WorkflowStatus{
			Phase: wfv1.WorkflowSucceeded,
			Nodes: wfv1.Nodes{
				"n1": {
					ID:    "n1",
					Name:  name,
					Phase: wfv1.NodeSucceeded,
					Outputs: &wfv1.Outputs{Artifacts: wfv1.Artifacts{{
						Name: "model",
						ArtifactLocation: wfv1.ArtifactLocation{
							S3: &wfv1.S3Artifact{S3Bucket: wfv1.S3Bucket{Bucket: "bucket-a"}, Key: "runs/model.pkl"},
						},
					}}},
				},
			},
		},
	}
}

// TestReconcileAttachesPresignedArtifacts drives reconcileWorkflow with the
// artifacts feature on and an artifactRepoRef Secret, and asserts the StatusUpdate
// carries the artifact ref with a presigned URL.
func TestReconcileAttachesPresignedArtifacts(t *testing.T) {
	const ns, name = "ns", "wf-art"
	scheme := artifactsScheme(t)

	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "conn", Namespace: ns},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:  "argo-a",
			Namespaces:      []string{ns},
			Features:        connectorv1alpha1.FeatureToggles{Status: true, Artifacts: true},
			ArtifactRepoRef: &corev1.SecretReference{Name: "repo", Namespace: ns},
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "repo", Namespace: ns},
		Data:       map[string][]byte{"endpoint": []byte("localhost:9000"), "bucket": []byte("default-bucket")},
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(conn, secret, wfWithArtifact(ns, name)).Build()

	sink := &fakeSink{}
	w := &Watcher{Client: k8s, Artifacts: &artifacts.Resolver{
		NewPresigner: func(artifacts.Config) (artifacts.Presigner, error) { return stubPresigner{}, nil },
	}}
	w.init()
	w.setSink(sink)

	if _, err := w.reconcileWorkflow(context.Background(),
		reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	got := sink.snapshot()
	if len(got) != 1 {
		t.Fatalf("updates = %d, want 1", len(got))
	}
	arts := got[0].GetArtifacts()
	if len(arts) != 1 {
		t.Fatalf("artifacts = %d, want 1", len(arts))
	}
	a := arts[0]
	if a.GetName() != "model" || a.GetS3Bucket() != "bucket-a" || a.GetS3Key() != "runs/model.pkl" {
		t.Errorf("artifact ref = %+v", a)
	}
	// The spec these refs are built from carries neither, so anything here came off the HEAD.
	if a.SizeBytes == nil || a.GetSizeBytes() != 2048 {
		t.Errorf("size = %v, want 2048 from the store", a.SizeBytes)
	}
	if a.GetContentType() != "application/x-python-pickle" {
		t.Errorf("content type = %q, want the one the store reported", a.GetContentType())
	}
	if a.GetPresignedUrl() == "" {
		t.Error("expected a presigned URL with artifacts feature on")
	}
}

// TestReconcileArtifactsFeatureGate proves that with the artifacts feature off the
// refs still surface (bucket/key) but carry no presigned URL.
func TestReconcileArtifactsFeatureGate(t *testing.T) {
	const ns, name = "ns", "wf-art"
	scheme := artifactsScheme(t)

	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "conn", Namespace: ns},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:  "argo-a",
			Namespaces:      []string{ns},
			Features:        connectorv1alpha1.FeatureToggles{Status: true, Artifacts: false},
			ArtifactRepoRef: &corev1.SecretReference{Name: "repo", Namespace: ns},
		},
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(conn, wfWithArtifact(ns, name)).Build()

	sink := &fakeSink{}
	presigned := false
	w := &Watcher{Client: k8s, Artifacts: &artifacts.Resolver{
		NewPresigner: func(artifacts.Config) (artifacts.Presigner, error) {
			presigned = true
			return stubPresigner{}, nil
		},
	}}
	w.init()
	w.setSink(sink)

	if _, err := w.reconcileWorkflow(context.Background(),
		reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	arts := sink.snapshot()[0].GetArtifacts()
	if len(arts) != 1 {
		t.Fatalf("artifacts = %d, want 1 (refs surface even when gated)", len(arts))
	}
	if arts[0].GetPresignedUrl() != "" {
		t.Errorf("feature off must not presign, got %q", arts[0].GetPresignedUrl())
	}
	if presigned {
		t.Error("presigner must not be built when artifacts feature is off")
	}
}

// TestArtifactSecretReadIsUncached holds the RBAC narrowing in place: the artifactRepoRef Secret has to come through APIReader, since a cached Get would start a cluster-wide Secret informer the chart does not permit. Move the read back to Client and the presigned URL vanishes.
func TestArtifactSecretReadIsUncached(t *testing.T) {
	const ns, name = "ns", "wf-art"
	scheme := artifactsScheme(t)

	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "conn", Namespace: ns},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:  "argo-a",
			Namespaces:      []string{ns},
			Features:        connectorv1alpha1.FeatureToggles{Status: true, Artifacts: true},
			ArtifactRepoRef: &corev1.SecretReference{Name: "repo", Namespace: ns},
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "repo", Namespace: ns},
		Data:       map[string][]byte{"endpoint": []byte("localhost:9000"), "bucket": []byte("default-bucket")},
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(conn, secret, wfWithArtifact(ns, name)).Build()

	sink := &fakeSink{}
	w := &Watcher{
		Client:    noSecretClient{Client: k8s},
		APIReader: k8s,
		Artifacts: &artifacts.Resolver{
			NewPresigner: func(artifacts.Config) (artifacts.Presigner, error) { return stubPresigner{}, nil },
		},
	}
	w.init()
	w.setSink(sink)

	if _, err := w.reconcileWorkflow(context.Background(),
		reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	arts := sink.snapshot()[0].GetArtifacts()
	if len(arts) != 1 {
		t.Fatalf("artifacts = %d, want 1", len(arts))
	}
	if arts[0].GetPresignedUrl() == "" {
		t.Error("artifact repo Secret was not read through APIReader")
	}
}

// TestOffloadSecretReadIsUncached is the same guarantee for the databaseOffloadRef Secret, which the offload reader fetches on first use.
func TestOffloadSecretReadIsUncached(t *testing.T) {
	const ns, name = "ns", "wf-off"
	scheme := artifactsScheme(t)

	conn := &connectorv1alpha1.ArgoConnection{
		ObjectMeta: metav1.ObjectMeta{Name: "conn", Namespace: ns},
		Spec: connectorv1alpha1.ArgoConnectionSpec{
			ArgoInstanceID:     "argo-a",
			Namespaces:         []string{ns},
			Features:           connectorv1alpha1.FeatureToggles{Status: true},
			DatabaseOffloadRef: &corev1.SecretReference{Name: "offload", Namespace: ns},
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "offload", Namespace: ns},
		Data:       map[string][]byte{"dsn": []byte("postgres://example")},
	}
	wf := &wfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: "uid-off"},
		Status: wfv1.WorkflowStatus{
			Phase:                    wfv1.WorkflowSucceeded,
			OffloadNodeStatusVersion: "v1",
		},
	}
	k8s := fake.NewClientBuilder().WithScheme(scheme).WithObjects(conn, secret, wf).Build()

	sink := &fakeSink{}
	w := &Watcher{
		Client:    noSecretClient{Client: k8s},
		APIReader: k8s,
		OffloadFactory: func(context.Context, map[string][]byte) (OffloadReader, error) {
			return fakeReader{nodes: wfv1.Nodes{
				"off-1": {ID: "off-1", Name: "offloaded", DisplayName: "offloaded", Phase: wfv1.NodeSucceeded},
			}}, nil
		},
	}
	w.init()
	w.setSink(sink)

	if _, err := w.reconcileWorkflow(context.Background(),
		reconcile.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: name}}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if nodes := sink.snapshot()[0].GetNodes(); len(nodes) != 1 {
		t.Fatalf("nodes = %d, want the offloaded node read back via APIReader", len(nodes))
	}
}
