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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// FeatureToggles switches individual connector capabilities on or off.
//
// Each toggle is independent. A disabled feature must result in its controller
// not running and its ClusterRole not being installed (least privilege); the
// conditional install is handled by the Helm chart in a later epic.
type FeatureToggles struct {
	// submit lets dagweave create/update/delete Argo Workflow,
	// WorkflowTemplate and CronWorkflow resources in the target namespaces.
	// +optional
	Submit bool `json:"submit,omitempty"`

	// status enables collection of workflow status back to dagweave.
	// +optional
	Status bool `json:"status,omitempty"`

	// logs enables collection of workflow pod logs back to dagweave.
	// +optional
	Logs bool `json:"logs,omitempty"`

	// artifacts enables reading workflow artifacts from your object
	// store and surfacing them in dagweave.
	// +optional
	Artifacts bool `json:"artifacts,omitempty"`

	// artifactUploads lets dagweave put a file somebody attached to a run into
	// that same object store, under uploads/{namespace}/{uuid}/{filename}, so a
	// workflow can read it as an input artifact. Separate from artifacts: that
	// one is a read, this one spends a write credential in your bucket on bytes a
	// user handed to dagweave, and an operator who allowed the read has said
	// nothing about the write. Optional; defaults to false, and
	// inert without spec.artifactRepoRef.
	// +optional
	ArtifactUploads bool `json:"artifactUploads,omitempty"`

	// sources enables reading the operator-provisioned data-source Secrets that answer ListSourceItems/GetSourceItem. Optional; defaults to false.
	Sources bool `json:"sources,omitempty"`

	// runIdentity lets dagweave ask for the ServiceAccount, Role and RoleBinding a
	// run executes as, composed only from the permission templates in
	// ConnectorConfig.spec.runIdentity.templates. Optional; defaults to false, and
	// an empty template list leaves it inert even when true.
	RunIdentity bool `json:"runIdentity,omitempty"`

	// ephemeralNamespaces lets dagweave ask for a namespace per group or per run,
	// and lets the connector delete one it created. Creating a namespace is
	// cluster-scoped and cannot be narrowed by resourceNames, so this is a real
	// widening of the connector's footprint and the chart installs the RBAC for it
	// only when features.ephemeralNamespaces is set there too. Optional; defaults
	// to false, and an empty spec.ephemeralNamespacePrefix leaves it inert even
	// when true.
	EphemeralNamespaces bool `json:"ephemeralNamespaces,omitempty"`
}

// LogSinkType selects the backend the log-collection DaemonSet (feature "logs")
// ships this connection's workflow pod logs to. Its values mirror the Helm
// chart's logs.sink.type (charts/connector values.yaml) so the LogRef locations
// the connector reports point at the same backend Vector writes to.
// +kubebuilder:validation:Enum=console;s3;loki;http
type LogSinkType string

const (
	// LogSinkConsole is Vector's dev sink (JSON to stdout); no durable,
	// fetchable location, so reported LogRefs carry a node id but no location.
	LogSinkConsole LogSinkType = "console"
	// LogSinkS3 is an S3-compatible object store (Vector aws_s3 sink); reported
	// LogRef locations are s3:// URIs derived from spec.logSink.s3.
	LogSinkS3 LogSinkType = "s3"
	// LogSinkLoki is Grafana Loki (Vector loki sink).
	LogSinkLoki LogSinkType = "loki"
	// LogSinkHTTP is a generic HTTP sink (Vector http sink).
	LogSinkHTTP LogSinkType = "http"
)

// S3LogSink locates workflow logs in an S3-compatible object store. It must
// match the chart's logs.sink.s3 (bucket + keyPrefix) so the LogRef locations
// the connector reports resolve under the same prefix Vector's aws_s3 sink
// writes to. Reference-only: the connector never reads log bytes.
type S3LogSink struct {
	// bucket is the target bucket Vector's aws_s3 sink writes to. Must match
	// chart logs.sink.s3.bucket.
	// +required
	// +kubebuilder:validation:MinLength=1
	Bucket string `json:"bucket"`

	// keyPrefix is prepended to every log object key Vector writes. Must match
	// chart logs.sink.s3.keyPrefix.
	// +optional
	KeyPrefix string `json:"keyPrefix,omitempty"`
}

// LogSink describes where the log-collection DaemonSet (feature "logs") ships
// this connection's workflow pod logs, so the connector can report LogRefs that
// point at that backend. It must match the Helm chart's logs.sink config
// (charts/connector values.yaml): type mirrors logs.sink.type and, for s3,
// s3.{bucket,keyPrefix} mirror logs.sink.s3.{bucket,keyPrefix}. Reference-only:
// the connector never reads the log bytes, it only reports their location.
type LogSink struct {
	// type selects the sink backend. Mirrors chart logs.sink.type.
	// +required
	Type LogSinkType `json:"type"`

	// s3 configures the S3-compatible sink; set it when type is "s3". Only the
	// s3 sink yields a fetchable LogRef location today.
	// +optional
	S3 *S3LogSink `json:"s3,omitempty"`
}

// ServiceReference points at a Kubernetes Service.
type ServiceReference struct {
	// name is the name of the Service.
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// namespace is the namespace of the Service. Defaults to the
	// ArgoConnection's own namespace when empty.
	// +optional
	Namespace string `json:"namespace,omitempty"`

	// port is the Service port to reach the Argo Server API on.
	// +optional
	Port int32 `json:"port,omitempty"`
}

// ArgoConnectionSpec defines the desired state of ArgoConnection.
//
// An ArgoConnection represents a single Argo Workflows instance the connector
// serves. Argo can be installed per namespace, so one cluster may host several
// instances, each modelled by its own ArgoConnection.
type ArgoConnectionSpec struct {
	// argoInstanceID uniquely identifies the Argo Workflows instance this
	// connection serves. It disambiguates instances within dagweave when a
	// cluster hosts more than one.
	// +required
	// +kubebuilder:validation:MinLength=1
	ArgoInstanceID string `json:"argoInstanceID"`

	// namespaces lists the namespaces this connection targets (where the Argo
	// Workflows instance runs and where the connector applies and reads
	// resources).
	// +optional
	// +listType=set
	Namespaces []string `json:"namespaces,omitempty"`

	// ephemeralNamespacePrefix authorises a whole family of namespace names at
	// once, instead of a name at a time. The connector serves, creates and deletes
	// a namespace outside spec.namespaces only when this is non-empty, the name
	// starts with it, and the namespace carries the dagweave.io/owner label. Three
	// conditions, all yours. A namespace dagweave invents outside the prefix is
	// refused, and so is a delete aimed at one the connector did not create.
	//
	// Empty by default, which leaves ephemeral namespaces inert however
	// features.ephemeralNamespaces is set. A glob is not offered: a
	// mistyped glob silently widens and leaves nothing to review.
	// +optional
	EphemeralNamespacePrefix string `json:"ephemeralNamespacePrefix,omitempty"`

	// argoInstallScope tells dagweave whether this Argo Workflows controller
	// watches the whole cluster or a single namespace. A namespace-scoped
	// controller cannot run anything in a namespace that did not exist when it
	// started, which rules out a namespace per run entirely and makes a namespace
	// per group something you have to point a controller at yourself.
	//
	// The connector does not guess. Argo's scope lives in its controller's command
	// line and its RBAC, and reading either would mean granting the connector
	// cluster-wide Deployment and RBAC reads to answer a question you can answer in
	// one field. Unset therefore means unknown, and dagweave refuses a per-run
	// namespace on unknown exactly as it does on namespaced.
	// +optional
	// +kubebuilder:validation:Enum=cluster;namespaced
	ArgoInstallScope string `json:"argoInstallScope,omitempty"`

	// features toggles each connector capability for this connection. A
	// disabled feature runs no controller and installs no ClusterRole.
	// +optional
	Features FeatureToggles `json:"features,omitempty"`

	// argoServerRef optionally points at the Argo Server Service that reaches
	// the Argo API. When empty the connector talks to the Kubernetes API only.
	// +optional
	ArgoServerRef *ServiceReference `json:"argoServerRef,omitempty"`

	// databaseOffloadRef optionally references a Secret holding credentials for
	// the database Argo offloads large workflow status to, so the connector can
	// read offloaded status and forward it to dagweave.
	// +optional
	DatabaseOffloadRef *corev1.SecretReference `json:"databaseOffloadRef,omitempty"`

	// artifactRepoRef optionally references a Secret holding read credentials
	// for your artifact repository (e.g. S3). Artifacts are read from
	// your own store and are not copied into dagweave. The same Secret
	// is what features.artifactUploads writes with, and the credential in it
	// needs PutObject on uploads/* before an upload can succeed; a read-only key
	// leaves the store refusing every one, which the connector reports verbatim.
	// +optional
	ArtifactRepoRef *corev1.SecretReference `json:"artifactRepoRef,omitempty"`

	// logSink optionally describes where the log-collection DaemonSet (feature
	// "logs") ships this connection's workflow pod logs, letting the connector
	// report LogRefs that point at that backend. It must match the Helm chart's
	// logs.sink config (charts/connector values.yaml). Reference-only: the
	// connector never reads log bytes.
	// +optional
	LogSink *LogSink `json:"logSink,omitempty"`

	// traceURLTemplate optionally points at the OpenTelemetry backend Argo's
	// controller exports spans to. dagweave renders it per run node with
	// {namespace}, {name} and {nodeId} substituted, since those are the
	// attributes Argo stamps on its node spans. The link is a search query, not a lookup by id, because a node span's id is not written
	// anywhere dagweave can read it.
	// +optional
	TraceURLTemplate string `json:"traceURLTemplate,omitempty"`

	// workflowTraceURLTemplate is the same idea for the run as a whole. Argo's
	// workflow span carries name and namespace and no node id, so this takes
	// {namespace} and {name} only and wants a query that omits node_id.
	// +optional
	WorkflowTraceURLTemplate string `json:"workflowTraceURLTemplate,omitempty"`

	// traceBackend names the UI dagweave should send trace links to, so you can
	// give it a root instead of hand-encoding a query. The query shape belongs to
	// the UI, not to the storage behind it: Jaeger answers on its own
	// search page, Tempo is read through Grafana Explore, and the two take
	// unrelated parameters, so it cannot be guessed from the URL. Unset means no
	// backend, and dagweave then builds no links instead of dead ones.
	// +optional
	// +kubebuilder:validation:Enum=jaeger;tempo
	TraceBackend string `json:"traceBackend,omitempty"`

	// traceBackendURL is the root of that UI: a Jaeger UI root, or a Grafana root
	// when the backend is Tempo. Either template above, if you set it, wins over
	// anything dagweave derives from here.
	// +optional
	TraceBackendURL string `json:"traceBackendURL,omitempty"`

	// traceBackendDatasource is the Grafana datasource uid holding the Tempo
	// traces. Grafana Explore has no way to say "the Tempo one", and letting it
	// fall back to the org default would run TraceQL against whichever datasource
	// that is. Tempo therefore gets no links without it. Ignored for Jaeger.
	// +optional
	TraceBackendDatasource string `json:"traceBackendDatasource,omitempty"`
}

// ArgoConnectionStatus defines the observed state of ArgoConnection.
type ArgoConnectionStatus struct {
	// conditions represent the current state of the ArgoConnection resource.
	// The "Ready" condition reports whether the connection is configured.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// observedArgoVersion is the Argo Workflows version last detected on the
	// target instance. Populated by the status feature in a later epic.
	// +optional
	ObservedArgoVersion string `json:"observedArgoVersion,omitempty"`

	// lastSyncTime is the last time the connector reconciled this connection.
	// +optional
	LastSyncTime *metav1.Time `json:"lastSyncTime,omitempty"`

	// healthy reports whether the connection is currently usable.
	// +optional
	Healthy bool `json:"healthy,omitempty"`

	// enabledFeatures lists the feature names currently switched on, derived
	// from spec.features.
	// +optional
	// +listType=set
	EnabledFeatures []string `json:"enabledFeatures,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Instance",type=string,JSONPath=`.spec.argoInstanceID`
// +kubebuilder:printcolumn:name="Healthy",type=boolean,JSONPath=`.status.healthy`

// ArgoConnection is the Schema for the argoconnections API.
type ArgoConnection struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ArgoConnection
	// +required
	Spec ArgoConnectionSpec `json:"spec"`

	// status defines the observed state of ArgoConnection
	// +optional
	Status ArgoConnectionStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ArgoConnectionList contains a list of ArgoConnection.
type ArgoConnectionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ArgoConnection `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ArgoConnection{}, &ArgoConnectionList{})
		return nil
	})
}
