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
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// SelfUpdateSpec configures connector self-update behaviour.
type SelfUpdateSpec struct {
	// enabled turns on connector self-update.
	// +optional
	Enabled bool `json:"enabled,omitempty"`
}

// ConnectorConfigSpec defines the desired state of ConnectorConfig.
//
// ConnectorConfig holds cluster-wide connector settings. It is expected to be a
// singleton per cluster.
type ConnectorConfigSpec struct {
	// dagweaveEndpoint is the URL of the dagweave control plane the connector
	// opens its outbound channel to. The cluster never accepts
	// inbound connections.
	// +required
	// +kubebuilder:validation:MinLength=1
	DagweaveEndpoint string `json:"dagweaveEndpoint"`

	// enrollmentSecretRef references the Secret holding the enrollment token
	// and connector keypair that authenticate to dagweave.
	// +required
	EnrollmentSecretRef corev1.SecretReference `json:"enrollmentSecretRef"`

	// clusterID is a stable, operator-chosen identifier for this cluster,
	// reported to dagweave at enrollment. When empty, dagweave assigns its own
	// identity. If set, it must be non-empty.
	// +optional
	// +kubebuilder:validation:MinLength=1
	ClusterID string `json:"clusterID,omitempty"`

	// defaultFeatures is the connector-wide feature state. Only sources is read
	// from it today (Runner.sourcesEnabled), as the runtime half of a gate whose
	// other half is whether the chart rendered the secrets RBAC.
	//
	// It is not a fallback for an ArgoConnection that sets no features of its
	// own. Nothing merges the two, so such a connection has everything off and
	// the connector refuses accordingly. That is fail-closed:
	// making it a fallback would silently switch features on for every
	// connection already deployed without them.
	// +optional
	DefaultFeatures FeatureToggles `json:"defaultFeatures,omitempty"`

	// selfUpdate configures connector self-update behaviour.
	// +optional
	SelfUpdate SelfUpdateSpec `json:"selfUpdate,omitempty"`

	// runIdentity is the operator's permission menu: the only shapes of Role
	// dagweave may ever ask for. Empty is the default and leaves run identity
	// inert however the feature toggles are set.
	// +optional
	RunIdentity RunIdentitySpec `json:"runIdentity,omitempty"`
}

// RunIdentitySpec holds the permission templates the connector composes run
// identities from. Kubernetes refuses to let a subject create a Role granting
// permissions it does not itself hold, so the chart also binds the connector the
// union of every template here. That union is standing, not per-run: enabling a
// template widens what this connector can do for as long as it is enabled.
type RunIdentitySpec struct {
	// templates is the menu. An id absent from it is refused, never downgraded.
	// +optional
	Templates []PermissionTemplate `json:"templates,omitempty"`
}

// PermissionTemplate is one entry on the menu: a form a non-Kubernetes person
// fills in, and the PolicyRules it renders to. Parameters substitute into the
// rules as ${name}; nothing else about a rule is user-controlled.
type PermissionTemplate struct {
	// id is what an EnsureRunIdentity command names.
	// +required
	// +kubebuilder:validation:MinLength=1
	ID string `json:"id"`

	// label is what the builder shows in its picker.
	// +optional
	Label string `json:"label,omitempty"`

	// params declares the fields the builder asks for.
	// +optional
	Params []PermissionTemplateParam `json:"params,omitempty"`

	// rules are the PolicyRules this template renders to, after ${name}
	// substitution. They never leave the cluster.
	// +required
	// +kubebuilder:validation:MinItems=1
	Rules []rbacv1.PolicyRule `json:"rules"`
}

// PermissionTemplateParam is one field on a template's form.
type PermissionTemplateParam struct {
	// name is the ${name} placeholder this parameter substitutes into.
	// +required
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// label is what the builder shows beside the field.
	// +optional
	Label string `json:"label,omitempty"`

	// required refuses an EnsureRunIdentity that leaves the parameter empty.
	// +optional
	Required bool `json:"required,omitempty"`
}

// ConnectorConfigStatus defines the observed state of ConnectorConfig.
type ConnectorConfigStatus struct {
	// conditions represent the current state of the ConnectorConfig resource.
	// The "Enrolled" condition reports whether the connector has enrolled with
	// dagweave, and why not when it has not. "Ready" is true once the config is
	// valid and the connector has enrolled.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// enrolled reports whether the connector has completed enrollment with
	// dagweave. Populated by the enrollment epic.
	// +optional
	Enrolled bool `json:"enrolled,omitempty"`

	// connectorID is the identifier dagweave assigned this connector on
	// enrollment.
	// +optional
	ConnectorID string `json:"connectorID,omitempty"`

	// connectorVersion is the running connector version.
	// +optional
	ConnectorVersion string `json:"connectorVersion,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Endpoint",type=string,JSONPath=`.spec.dagweaveEndpoint`
// +kubebuilder:printcolumn:name="Enrolled",type=string,JSONPath=`.status.conditions[?(@.type=="Enrolled")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Enrolled")].reason`
// +kubebuilder:printcolumn:name="Message",type=string,priority=1,JSONPath=`.status.conditions[?(@.type=="Enrolled")].message`

// ConnectorConfig is the Schema for the connectorconfigs API. It is
// cluster-scoped.
type ConnectorConfig struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ConnectorConfig
	// +required
	Spec ConnectorConfigSpec `json:"spec"`

	// status defines the observed state of ConnectorConfig
	// +optional
	Status ConnectorConfigStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ConnectorConfigList contains a list of ConnectorConfig.
type ConnectorConfigList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ConnectorConfig `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ConnectorConfig{}, &ConnectorConfigList{})
		return nil
	})
}
