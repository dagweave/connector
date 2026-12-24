{{/*
Expand the name of the chart.
*/}}
{{- define "connector.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Create a fully qualified app name.
*/}}
{{- define "connector.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Chart name and version label value.
*/}}
{{- define "connector.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Common labels applied to every rendered object.
*/}}
{{- define "connector.labels" -}}
helm.sh/chart: {{ include "connector.chart" . }}
{{ include "connector.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: connector
{{- end -}}

{{/*
Selector labels. These match the Deployment pod template and must stay stable.
The control-plane label is preserved for compatibility with the kustomize base
and the metrics Service/ServiceMonitor selectors.
*/}}
{{- define "connector.selectorLabels" -}}
app.kubernetes.io/name: {{ include "connector.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
control-plane: controller-manager
{{- end -}}

{{/*
The pods the forwarder and OTLP Services select: this chart's Deployment,
or with it off the pod named by deployment.podSelector.
*/}}
{{- define "connector.podSelector" -}}
{{- if .Values.deployment.enabled -}}
{{ include "connector.selectorLabels" . }}
{{- else -}}
{{- if not .Values.deployment.podSelector -}}
{{- fail "deployment.enabled is false but deployment.podSelector is empty. With no Deployment here, the Services need the labels of the pod that runs the connector, or they select nothing." -}}
{{- end -}}
{{- toYaml (merge (dict "app.kubernetes.io/instance" .Release.Name) .Values.deployment.podSelector) -}}
{{- end -}}
{{- end -}}

{{/*
ServiceAccount name to use.
*/}}
{{- define "connector.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "connector.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
"true" when the chart should render its ArgoConnection. Once this release owns
it, always, or an upgrade would delete it. Before that, only on a cluster with no
ArgoConnection at all: a hand-applied one of the same name fails Helm's import
check, and one of another name serving argo too makes every run ambiguous.
lookup returns nothing under helm template and Argo CD, so those always render.
*/}}
{{- define "connector.renderArgoConnection" -}}
{{- $c := .Values.argoConnection | default dict -}}
{{- if $c.create -}}
{{- $mine := lookup "connector.dagweave.com/v1alpha1" "ArgoConnection" .Release.Namespace $c.name -}}
{{- if $mine -}}
{{- $a := $mine.metadata.annotations | default dict -}}
{{- if and (eq (get $a "meta.helm.sh/release-name") .Release.Name) (eq (get $a "meta.helm.sh/release-namespace") .Release.Namespace) -}}true{{- end -}}
{{- else if not (lookup "connector.dagweave.com/v1alpha1" "ArgoConnection" "" "").items -}}true
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
The Secret the connector creates for its own keypair and id. Never rendered here.
*/}}
{{- define "connector.identitySecretName" -}}
{{- printf "%s-identity" (include "connector.fullname" .) -}}
{{- end -}}

{{/*
Name of the enrollment Secret.
*/}}
{{- define "connector.enrollmentSecretName" -}}
{{- default (printf "%s-enrollment" (include "connector.fullname" .)) .Values.enrollment.secretName -}}
{{- end -}}

{{/*
targetNamespaces as a JSON list of {name, features, own}. An entry is a plain
name or {name, features}. features is the top-level map with the entry's own keys
laid over it; own says the entry brought a features map of its own.
*/}}
{{- define "connector.targets" -}}
{{- $out := list -}}
{{- range $t := .Values.targetNamespaces -}}
{{- if kindIs "string" $t -}}
{{- $out = append $out (dict "name" $t "features" $.Values.features "own" false) -}}
{{- else -}}
{{- $mine := $t.features | default dict -}}
{{- $f := dict -}}
{{- range $k, $v := $.Values.features -}}
{{- $_ := set $f $k (ternary (index $mine $k) $v (hasKey $mine $k)) -}}
{{- end -}}
{{- $out = append $out (dict "name" $t.name "features" $f "own" (hasKey $t "features")) -}}
{{- end -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/*
The names in targetNamespaces, as a JSON list.
*/}}
{{- define "connector.targetNames" -}}
{{- $out := list -}}
{{- range $t := include "connector.targets" . | fromJsonArray -}}
{{- $out = append $out $t.name -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/*
The artifact Secrets the rendered ArgoConnection names, as a JSON list of
{name, namespace}. Empty when the chart renders no ArgoConnection or the spec
names neither ref, and then the secrets get stays unpinned.
*/}}
{{- define "connector.secretPins" -}}
{{- $out := list -}}
{{- if include "connector.renderArgoConnection" . -}}
{{- $extra := .Values.argoConnection.extraSpec | default dict -}}
{{- range $k := list "artifactRepoRef" "databaseOffloadRef" -}}
{{- with (get $extra $k) -}}
{{- if .name -}}
{{- $out = append $out (dict "name" .name "namespace" (.namespace | default "")) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- toJson $out -}}
{{- end -}}

{{/*
The feature-gated rules over your own workloads. Takes a dict: f is
the feature map, pins the connector.secretPins list, and ns the namespace of the
Role, or "" for the ClusterRole. The ClusterRole holds them when targetNamespaces
is empty, one Role per listed namespace holds them otherwise, each rendered from
that namespace's own features. Every resource named here is namespaced, so the
block never needs cluster scope for its own sake.
*/}}
{{- define "connector.workloadRules" -}}
{{- $f := .f -}}
{{- $names := list -}}
{{- range .pins -}}
{{- if or (not $.ns) (eq .namespace $.ns) -}}
{{- $names = append $names .name -}}
{{- end -}}
{{- end -}}
{{- $names = $names | uniq | sortAlpha -}}
{{- if $f.submit }}
# --- Feature "submit": apply Argo workflow resources --------------------------
- apiGroups:
  - argoproj.io
  resources:
  - cronworkflows
  - workflows
  - workflowtemplates
  verbs:
  - create
  - delete
  - get
  - list
  - patch
  - update
  - watch
# Retrying a failed run deletes the pods of the nodes Argo resets, as `argo retry` does. delete and nothing else: the pod is named by Argo's own formula, so no get or list is needed.
- apiGroups:
  - ""
  resources:
  - pods
  verbs:
  - delete
{{- end }}
{{- if $f.status }}
# --- Feature "status": read workflow state and DB-offload ConfigMap -----------
{{- if not $f.submit }}
- apiGroups:
  - argoproj.io
  resources:
  - cronworkflows
  - workflows
  - workflowtemplates
  verbs:
  - get
  - list
  - watch
{{- end }}
- apiGroups:
  - ""
  resources:
  - configmaps
  verbs:
  - get
  - list
  - watch
# Two readers, both under the status feature. internal/status/mapping.go joins a workflow's pods to its nodes for per-node requests, limits and container starts, and reads them from an informer over the pods carrying Argo's workflow label (cmd/main.go), so list and watch: a list per workflow on every reconnect would be heavy API traffic. internal/channel/clusterversion.go lists them uncached for the Argo version, and the heartbeat runs that scan only for a connection with this feature on, so status off means no version reported and no refused list to report it. No code path names a pod, so no get. The pods/log grant belongs to the logs feature, below.
- apiGroups:
  - ""
  resources:
  - pods
  verbs:
  - list
  - watch
# Per-node actual usage: read PodMetrics from metrics-server. internal/status/mapping.go Gets one pod at a time, so get is the whole verb set; list would hand over every pod's metrics in the cluster in one call.
- apiGroups:
  - metrics.k8s.io
  resources:
  - pods
  verbs:
  - get
# The events panel on a run step reads the core/v1 Events of one workflow pod. get and list are the whole verb set: the connector filters by involvedObject on the server and never watches.
- apiGroups:
  - ""
  resources:
  - events
  verbs:
  - get
  - list
{{- end }}
{{- if $f.logs }}
# --- Feature "logs": read the log of one workflow pod ------------------------
# GetPodLogs reads a pod's container log through the API, as argo-server does, so run logs show with no Vector sink and no Loki. get and nothing else: the pod is named by Argo's own formula, so no list or watch is needed.
- apiGroups:
  - ""
  resources:
  - pods/log
  verbs:
  - get
{{- end }}
{{- if and (or $f.artifacts $f.artifactUploads) .pins }}
{{- if $names }}
# --- Features "artifacts" and "artifactUploads": get on the Secrets the rendered ArgoConnection names in artifactRepoRef and databaseOffloadRef, and no other Secret. In a Role that is the Secrets living in this namespace, and a namespace holding neither gets no Secret rule. In the ClusterRole one rule cannot pair a name with a namespace, so each name is readable in every namespace.
- apiGroups:
  - ""
  resources:
  - secrets
  resourceNames:
  {{- range $names }}
  - {{ . }}
  {{- end }}
  verbs:
  - get
{{- end }}
{{- else if or $f.artifacts $f.artifactUploads }}
# --- Features "artifacts" and "artifactUploads": get the artifactRepoRef and databaseOffloadRef Secrets. Both are named in the ArgoConnection spec and read through the manager's uncached API reader (internal/status/watcher.go, internal/channel/artifactupload.go), so get is the whole verb set; a list or a watch here would hand over every Secret in reach in one call. With targetNamespaces empty the namespace stays open too, because a SecretReference can name any namespace and the chart cannot know it at install time. One rule for the two features, because they read the same Secret and either one alone still needs it. What that leaves is a get against any Secret whose name a caller already knows, anywhere, until targetNamespaces is named; the connector's own keypair is not the example to reach for, because enrollment-rbac.yaml grants get and update over its identity Secret by name in every install and has to. Note what is not here: the upload is a PutObject against your store, authorised by the S3 policy on the credential inside that Secret, and no Kubernetes rule can widen or narrow it.
- apiGroups:
  - ""
  resources:
  - secrets
  verbs:
  - get
{{- end }}
{{- end -}}
