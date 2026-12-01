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

// Checks values.schema.json in both directions. Refusing an invented key is its
// job, but taking every key the chart ships is the half that breaks installs: a
// value added to values.yaml with no line in the schema turns a working install
// into a refusal, and nobody finds out until someone sets it. So the accept side
// is read off values.yaml and not listed by hand.
//
// The schema also carries types, because --set-string turns false into the
// string "false" and a Go template reads that as true. See the bool cases below.
package chart

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

// block is the part of values.schema.json these tests read.
type block struct {
	// Raw, since it is either a bool or a schema for the extra keys' values.
	AdditionalProperties json.RawMessage  `json:"additionalProperties"`
	Properties           map[string]block `json:"properties"`
}

// readSchema parses the chart's schema. A missing file is the old shape.
func readSchema(t *testing.T) block {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(chartDir, "values.schema.json"))
	if err != nil {
		t.Fatalf("read values.schema.json: %v; with no schema helm takes every key an operator invents", err)
	}
	var b block
	if err := json.Unmarshal(raw, &b); err != nil {
		t.Fatalf("parse values.schema.json: %v", err)
	}
	return b
}

// readValues parses the shipped defaults, which are the keys that must validate.
func readValues(t *testing.T) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(chartDir, "values.yaml"))
	if err != nil {
		t.Fatalf("read values.yaml: %v", err)
	}
	var v map[string]any
	if err := yaml.Unmarshal(raw, &v); err != nil {
		t.Fatalf("parse values.yaml: %v", err)
	}
	return v
}

// unknown collects the shipped keys the schema does not name. Open blocks are
// skipped: they take anything by design, so there is nothing there to break.
func unknown(path string, values map[string]any, schema block) []string {
	if string(schema.AdditionalProperties) != "false" {
		return nil
	}
	var out []string
	for key, value := range values {
		sub, ok := schema.Properties[key]
		if !ok {
			out = append(out, path+key)
			continue
		}
		if child, ok := value.(map[string]any); ok {
			out = append(out, unknown(path+key+".", child, sub)...)
		}
	}
	return out
}

// TestSchemaKnowsEveryValueTheChartShips is the guard against a schema written
// one commit behind values.yaml. logForwarder.enabled and logForwarder.port
// landed the day before the schema did, and a schema that had not caught up
// would refuse an install that sets either of them.
func TestSchemaKnowsEveryValueTheChartShips(t *testing.T) {
	got := unknown("", readValues(t), readSchema(t))
	slices.Sort(got)
	if len(got) > 0 {
		t.Errorf("values.yaml ships %v with no line in values.schema.json, so setting one refuses the install "+
			"the chart's own defaults describe", got)
	}
}

// TestSchemaRefusesAKeyNothingReads covers two keys people set by mistake.
// logs.vector.runAsRoot is the real key one level too deep, and logs.enabled is a
// feature toggle that lives under features. Helm takes both without a word, so an
// operator could turn something off and change nothing.
//
// The nested cases matter too. A typo under features is the worst of them:
// features.artifacts grants Secret get in every namespace, so somebody who
// mistypes it while turning it off keeps the grant and believes they gave it up.
func TestSchemaRefusesAKeyNothingReads(t *testing.T) {
	for _, set := range []string{
		"logs.vector.runAsRoot=false",
		"logs.enabled=true",
		"replicaCounts=3",
		"features.artifact=false",
		"features.artifactUpload=true",
		"features.ephemeralNamespace=true",
		"logs.sink.typo=console",
		"logs.sink.loki.endpiont=http://loki:3100",
		"logForwarder.prt=9099",
		"otlpReceiver.networkPolicy.form=x",
		"crds.instal=false",
		"selfUpdate.enable=false",
		"connectorConfig.defaultFeatures.artifact=false",
		"metrics.serviceMonitor.enable=true",
		"probes.liveness.periodSecond=30",
		"image.tags=v1",
	} {
		t.Run(set, func(t *testing.T) {
			key := set[:strings.Index(set, "=")]
			leaf := key[strings.LastIndex(key, ".")+1:]
			if msg := renderErr(t, "--set", set); !strings.Contains(msg, leaf) {
				t.Errorf("refusal was %q; it has to name %q or the operator cannot see which key was wrong",
					strings.TrimSpace(msg), leaf)
			}
		})
	}
}

// TestSchemaRefusesAStringWhereTheTemplateReadsABool is the other half of the
// same problem, and the one --set-string runs into: "false" is a non-empty
// string, every Go template guard reads it as true, and the operator gets the
// setting they asked to turn off. logs.runAsRoot rendering runAsUser: 0 showed
// it; features.artifacts and crds.install are why it matters.
func TestSchemaRefusesAStringWhereTheTemplateReadsABool(t *testing.T) {
	for _, key := range []string{
		"leaderElection.enabled",
		"podDisruptionBudget.enabled",
		"topologySpreadConstraints.enabled",
		"podAntiAffinity.enabled",
		"features.submit",
		"features.status",
		"features.logs",
		"features.artifacts",
		"features.artifactUploads",
		"features.sources",
		"features.runIdentity",
		"features.ephemeralNamespaces",
		"features.clusterWorkflowTemplates",
		"logs.runAsRoot",
		"logs.sink.loki.dagweaveHosted",
		"logForwarder.enabled",
		"podLabelGuard.enabled",
		"otlpReceiver.enabled",
		"otlpReceiver.networkPolicy.enabled",
		"crds.install",
		"selfUpdate.enabled",
		"connectorConfig.create",
		"connectorConfig.defaultFeatures.artifacts",
		"enrollment.create",
		"serviceAccount.create",
		"metrics.enabled",
		"metrics.secure",
		"metrics.service.create",
		"metrics.serviceMonitor.enabled",
		"enableHTTP2",
	} {
		t.Run(key, func(t *testing.T) {
			leaf := key[strings.LastIndex(key, ".")+1:]
			if msg := renderErr(t, "--set-string", key+"=false"); !strings.Contains(msg, leaf) {
				t.Errorf("refusal was %q; --set-string %s=false has to be refused by name, "+
					"because a template reads that string as true and installs the opposite",
					strings.TrimSpace(msg), key)
			}
		})
	}
}

// TestSchemaRefusesAStringWhereTheTemplateReadsAList is the list shape of it.
// --set x=[] is the string "[]" and --set x={} is a list holding one empty
// string; both are truthy, so targetNamespaces={} rendered a Vector namespace
// selector reading "in ()", which the API server rejects and which leaves the
// DaemonSet Ready and collecting nothing.
func TestSchemaRefusesAStringWhereTheTemplateReadsAList(t *testing.T) {
	for _, key := range []string{
		"targetNamespaces",
		"runIdentity.namespaces",
		"runIdentity.templates",
		"logs.excludeNodeLabels",
		"logs.tolerations",
		"logs.extraEnv",
		"otlpReceiver.networkPolicy.from",
		"podLabelGuard.allowedServiceAccounts",
		"imagePullSecrets",
		"tolerations",
		"extraArgs",
		"extraEnv",
	} {
		t.Run(key, func(t *testing.T) {
			leaf := key[strings.LastIndex(key, ".")+1:]
			for _, sets := range [][]string{
				{"--set-string", key + "=[]"},
				{"--set", key + "={}"},
			} {
				if msg := renderErr(t, sets...); !strings.Contains(msg, leaf) {
					t.Errorf("refusal for %v was %q; it has to name %q, because both shapes read as "+
						"empty and render as something the chart then treats as a real entry",
						sets, strings.TrimSpace(msg), leaf)
				}
			}
		})
	}
}

// TestSchemaTakesEveryShapeTheChartInstalls is the other half: closing the
// nested blocks puts legitimate installs at risk. A schema that refuses a
// legitimate install is worse than no schema, so the list below is every mode the
// templates and their guards describe, read off the templates and not off
// values.yaml. Pairs the chart refuses by design stay in the render tests that
// own them.
func TestSchemaTakesEveryShapeTheChartInstalls(t *testing.T) {
	shapes := map[string][]string{
		"default": nil,

		// Ephemeral namespaces is the mode that only exists while this list is empty.
		"targetNamespaces":        {"--set", "targetNamespaces={argo,ci}"},
		"targetNamespaces-single": {"--set", "targetNamespaces={argo}"},
		"ephemeral-namespaces":    {"--set", "features.ephemeralNamespaces=true"},

		"submit=false":    {"--set", "features.submit=false"},
		"status=false":    {"--set", "features.status=false", "--set", "features.logs=false"},
		"logs=false":      {"--set", "features.logs=false"},
		"artifacts=false": {"--set", "features.artifacts=false"},
		"sources=true":    {"--set", "features.sources=true"},
		// The write with the read off, which is a shape somebody will install.
		"artifact-uploads": {"--set", "features.artifacts=false", "--set", "features.artifactUploads=true"},
		// hasWorkloadRules comes back empty, so the ClusterRole keeps only the own-CRD block.
		"no-workload-rules": {
			"--set", "features.submit=false",
			"--set", "features.status=false",
			"--set", "features.artifacts=false",
		},
		"cluster-workflow-templates": {
			"--set", "features.submit=true",
			"--set", "features.clusterWorkflowTemplates=true",
		},
		"every-feature": {
			"--set", "features.submit=true", "--set", "features.status=true",
			"--set", "features.logs=true", "--set", "features.artifacts=true",
			"--set", "features.artifactUploads=true",
			"--set", "features.sources=true", "--set", "features.clusterWorkflowTemplates=true",
			"--set", "features.ephemeralNamespaces=true",
		},

		"run-identity": withMenu("--set", "runIdentity.namespaces={argo}"),
		// A ${parameter} in resourceNames is the arm that widens the rendered union.
		"run-identity-parameterised": withMenu(
			"--set", "runIdentity.namespaces={argo,ci}",
			"--set", "runIdentity.templates[0].rules[0].resourceNames[0]=${configMapName}",
		),

		"sink-s3": {
			"--set", "logs.sink.type=s3",
			"--set", "logs.sink.s3.bucket=argo-logs",
			"--set", "logs.sink.s3.region=us-east-1",
			"--set", "logs.sink.s3.auth.secretName=vector-s3-credentials",
		},
		"sink-loki-customer": {
			"--set", "logs.sink.type=loki",
			"--set", "logs.sink.loki.endpoint=http://loki.monitoring:3100",
		},
		"sink-http": {"--set", "logs.sink.type=http", "--set", "logs.sink.http.uri=https://logs.example.com/ingest"},
		// The one sink dagweave is in the middle of.
		"hosted-forwarder": {
			"--set", "logForwarder.enabled=true",
			"--set", "logForwarder.port=9099",
			"--set", "logs.sink.type=loki",
			"--set", "logs.sink.loki.dagweaveHosted=true",
		},
		"pod-label-guard": {
			"--set", "podLabelGuard.enabled=true",
			"--set", "podLabelGuard.allowedServiceAccounts={argo/argo}",
		},

		"vector-non-root": {"--set", "logs.runAsRoot=false"},
		"vector-digest":   {"--set", "logs.vector.image.digest=sha256:" + strings.Repeat("1", 64)},
		"vector-overrides": {
			"--set", "logs.vector.image.repository=example.io/vector",
			"--set", "logs.vector.image.tag=0.48.0",
			"--set", "logs.vector.image.pullPolicy=Always",
			"--set", "logs.vector.resources.limits.memory=1Gi",
			"--set", "logs.nodeSelector.disktype=ssd",
			"--set", "logs.podAnnotations.team=platform",
			"--set", "logs.podLabels.tier=logs",
			"--set", "logs.tolerations[0].operator=Exists",
			"--set", "logs.extraEnv[0].name=CONNECTOR_CLUSTER_ID",
			"--set", "logs.extraEnv[0].value=eu-1",
			"--set", "logs.argoPodLabelSelector=workflows.argoproj.io/workflow",
		},
		// null and not [], because --set cannot write an empty list.
		"collect-control-plane-logs": {"--set", "logs.excludeNodeLabels=null"},

		"otlp": {"--set", "otlpReceiver.enabled=true", "--set", "otlpReceiver.port=4318"},
		"otlp-network-policy": {
			"--set", "otlpReceiver.enabled=true",
			"--set", "otlpReceiver.networkPolicy.enabled=true",
			"--set", "otlpReceiver.networkPolicy.from[0].podSelector.matchLabels.app=workflow-controller",
		},

		"self-update=false":     {"--set", "selfUpdate.enabled=false"},
		"connectorConfig=false": {"--set", "connectorConfig.create=false"},
		"enrollment=false":      {"--set", "enrollment.create=false"},
		"metrics=false":         {"--set", "metrics.enabled=false"},
		"metrics-insecure":      {"--set", "metrics.secure=false"},
		"metrics-no-service":    {"--set", "metrics.service.create=false"},
		"service-account-byo": {
			"--set", "serviceAccount.create=false",
			"--set", "serviceAccount.name=connector",
		},
		"ha-off": {
			"--set", "podDisruptionBudget.enabled=false",
			"--set", "topologySpreadConstraints.enabled=false",
			"--set", "podAntiAffinity.enabled=false",
		},
		// Leader election off is only legal at one replica; deployment.yaml fails the pair.
		"single-replica": {"--set", "replicaCount=1", "--set", "leaderElection.enabled=false"},

		"service-monitor": {
			"--set", "metrics.serviceMonitor.enabled=true",
			"--set", "metrics.serviceMonitor.insecureSkipVerify=false",
			"--set", "metrics.serviceMonitor.interval=30s",
			"--set", "metrics.serviceMonitor.labels.release=prometheus",
		},
		"pdb-min-available":  {"--set", "podDisruptionBudget.minAvailable=1"},
		"anti-affinity-hard": {"--set", "podAntiAffinity.type=hard"},
		"topology-spread-tuned": {
			"--set", "topologySpreadConstraints.zone=false",
			"--set", "topologySpreadConstraints.maxSkew=2",
			"--set", "topologySpreadConstraints.whenUnsatisfiable=DoNotSchedule",
		},
		"http2": {"--set", "enableHTTP2=true"},
		"manager-digest": {"--set", "image.digest=sha256:" + strings.Repeat("2", 64),
			"--set", "image.repository=example.io/connector", "--set", "image.pullPolicy=IfNotPresent"},
		"manager-scheduling": {
			"--set", "nodeSelector.disktype=ssd",
			"--set", "tolerations[0].operator=Exists",
			"--set", "priorityClassName=system-cluster-critical",
			"--set", "affinity.nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution[0].weight=1",
			"--set", "terminationGracePeriodSeconds=30",
		},
		"manager-extras": {
			"--set", "imagePullSecrets[0].name=ghcr-pull",
			"--set", "extraArgs[0]=--zap-devel",
			"--set", "extraEnv[0].name=HTTP_PROXY",
			"--set", "extraEnv[0].value=http://proxy:3128",
			"--set", "podAnnotations.team=platform",
			"--set", "podLabels.tier=control",
			"--set", "probes.port=8091",
			"--set", "probes.liveness.periodSeconds=30",
			"--set", "probes.readiness.initialDelaySeconds=10",
			"--set", "resources.limits.memory=256Mi",
			"--set", "podSecurityContext.fsGroup=1000",
			"--set", "securityContext.readOnlyRootFilesystem=false",
		},
		"name-overrides": {"--set", "nameOverride=conn", "--set", "fullnameOverride=my-connector",
			"--set", "connectorConfig.name=my-config", "--set", "enrollment.secretName=my-enrollment"},
		"default-features": {
			"--set", "connectorConfig.defaultFeatures.sources=true",
			"--set", "connectorConfig.defaultFeatures.submit=false",
			"--set", "connectorConfig.defaultFeatures.artifactUploads=true",
		},

		"dagweave-ca":     {"--set", "dagweaveCA.secretName=corp-ca"},
		"dagweave-ca-key": {"--set", "dagweaveCA.secretName=corp-ca", "--set", "dagweaveCA.key=root.pem"},

		// A subchart install passes global down, and a closed root would refuse it.
		"global": {"--set", "global.imageRegistry=example.io"},
	}

	for name, sets := range shapes {
		t.Run(name, func(t *testing.T) { renderRaw(t, sets...) })
	}
}

// crds.install=false is not in the table above because the CRDs live in the
// chart's own crds/ directory and not in templates/. They have to: a CRD in
// templates/ is rendered in the same pass as the ConnectorConfig that needs it,
// and Helm maps every object against the API server before applying any, so on a
// cluster that has never seen the type the whole install dies with "ensure CRDs
// are installed first". That is every first install.
//
// Helm has no conditional for crds/, so the value cannot do what it says. It
// refuses loudly instead of silently doing nothing, and the refusal has to name
// the flag that replaced it or the reader is stuck.
func TestCRDsInstallFalseSaysWhatReplacedIt(t *testing.T) {
	out := renderErr(t, "--set", "crds.install=false")
	if !strings.Contains(out, "--skip-crds") {
		t.Errorf("the refusal does not name --skip-crds, so it leaves the reader nowhere:\n%s", out)
	}
}

// targetNamespaces takes a plain name or {name, features}, and features there is
// closed to the five whose RBAC is per namespace. sources, runIdentity and the
// cluster-scoped two stay on the top-level map, so a key for them here is refused
// and not read as a per-namespace setting that does nothing.
func TestSchemaTakesBothTargetNamespaceForms(t *testing.T) {
	renderRaw(t, valuesFile(t, perNamespaceValues)...)
	renderRaw(t, valuesFile(t, "targetNamespaces: [argo, {name: ci}]\n")...)

	for name, body := range map[string]string{
		"sources":         "targetNamespaces: [{name: ci, features: {sources: true}}]\n",
		"no name":         "targetNamespaces: [{features: {status: true}}]\n",
		"stray key":       "targetNamespaces: [{name: ci, feature: {status: true}}]\n",
		"string for bool": "targetNamespaces: [{name: ci, features: {submit: \"false\"}}]\n",
	} {
		t.Run(name, func(t *testing.T) {
			if msg := renderErr(t, valuesFile(t, body)...); !strings.Contains(msg, "targetNamespaces") {
				t.Errorf("refusal does not point at targetNamespaces:\n%s", msg)
			}
		})
	}
}
