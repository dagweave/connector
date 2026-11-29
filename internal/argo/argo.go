// Package argo holds the connector's integration with Argo Workflows.
//
// dagweave-core pins argo-workflows/v4 v4.1.0-rc1, so the connector depends on the
// same version to stay wire-compatible with the workflow, workflow-template and
// cron-workflow types dagweave applies to and collects from the cluster.
//
// This file anchors the dependency at the pinned version, provides the canonical
// GroupVersion, and registers the Argo types into a scheme via AddToScheme. The
// reconcilers/informers that use these types live in internal/status, and the
// apply path lives in internal/executor.
package argo

import (
	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
)

// GroupVersion is the Argo Workflows API group/version the connector targets.
var GroupVersion = wfv1.SchemeGroupVersion

// AddToScheme registers the Argo Workflows types (Workflow, WorkflowTemplate,
// CronWorkflow, ...) into a runtime scheme so the connector's client can decode
// and apply them. The manager scheme and test schemes both use it.
var AddToScheme = wfv1.AddToScheme
