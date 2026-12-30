# Image URL to use all building/pushing image targets
IMG ?= controller:latest
# Year of first publication, not today: reading the clock rewrites a generated file every 1 January, which gen-drift would then fail on.
YEAR ?= 2026
# VERSION is the connector build version, injected into the binary via -ldflags.
# Defaults to the current git description, falling back to "dev".
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
# LDFLAGS injects the build version into main.version at link time.
LDFLAGS ?= -X main.version=$(VERSION)

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
# Be aware that the target commands are only tested with Docker which is
# scaffolded by default. However, you might want to replace it to use other
# tools. (i.e. podman)
CONTAINER_TOOL ?= docker

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

# Not ./...: controller-gen walks dirs itself and cannot load the test/contract module.
GEN_PATHS = "./api/...;./cmd/...;./internal/..."

.PHONY: manifests
manifests: controller-gen ## Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects.
	"$(CONTROLLER_GEN)" rbac:roleName=manager-role crd webhook paths=$(GEN_PATHS) output:crd:artifacts:config=config/crd/bases
	@$(MAKE) --no-print-directory helm-crds

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations.
	"$(CONTROLLER_GEN)" object:headerFile="hack/boilerplate.go.txt",year=$(YEAR) paths=$(GEN_PATHS)

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: check
check: vet proto-drift test gen-drift lint cla-test ## Run every gate: vet, proto drift, tests, generated-file drift, lint and the CLA tick decision test.

.PHONY: cla-test
cla-test: ## Test hack/cla-decide.sh, which decides the cla commit status from the PR description.
	hack/cla-decide-test.sh

# Scoped to what manifests, generate and fmt write; gen/ comes from buf and nothing here regenerates it.
.PHONY: gen-drift
gen-drift: ## Fail if the committed generated files differ from what make test just produced. Runs after test because test is what regenerates them.
	@paths="api/v1alpha1/zz_generated.deepcopy.go config/crd/bases $(CHART_CRD_DIR)"; \
	dirty="$$(git status --porcelain -- $$paths)"; \
	if [ -n "$$dirty" ]; then \
		echo "gen-drift: the generators rewrote committed files:" >&2; \
		echo "$$dirty" >&2; \
		git --no-pager diff -- $$paths >&2; \
		echo "Commit what make test regenerated." >&2; \
		exit 1; \
	fi

# Per go test run. Raise it on a slow or heavily shared machine.
GO_TEST_TIMEOUT ?= 10m

.PHONY: test
test: manifests generate fmt vet ## Run tests. Uses $KUBEBUILDER_ASSETS if set (nix devshell provides native control-plane binaries); else falls back to setup-envtest.
	@ASSETS="$${KUBEBUILDER_ASSETS}"; \
	if [ -z "$$ASSETS" ]; then $(MAKE) setup-envtest >/dev/null; ASSETS="$$("$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)"; fi; \
	KUBEBUILDER_ASSETS="$$ASSETS" go test -timeout $(GO_TEST_TIMEOUT) $$(go list ./... | grep -v /e2e) -coverprofile cover.out
	@$(MAKE) --no-print-directory source-integration-test
	@$(MAKE) --no-print-directory contract-test

# The tags keep the source suites' container starts out of a plain `go test ./...`.
SOURCE_INTEGRATION_TAGS = pg_integration,s3_integration

.PHONY: source-integration-test
source-integration-test: ## Run the source drivers and the artifact upload path against a real Postgres and a real object store. Takes CONNECTOR_TEST_POSTGRES and CONNECTOR_TEST_S3, else needs docker, and fails without either.
	@# A cached "ok" would report a pass without ever starting a container.
	go test -tags '$(SOURCE_INTEGRATION_TAGS)' -count=1 -timeout $(GO_TEST_TIMEOUT) ./internal/source/ ./internal/artifacts/

# test/contract is its own module, so `go list ./...` never sees it.
CONTRACT_DIR = test/contract
# The dagweave checkout to run against; the default is a guess about the layout.
DAGWEAVE_DIR ?= ../dagweave
# The newest go directive any tool here has to parse. auto when the checkout is
# absent, because a missing checkout should not stop the linter installing.
DAGWEAVE_GO = $(shell awk '$$1 == "go" { print $$2; exit }' "$(DAGWEAVE_DIR)/go.mod" 2>/dev/null)
TOOL_GOTOOLCHAIN = $(if $(DAGWEAVE_GO),go$(DAGWEAVE_GO),auto)
# Pins that checkout in test/contract/go.work and prints the tree it settled on.
CONTRACT_WORKSPACE = hack/contract-workspace.sh "$(DAGWEAVE_DIR)" "$(CONTRACT_DIR)" "$(origin DAGWEAVE_DIR)"
# Both repos generate the same protos under different Go import paths, which trips protoregistry.
CONTRACT_LDFLAGS = -X google.golang.org/protobuf/reflect/protoregistry.conflictPolicy=ignore

.PHONY: contract-test
contract-test: ## Run the connector against a real dagweave. Pass DAGWEAVE_DIR=<checkout>; fails without one.
	@DAGWEAVE="$$($(CONTRACT_WORKSPACE))"; \
	ASSETS="$${KUBEBUILDER_ASSETS}"; \
	if [ -z "$$ASSETS" ]; then $(MAKE) setup-envtest >/dev/null; ASSETS="$$("$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)"; fi; \
	cd $(CONTRACT_DIR) && KUBEBUILDER_ASSETS="$$ASSETS" GOTOOLCHAIN=auto DAGWEAVE_UNDER_TEST="$$DAGWEAVE" \
		go test -count=1 -timeout $(GO_TEST_TIMEOUT) -ldflags="$(CONTRACT_LDFLAGS)" ./...

# TODO(user): To use a different vendor for e2e tests, modify the setup under 'tests/e2e'.
# The default setup assumes Kind is pre-installed and builds/loads the Manager Docker image locally.
# kubectl kuberc is disabled by default for test isolation; enable with:
# - KUBECTL_KUBERC=true
# CertManager is installed by default; skip with:
# - CERT_MANAGER_INSTALL_SKIP=true
KIND_CLUSTER ?= connector-test-e2e

.PHONY: setup-test-e2e
setup-test-e2e: ## Set up a Kind cluster for e2e tests if it does not exist
	@command -v $(KIND) >/dev/null 2>&1 || { \
		echo "Kind is not installed. Please install Kind manually."; \
		exit 1; \
	}
	@case "$$($(KIND) get clusters)" in \
		*"$(KIND_CLUSTER)"*) \
			echo "Kind cluster '$(KIND_CLUSTER)' already exists. Skipping creation." ;; \
		*) \
			echo "Creating Kind cluster '$(KIND_CLUSTER)'..."; \
			$(KIND) create cluster --name $(KIND_CLUSTER) ;; \
	esac

.PHONY: test-e2e
test-e2e: setup-test-e2e manifests generate fmt vet ## Run the e2e tests. Expected an isolated environment using Kind.
	KIND=$(KIND) KIND_CLUSTER=$(KIND_CLUSTER) go test -tags=e2e ./test/e2e/ -v -ginkgo.v
	$(MAKE) cleanup-test-e2e

.PHONY: cleanup-test-e2e
cleanup-test-e2e: ## Tear down the Kind cluster used for e2e tests
	@$(KIND) delete cluster --name $(KIND_CLUSTER)

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter
	"$(GOLANGCI_LINT)" run
	@$(CONTRACT_WORKSPACE) >/dev/null
	@cd $(CONTRACT_DIR) && GOTOOLCHAIN=auto "$(GOLANGCI_LINT)" run --config ../../.golangci.yml

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes
	"$(GOLANGCI_LINT)" run --fix

.PHONY: lint-config
lint-config: golangci-lint ## Verify golangci-lint linter configuration
	"$(GOLANGCI_LINT)" config verify

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -ldflags "$(LDFLAGS)" -o bin/manager cmd/main.go

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host.
	go run ./cmd/main.go

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build -t ${IMG} --build-arg VERSION=$(VERSION) .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}

# Kept to the pair the release publishes, so a local build cannot produce an arch the release never ships.
# IMG has to name a registry you can push to (i.e. make docker-buildx IMG=myregistry/connector:0.0.1),
# because buildx cannot load a multi-platform result into the local docker image store.
PLATFORMS ?= linux/amd64,linux/arm64
.PHONY: docker-buildx
docker-buildx: ## Build and push docker image for the manager for cross-platform support
	- $(CONTAINER_TOOL) buildx create --name connector-builder
	$(CONTAINER_TOOL) buildx use connector-builder
	- $(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) --tag ${IMG} -f Dockerfile .
	- $(CONTAINER_TOOL) buildx rm connector-builder

.PHONY: build-installer
build-installer: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	cd config/manager && "$(KUSTOMIZE)" edit set image controller=${IMG}
	"$(KUSTOMIZE)" build config/default > dist/install.yaml

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests kustomize ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" apply -f -; else echo "No CRDs to install; skipping."; fi

.PHONY: uninstall
uninstall: manifests kustomize ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -; else echo "No CRDs to delete; skipping."; fi

.PHONY: deploy
deploy: manifests kustomize ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	cd config/manager && "$(KUSTOMIZE)" edit set image controller=${IMG}
	"$(KUSTOMIZE)" build config/default | "$(KUBECTL)" apply -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	"$(KUSTOMIZE)" build config/default | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

# Findings are cached against absolute paths, so each worktree needs its own cache.
export GOLANGCI_LINT_CACHE = $(LOCALBIN)/golangci-cache

## Tool Binaries
KUBECTL ?= kubectl
KIND ?= kind
KUSTOMIZE ?= $(LOCALBIN)/kustomize
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint

## Tool Versions
KUSTOMIZE_VERSION ?= v5.8.1
CONTROLLER_TOOLS_VERSION ?= v0.21.0

#ENVTEST_VERSION is the controller-runtime version to use for setup-envtest, derived from go.mod
ENVTEST_VERSION ?= $(shell v='$(call gomodver,sigs.k8s.io/controller-runtime)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_VERSION manually (controller-runtime replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v")

#ENVTEST_K8S_VERSION is the version of Kubernetes to use for setting up ENVTEST binaries (i.e. 1.31)
ENVTEST_K8S_VERSION ?= $(shell v='$(call gomodver,k8s.io/api)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_K8S_VERSION manually (k8s.io/api replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v" | sed -E 's/^v?[0-9]+\.([0-9]+).*/1.\1/')

# Linting Go 1.27 needs v2.13.1 or later. Earlier releases panic, whether built
# with 1.26 ("file requires newer Go version go1.27") or with 1.27 (the bundled
# staticcheck fails building IR for the 1.27 stdlib).
GOLANGCI_LINT_VERSION ?= v2.14.0
.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: setup-envtest
setup-envtest: envtest ## Download the binaries required for ENVTEST in the local bin directory.
	@echo "Setting up envtest binaries for Kubernetes version $(ENVTEST_K8S_VERSION)..."
	@"$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path || { \
		echo "Error: Failed to set up envtest binaries for version $(ENVTEST_K8S_VERSION)."; \
		exit 1; \
	}

.PHONY: envtest
envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
# golangci-lint embeds go/types from the toolchain that built it, so GOTOOLCHAIN
# at run time cannot rescue a binary that cannot parse the file in front of it.
# The contract lint runs over the dagweave checkout, so the builder has to be at
# least that module's go directive. The directive is read from there, not pinned,
# so a bump in dagweave carries here.
$(GOLANGCI_LINT): $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))
	@test -f .custom-gcl.yml && { \
		echo "Building custom golangci-lint with plugins..." && \
		$(GOLANGCI_LINT) custom --destination $(LOCALBIN) --name golangci-lint-custom && \
		mv -f $(LOCALBIN)/golangci-lint-custom $(GOLANGCI_LINT); \
	} || true

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] && [ "$$(readlink -- "$(1)" 2>/dev/null)" = "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f "$(1)" ;\
GOBIN="$(LOCALBIN)" GOTOOLCHAIN="$(TOOL_GOTOOLCHAIN)" go install $${package} ;\
mv "$(LOCALBIN)/$$(basename "$(1)")" "$(1)-$(3)" ;\
} ;\
ln -sf "$$(realpath "$(1)-$(3)")" "$(1)"
endef

define gomodver
$(shell go list -m -f '{{if .Replace}}{{.Replace.Version}}{{else}}{{.Version}}{{end}}' $(1) 2>/dev/null)
endef

##@ Local Dev Cluster (k3d + Argo Workflows)

# Local k3d cluster used for integration/e2e testing against a real Argo
# Workflows install. Assumes k3d, kubectl and helm are on PATH (provided by the
# nix devshell) and a running Docker daemon.
K3D_CLUSTER ?= connector-dev
# Keep in step with hack/enrol-cluster-test.sh, which installs this tag and then
# proves a connector enrols against it. This is not go.mod's version: go.mod pins a
# Go client library and this installs a server, and they move separately.
ARGO_VERSION ?= v4.1.8
ARGO_NAMESPACE ?= argo

.PHONY: k3d-up
k3d-up: ## Create the local k3d cluster and install pinned Argo Workflows.
	k3d cluster create $(K3D_CLUSTER) --wait
	kubectl create namespace $(ARGO_NAMESPACE) || true
# Server-side: the v4 CRDs are megabytes each and blow the 256kB annotation cap a client-side apply writes.
	kubectl apply --server-side -n $(ARGO_NAMESPACE) -f https://github.com/argoproj/argo-workflows/releases/download/$(ARGO_VERSION)/quick-start-minimal.yaml
	kubectl rollout status -n $(ARGO_NAMESPACE) deploy/workflow-controller --timeout=300s
	kubectl rollout status -n $(ARGO_NAMESPACE) deploy/argo-server --timeout=300s

.PHONY: k3d-down
k3d-down: ## Delete the local k3d cluster.
	k3d cluster delete $(K3D_CLUSTER)

.PHONY: e2e
e2e: ## Run end-to-end tests against the local k3d cluster (placeholder).
	@echo "e2e: TODO"

##@ Protobuf / Connect Contract

.PHONY: proto-lint
proto-lint: ## Lint the connector<->dagweave proto contract with buf.
	buf lint

.PHONY: proto-gen
proto-gen: ## Generate Go + connect-go code from the proto contract into gen/.
	buf generate

.PHONY: proto
proto: proto-lint proto-gen ## Lint then generate the proto contract.

# Resolved by the same script as the contract test, so the two cannot disagree about which dagweave they mean.
.PHONY: proto-drift
proto-drift: ## Fail if dagweave's vendored copy of these protos differs from ours. Pass DAGWEAVE_DIR=<checkout>; fails without one.
	@dagweave="$$($(CONTRACT_WORKSPACE))"; \
	diff -ru proto/dagweave "$$dagweave/proto/dagweave" || { \
		echo "proto-drift: dagweave's copy differs from ours (diff above)." \
			"This repo owns these files: copy the tree over there, then move its go.mod require of github.com/dagweave/connector and its CONNECTOR_REF to the same commit." >&2; \
		exit 1; \
	}

##@ Helm Chart

# Hand-authored production Helm chart (HA defaults, per-feature RBAC gating).
HELM ?= helm
CHART_DIR ?= charts/connector
# Values required for lint/template to pass the chart's own guards. Override for
# real installs. HELM_ARGS lets callers append e.g. --set features.logs=false.
HELM_TEST_VALUES ?= --set connectorConfig.dagweaveEndpoint=https://api.dagweave.example --set-string enrollment.token=example-token --set image.tag=v0.0.0-test
HELM_ARGS ?=
# Helm's own crds/ directory, not templates/. Helm installs what is here in a
# separate phase and waits for establishment before it renders a single template,
# which is the only ordering that lets the chart's own ConnectorConfig resolve on
# a cluster that has never seen these types. Files here are plain YAML: Helm does
# not template them, so no {{ }} may appear.
CHART_CRD_DIR ?= $(CHART_DIR)/crds

# They are generated from the bases because a hand-maintained copy can drift and prune live fields.
.PHONY: helm-crds
helm-crds: ## Regenerate the chart's CRD copies from config/crd/bases.
	@for base in config/crd/bases/*.yaml; do \
	  sed -e '1{/^---$$/d}' -e '/^  annotations:$$/a\    "helm.sh/resource-policy": keep' "$$base" \
	    > "$(CHART_CRD_DIR)/$$(basename $$base | sed 's/^connector\.dagweave\.com_//')"; \
	done

.PHONY: helm-crds-check
helm-crds-check: ## Fail if the chart's CRD copies have drifted off config/crd/bases.
	@tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	$(MAKE) --no-print-directory helm-crds CHART_CRD_DIR="$$tmp"; \
	diff -ru $(CHART_CRD_DIR) "$$tmp" \
	  || { echo "chart CRDs have drifted off config/crd/bases; run 'make helm-crds' and commit"; exit 1; }

# Not part of `check`: it needs a docker daemon and builds an image and a cluster,
# which takes minutes. It is the gate for a chart change, as
# source-integration-test is for a source driver.
.PHONY: chart-cluster-test
chart-cluster-test: ## Install the chart on a throwaway k3d cluster and check its RBAC lets the connector reach the network. Fails without docker.
	./hack/chart-cluster-test.sh

.PHONY: enrol-cluster-test
enrol-cluster-test: ## Watch a connector enrol for real: a dagweave from DAGWEAVE_DIR, a throwaway cluster, TLS, and a row that has to read online. Needs docker.
	./hack/enrol-cluster-test.sh

.PHONY: helm-lint
helm-lint: helm-crds-check ## Lint the connector Helm chart.
	$(HELM) lint $(CHART_DIR) $(HELM_TEST_VALUES) $(HELM_ARGS)

.PHONY: helm-template
helm-template: ## Render the connector Helm chart to stdout.
	$(HELM) template connector $(CHART_DIR) $(HELM_TEST_VALUES) $(HELM_ARGS)
