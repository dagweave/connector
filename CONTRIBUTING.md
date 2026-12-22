# Contributing

Thanks for working on the dagweave connector. This document covers the dev
environment, the build/test/lint loop, how the generated code works, and what a
PR needs to land.

## Dev environment

All tooling is pinned in the Nix flake devshell (`flake.nix`): Go, gopls,
kubebuilder, kustomize, buf and the `protoc-gen-go` / `protoc-gen-connect-go`
plugins, k3d, kubectl, helm and docker-client. None of it needs to be on your
host PATH.

With direnv (recommended):

```bash
direnv allow      # loads the devshell on cd into the repo
```

Without direnv, prefix each command with `nix develop --command`:

```bash
nix develop --command bash -c 'make build'
```

The shell also exports `KUBEBUILDER_ASSETS`, pointing envtest at native NixOS
kube-apiserver/etcd derivations, because the apiserver/etcd binaries that
`setup-envtest` downloads are not patched for NixOS and will not run. On a non-NixOS host the standard `setup-envtest` download
path also works.

## Build, test, lint

```bash
make build         # go build the manager binary into bin/manager
make test          # manifests + generate + fmt + vet, then go test ./... with envtest
make fmt vet       # formatting and go vet on their own
make lint          # golangci-lint (a custom build with plugins, see the Makefile)
make lint-fix      # golangci-lint with --fix
make contract-test # the connector against a real dagweave; needs one checked out
make source-integration-test # the source drivers against a real Postgres and object store
```

`make test` runs the unit tests plus the envtest-backed controller tests
(the status watcher and the two reconcilers have envtest suites). If envtest
cannot start on your machine, the pure unit tests still run under
`go test ./...`.

For integration testing against a real Argo Workflows install:

```bash
make k3d-up        # create the k3d cluster + install pinned Argo Workflows
make k3d-down      # tear it down
```

`cmd/mockdagweave` is an in-memory stand-in for the dagweave backend
([github.com/dagweave/dagweave](https://github.com/dagweave/dagweave)). It serves the Enrollment and Connector Connect handlers plus
`GET /healthz`, records what it receives, and lets a test enqueue commands to
stream down. Point the connector at it for local end-to-end runs.

### The contract test

`test/contract` is a separate Go module that runs the real Runner against the
real dagweave handler, so it is the only gate that sees the two repos disagree.
`make test` ends in it and `make lint` lints it, so both need a dagweave checkout on
disk:

```bash
make contract-test                              # uses ../dagweave
make contract-test DAGWEAVE_DIR=/path/to/dagweave
```

There is no skip. The target fails if the checkout is missing, if it is not the
dagweave module, or if the default `../dagweave` would be a guess from a linked
worktree, where it is whichever checkout happens to sit beside you.

The path it settled on and its revision are printed on every run, and
`hack/contract-workspace.sh` pins them in a generated `test/contract/go.work`
that is not committed. Running `go test` in that directory by hand will not
start, because nothing says which dagweave to test against.

### The source integration suites

`internal/source` reads your own Postgres and object store, and the
read-only, no-injection, scoped-to-the-prefix guarantees it makes are only
provable against a real server. Both suites start their own throwaway
container (`postgres:18` and a pinned `pgsty/silo`, a MinIO fork), seed a fixture, and remove
the container in `t.Cleanup`. They need docker and nothing else.

```bash
make source-integration-test                        # both, and what `make test` runs
go test -tags pg_integration ./internal/source/ -v   # just the Postgres one
go test -tags s3_integration ./internal/source/ -v   # just the object-store one
```

The build tags keep the container starts out of a plain `go test ./...`, and
`make test` ends in the target so they still run. Asking for a tag is asking for
the service, so no docker is a failure, not a skip.

## CRDs and generated code

Two kinds of code are generated. Never hand-edit the generated output.

**Kubebuilder / controller-gen.** The API types live in `api/v1alpha1`
(`ArgoConnection`, `ConnectorConfig`). Their DeepCopy methods
(`zz_generated.deepcopy.go`), the CRD YAML and the RBAC role are generated from
the Go types and their `+kubebuilder:` marker comments:

```bash
make generate      # regenerate DeepCopy methods after changing api/ types
make manifests     # regenerate CRDs + ClusterRole from +kubebuilder markers
```

`make build` and `make test` run both for you, so a stale generated file shows
up as a diff.

**Proto / Connect.** The connector⇄dagweave contract lives in
`proto/dagweave/connector/v1` (`common.proto`, `connector.proto`,
`enrollment.proto`). Generated Go and Connect stubs land in `gen/` via buf,
configured by `buf.yaml` (lint + module) and `buf.gen.yaml` (plugins, managed Go
package prefix):

```bash
make proto-lint    # buf lint
make proto-gen     # buf generate into gen/
make proto         # both
```

If you change a `.proto`, run `make proto` and commit the regenerated `gen/`
files in the same change. See [docs/contract.md](docs/contract.md) for the
contract reference and [docs/architecture.md](docs/architecture.md) for how the
pieces fit together.

## Helm chart

The chart in `charts/connector` is hand-authored (not scaffolded), with HA
defaults and per-feature RBAC gating. Lint and render it with test values:

```bash
make helm-lint     # helm lint with the chart's required guards satisfied
make helm-template # render to stdout; append overrides via HELM_ARGS=
```

If you touch anything under `charts/connector`, bump `version` in its `Chart.yaml`
in the same PR. Releases are cut from a `v*` git tag, and the bump has to land
before the tag: the release refuses to run if the tag and `Chart.yaml` disagree or
if that version is already in the registry. See the
[releasing section](README.md#releasing) of the README.

The chart's `crds/*.yaml` are generated from `config/crd/bases` by
`make helm-crds`, which `make manifests` runs for you. `make helm-lint` fails if
they have drifted. Do not hand-edit them: a stale copy prunes live fields.

## Pull requests

Before opening a PR, make sure:

- Tests pass: `make test`.
- The proto contract lints: `make proto-lint` (and `gen/` is regenerated if you
  touched a `.proto`).
- The chart lints: `make helm-lint` (and re-render if you touched a template).
- If chart files changed, `version` in `charts/connector/Chart.yaml` is bumped.
  The release tag has to match it, so an unbumped chart cannot be released.
- Generated files are committed and in sync. `make check` regenerates
  `zz_generated.deepcopy.go` and the `config/` and chart CRDs, then fails on any
  difference. Nothing checks `gen/`, which comes from buf, so regenerate it
  yourself when you touch a `.proto`.
- New behavior has tests. The codebase leans on table-driven unit tests plus
  envtest for controller behavior; match that.
- Source files keep the AGPL-3.0 license header (see any existing `.go` file).
- The CLA box in the pull request description is ticked, which means you accept
  [CLA.md](CLA.md) for that contribution and every later one. Until you tick it the
  `cla` status stays pending and the pull request cannot merge.

Keep changes surgical and match the surrounding style. The proto files and the
chart README are the source of truth for the external contract and install
surface. If a change affects either, update the docs in the same PR.
