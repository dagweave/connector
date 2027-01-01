# dagweave connector

The connector is an in-cluster Kubernetes operator that bridges your
[Argo Workflows](https://argoproj.github.io/workflows/) instances to the
[dagweave](https://github.com/dagweave/dagweave) control plane. It lets dagweave
submit and manage workflows and collect their status, logs and artifacts. dagweave
needs no inbound access to your cluster: the connector opens a single outbound
channel and every connection runs over it. The one exception is opt-in and never
leaves the cluster: the OTLP trace receiver described in
`charts/connector/README.md`.

## How it works

```
   your cluster                                        dagweave
 ┌───────────────────────────────────────┐         ┌──────────────┐
 │  connector (operator, HA via leader    │         │              │
 │  election)                             │         │              │
 │   ├─ ConnectorConfig / ArgoConnection  │ Connect │              │
 │   │    CRDs (config only)              │ /proto  │  Enrollment  │
 │   ├─ outbound channel ─────────────────┼────────▶│  Connector   │
 │   │    Commands ▼   ReportStatus ▲     │outbound │  services    │
 │   │    Heartbeat ↕                     │  only   │              │
 │   ├─ executor → Argo CRDs              │         │              │
 │   └─ status watcher → Argo objects     │         └──────────────┘
 │                                        │
 │  Argo Workflows (one or more installs) │
 │  Vector DaemonSet ──▶ your log sink     │
 │  workflow artifacts ──▶ your S3        │
 └───────────────────────────────────────┘
```

- **Outbound-only.** The connector is always the client. It initiates every
  connection to dagweave over a Connect channel, and your cluster never accepts
  inbound traffic. dagweave pushes work down the connector-opened `Commands`
  stream and receives results up the `ReportStatus` stream.
- **Rides on Argo's own CRDs.** dagweave ships already-compiled Argo manifests
  (Workflow / WorkflowTemplate / CronWorkflow) as YAML; the connector applies
  them verbatim and Argo's controller runs them. The connector's own CRDs
  (`ConnectorConfig`, `ArgoConnection`) carry configuration only. There is no
  connector-specific "run" CRD, so the connector follows Argo's schema.
- **HA via leader election.** The manager runs `replicaCount` replicas
  (default 2) in active/standby. The outbound channel and status watcher run only
  on the elected leader, so there is a single writer. Two replicas both
  dispatching would submit duplicate workflow runs.
- **Toggleable features with least-privilege RBAC.** Four independent features
  (`submit`, `status`, `logs`, `artifacts`) each gate a block of ClusterRole
  rules in the Helm chart. Disable a feature and its permissions are never
  installed.
- **Multi-instance and multi-cluster.** Argo is often installed per namespace, so
  one cluster can host several Argo instances; each is modelled by its own
  `ArgoConnection` CR, and commands and status are routed and feature-gated per
  connection. For multiple clusters, install one connector per cluster; dagweave
  aggregates across them. There is no cross-cluster routing inside a connector.
- **Artifacts are referenced, never proxied.** Workflow artifacts stay in your
  own S3 (or S3-compatible) store. The connector is given scoped read
  credentials and mints short-lived presigned GET URLs. It never reads or copies
  the bytes.
- **Logs ship straight to your sink.** When `logs` is enabled the chart
  deploys a Vector DaemonSet that tails Argo pod logs and writes them to a
  sink you own (console / S3 / Loki / HTTP). Log bytes never pass through
  dagweave.

For the full design and rationale see [docs/architecture.md](docs/architecture.md).

## Install

The connector ships as a Helm chart in [`charts/connector`](charts/connector).

```bash
helm install connector oci://ghcr.io/dagweave/oss/connector --version <chart-version> \
  --namespace connector-system --create-namespace \
  --set connectorConfig.dagweaveEndpoint=https://dagweave.example.com \
  --set-string enrollment.token=<one-time-enrollment-token>
```

Install the published chart, not `charts/connector` from a checkout. The release
stamps the image tag it built into the chart it publishes, and the copy in git has
no build behind it, so it names no image and refuses to render until you add
`--set image.tag=` or `--set image.digest=` yourself.

The chart installs the operator with HA defaults, the two CRDs, per-feature RBAC,
the `ConnectorConfig` singleton, the enrollment Secret and an `ArgoConnection` that
serves the `argo` namespace. Paste the one-time enrollment token from the dagweave
UI within a day of issuing it; the connector trades it for a durable identity and
keeps its keypair in an identity Secret it creates, never in the token Secret. Later
upgrades do not need the token again. See the [chart README](charts/connector/README.md)
for every value, feature-gating details and the Vector log pipeline.

To serve other namespaces, set them on the chart:

```bash
--set 'argoConnection.namespaces={team-a,team-b}'
```

A second Argo Workflows instance in the same cluster needs an `ArgoConnection` of
its own, with its own `argoInstanceID` and namespaces that do not overlap. Apply
that one yourself.

## Develop

Tooling (Go, kubebuilder, k3d, kubectl, helm, buf and the protoc plugins) is
pinned in the Nix flake devshell. It is not expected to be on your host PATH.

With direnv:

```bash
direnv allow      # loads the devshell on cd
make build
make test
```

Or without direnv, prefix commands with `nix develop --command`:

```bash
nix develop --command bash -c 'make build'
nix develop --command bash -c 'make test'
```

Common targets:

```bash
make build         # build the manager binary
make test          # unit + envtest tests
make proto         # buf lint + generate the connector<->dagweave contract
make helm-lint     # lint the Helm chart
make k3d-up        # create a local k3d cluster + install pinned Argo Workflows
make k3d-down      # delete the local k3d cluster
```

> Note: `make test` uses controller-runtime's envtest. On NixOS the flake points
> `KUBEBUILDER_ASSETS` at native kube-apiserver/etcd derivations, because the
> binaries `setup-envtest` downloads do not run on NixOS. For integration testing
> against a real cluster use `make k3d-up`.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the full dev workflow, and
[`cmd/mockdagweave`](cmd/mockdagweave) for the in-memory dagweave stub the tests
and local runs point at.

## Releasing

A release is a git tag, `v` followed by the chart version in
`charts/connector/Chart.yaml`. The tag pushes the image `ghcr.io/dagweave/oss/connector`
under that tag and `latest`, signed with cosign, and the chart to
`oci://ghcr.io/dagweave/oss`. A merge to `main` runs the checks and publishes nothing.

The tests (`make test`, which ends in the contract test against a real dagweave)
and the lint (`make lint`) run first. If either fails, the tag publishes no image
and no chart.

To cut a release:

```bash
# 1. bump version in charts/connector/Chart.yaml, e.g. 0.3.0 -> 0.4.0, and merge it
# 2. tag the merge commit with the same number, prefixed v
git tag v0.4.0 && git push origin v0.4.0
```

The release refuses to run if the tag and `Chart.yaml`'s `version` disagree, or if
the image tag or the chart version already exists in the registry. It checks all
three before it pushes anything, so a re-run, a moved tag or a forgotten bump
cannot redefine a version someone has installed. To recover, bump `Chart.yaml`,
tag again, higher.

Once the image and chart are published, the tag also creates the GitHub release
page, with generated notes. A page written by hand first is kept.

Publishing a release page is a rollout. Self-hosted dagweave servers with no pinned
connector version (`CONNECTOR_TARGET_VERSION` unset) check the latest release every
15 minutes and move their connectors to it, except those with self-update off or an
image pinned by digest. Nothing checks that the image exists first, so publish a page
by hand only once the tag's image is in the registry.

The image tag and the version a connector reports back to dagweave are one string,
so `v0.4.0` in the registry is `v0.4.0` on the heartbeat. See
[CONTRIBUTING.md](CONTRIBUTING.md#helm-chart) and the chart's
[image pinning notes](charts/connector/README.md#image-versions-and-pinning).

## Documentation

- [docs/architecture.md](docs/architecture.md): design and rationale.
- [docs/contract.md](docs/contract.md): the connector⇄dagweave proto/Connect API
  reference (for implementers of the dagweave side).
- [docs/security.md](docs/security.md): the security model: enrollment, signed
  assertions, least-privilege RBAC, secret handling.
- [charts/connector/README.md](charts/connector/README.md): Helm chart reference.

## License

GNU Affero General Public License, version 3. See [LICENSE](LICENSE). Contributors accept the [CLA](CLA.md) by ticking its box in each pull request.
