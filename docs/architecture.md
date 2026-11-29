# Architecture

This document describes how the connector is built and why. It reflects the
packages under `internal/`, the CRDs in `api/v1alpha1`, the proto contract in
`proto/dagweave/connector/v1`, and the Helm chart in `charts/connector`.

## The problem

dagweave is a control plane. You run Argo Workflows in your own Kubernetes
clusters. dagweave submits and manages workflows there and pulls back status, logs
and artifacts, but it must not require you to open your cluster to inbound
traffic, and it must not become a custodian of your bulk data (logs and artifacts
can be large and sensitive).

The connector is the in-cluster agent that makes this possible.

## Topology: outbound-only

The connector is always the client. It opens every connection to dagweave, and
your cluster never accepts an inbound connection from dagweave. Everything else
follows from this constraint.

The usual direction is therefore inverted. dagweave needs to push
work into the cluster, but it cannot dial in. So the connector opens a long-lived
server-stream (`ConnectorService.Commands`) and holds it; dagweave streams
`Command` messages down that connector-initiated stream as work arrives. Results
flow up a separate client-stream (`ReportStatus`), and a `Heartbeat` unary call
ticks in the background for liveness and serving topology. On any drop the
connector reconnects with jittered exponential backoff and reopens the streams,
keeping the same enrolled identity.

This lives in `internal/channel`. The `Runner` (a controller-runtime
`manager.Runnable`) owns the whole loop: enroll once, open the streams, dispatch
each command through the executor, report each outcome, reconnect on failure. The
backoff is in `backoff.go` (equal jitter: half the delay fixed so it still grows,
half random to de-synchronise replicas).

Two things listen, both off unless asked for, and neither changes the
outbound-only rule: each is a `ClusterIP`, the chart has no `Ingress` template
and no service-type value, and dagweave still cannot dial in.

`otlpReceiver.enabled` starts a gRPC OTLP trace receiver (`internal/otlp`) so
Argo can export its spans to the connector when you run no collector. Pods
inside the same cluster can then reach a connector port that takes no
credentials, since OTLP carries none. The exposure is bounded: the reply is
empty, the only reachable state is a duration on a node id, and every buffer is
fixed-size. `otlpReceiver.networkPolicy` narrows the source for operators who
want that.

`logForwarder.enabled` starts the log forwarder (`internal/logfwd`), which is
how logs reach dagweave-hosted storage. Vector's loki sink pushes batches at it,
and it forwards each one to `POST /api/logs/push` carrying a freshly minted
EdDSA assertion under the connector's enrolled identity. Vector cannot sign one
and the connector holds the key, so the connector sits in the path. It is a relay,
not a queue: dagweave's status comes back untouched
so Vector's own retry and disk buffer stay in charge of an unshipped batch, and
nothing here parses, splits or counts what it forwards.

## Operator model: config CRDs vs Argo CRDs

The connector is a Kubebuilder operator, but it does not model workflow runs as
its own custom resources. There are two kinds of CRD in play and only one of them
belongs to the connector.

**Connector CRDs (`api/v1alpha1`) carry configuration only.**

- `ConnectorConfig` is a cluster-scoped singleton. It holds the dagweave endpoint,
  a reference to the enrollment Secret, default feature toggles and self-update
  settings. Its reconciler (`internal/controller/connectorconfig_controller.go`)
  validates the config and records a `Ready` condition.
- `ArgoConnection` models one Argo Workflows instance the connector serves: its
  `argoInstanceID`, the namespaces it covers, its per-connection feature toggles,
  and optional Secret references for the offload database and the artifact repo.
  Its reconciler validates the connection and records enabled features.

**Argo's own CRDs carry the running workflows.** When dagweave wants a workflow
run, it compiles the Workflow / WorkflowTemplate / CronWorkflow manifest itself
and ships the YAML bytes in a `Command`. The connector applies those bytes
verbatim to the cluster, and Argo's controller executes them. The connector's
manager scheme registers Argo's types (`internal/argo`, pinned to
argo-workflows/v4 v4.1.6) so its client can decode and
apply them.

Riding on Argo's CRDs keeps the connector a thin apply-shim: it never re-models
Workflow schema in proto, so it follows Argo's schema, and you see
ordinary Argo objects you can inspect with `argo`/`kubectl` as usual.

## The executor

`internal/executor` turns a `Command` into a cluster mutation.

- **Submit** creates a `Workflow` object (not idempotent: a repeat submit of the
  same name yields `AlreadyExists`, which is passed back to dagweave).
- **Apply** (WorkflowTemplate / CronWorkflow) uses server-side apply with a stable
  field manager (`dagweave-connector`), so repeated applies of the same compiled
  bytes converge. A pre-flight Get only classifies created-vs-updated.
- **Delete** is idempotent: a missing object is treated as success.

The manifest namespace is forced to the command's `ResourceTarget.namespace`, so a
run always lands where dagweave aimed it regardless of any namespace baked into the
compiled YAML.

Before any mutation the executor resolves the command's target to the serving
`ArgoConnection` (see routing below) and refuses unless that connection has the
`submit` feature enabled. Feature gating is per connection, not global.

## The Connect/proto contract

The wire contract is Connect (connectrpc.com/connect) over the proto in
`proto/dagweave/connector/v1`. Two services:

- `EnrollmentService.Enroll`: the one-time, unauthenticated bootstrap.
- `ConnectorService.Commands / ReportStatus / Heartbeat`: the persistent channel,
  authenticated on every call.

Full message-level reference is in [contract.md](contract.md). `internal/mockdagweave`
is a reference server-side implementation of both services (used by tests and local
runs), and shows what the dagweave side must implement.

## Authentication: enrollment + Ed25519 signed assertions

Auth lives in `internal/auth` and is Kubernetes-free at its core (pure
keypair and token functions; Secret I/O is separated into `secret.go`).

1. **Enrollment.** You paste a one-time enrollment token (issued in the
   dagweave UI) into the enrollment Secret. On first start the connector generates
   an Ed25519 keypair, saves it in an identity Secret of its own (`SaveIdentity`), and calls
   `Enroll` with the token, its public key, the cluster id and its version.
   dagweave records the public key and returns a durable `connector_id`. Enrollment
   is idempotent for a given token.
2. **Ongoing auth.** Every `ConnectorService` call carries a short-lived signed
   assertion: a JWT signed with EdDSA (Ed25519), `sub = connector_id`, `aud =
   dagweave-connector`, 5-minute TTL by default. A client interceptor
   (`interceptor.go`) mints a fresh one and attaches `Authorization: Bearer <jwt>`
   to every outbound unary and streaming RPC. dagweave verifies the signature
   against the public key it stored at enrollment (`VerifyAssertion`, with the
   reference verifier in `mockdagweave/verifier.go`).

dagweave only ever holds the public key. The private key never leaves the cluster.
See [security.md](security.md) for the threat model.

## HA and leader election

The manager runs multiple replicas (chart default `replicaCount: 2`) with
`--leader-elect`. The outbound channel `Runner` and the status `Watcher`'s
controllers run only on the elected leader. The `Runner` is a plain
`manager.Runnable` (not a `LeaderElectionRunnable`), and the status controllers are
ordinary controller-runtime controllers, and the manager gates both on
leadership. This gives dagweave a single writer: two replicas both
dispatching would submit duplicate workflow runs. The standby is a hot spare that
takes over on leader loss and reconnects/reconciles from scratch (the streams and
watches are level-triggered, so state is rebuilt, not replayed).

## Feature gating and RBAC

Four independent features, defined in `internal/features` and mirrored in the CRD
`FeatureToggles`:

| Feature     | What it does                                                        |
| ----------- | ------------------------------------------------------------------- |
| `submit`    | apply/submit/delete Argo Workflow / WorkflowTemplate / CronWorkflow |
| `status`    | watch Argo objects and report status back to dagweave               |
| `logs`      | ship Argo pod logs to your sink (Vector DaemonSet)                  |
| `artifacts` | resolve + presign workflow artifacts from your S3                   |

Two layers enforce a toggle:

- **In-code, per connection.** The executor checks `submit` on the serving
  `ArgoConnection` before mutating; the status watcher checks `status` (and
  `artifacts`) per connection before reporting. Two Argo instances with different
  feature sets are honoured independently.
- **In the chart, least-privilege RBAC.** Each feature gates a block of ClusterRole
  rules. Disable `status` and the `pods` permission is never installed;
  disable `artifacts` and `secrets` read is never installed; and so on. The
  connector's own-CRD rules and the leader-election Role are always present. See the
  [chart README](../charts/connector/README.md) for the exact rule-to-feature map.

The in-code check is per-connection policy. The RBAC gate means a disabled
feature's permissions do not exist in the cluster, so a bug or a compromise cannot
exercise a capability you switched off.

## Routing: multi-instance and multi-cluster

Argo is frequently installed per namespace, so one cluster can host several
independent Argo instances. Each is modelled by its own `ArgoConnection`, and every
`ResourceTarget` / `WorkflowRef` on the wire carries an `argo_instance_id` alongside
the namespace to disambiguate.

`internal/executor/resolver.go` maps a target to exactly one `ArgoConnection`:
filter by `argoInstanceID` (an unknown id is a distinct error from "namespace not
served"), then by namespace membership (an empty `namespaces` list serves all).
Zero matches is an error; more than one is an ambiguous-match error signalling
overlapping specs an operator must fix.

Multi-cluster is handled by installing one connector per cluster. dagweave
aggregates across connectors. There is no cross-cluster routing inside
a connector: a resolver only ever sees its own cluster's `ArgoConnection`s.

## Status reporting and DB offload

`internal/status` is the `status` feature. It plays two roles sharing one sink:

- As the channel's `StatusReporter`, `Watcher.ReportDispatch` emits the immediate
  ack for each dispatched command (ERROR on dispatch failure, else PENDING) and
  remembers the command id keyed by the created workflow's UID, so later phase
  transitions carry the correlation. It also captures the session's `StatusSink`.
- As a controller-runtime watch, the `Watcher` reconciles Argo `Workflow`
  objects across every served namespace. Each add/update maps the
  object's status to a `StatusUpdate` and pushes it onto the captured sink. Because
  the watch is level-triggered it also reports runs you started directly in
  Argo, not just ones dagweave dispatched.

Mapping (`mapping.go`) normalises Argo's string phases into the closed
`WorkflowPhase` enum, converts timestamps, and compacts the node tree into
`NodeStatus` summaries in a deterministic (id-sorted) order. CronWorkflows are not
reported: dagweave adopts every report without a command id as a run, so a schedule
would show up as a run that never ends, or as a failed one once its stopStrategy
stops it. Their runs are child Workflows the watcher already covers.

**DB offload.** Argo offloads large workflow node status to a SQL database instead
of keeping it inline, clearing `status.nodes` and setting
`status.offloadNodeStatusVersion`. When a workflow is offloaded and its
`ArgoConnection` has a `databaseOffloadRef`, the watcher reads the node status back
from Argo's own Postgres offload table (`offload.go`, addressing the row by
`clustername`/`uid`/`version`) and merges it into the update. A failed offload read
is logged and does not stall reporting: phase, message and timings still go out.

The read needs a password. Argo 4.1 can instead reach its persistence database on a
token minted from the controller pod's cloud credential, via
`persistence.postgresql.awsRDSToken` (AWS RDS IAM) or `.azureToken` (Entra ID). The
connector has no cloud credential of its own, so on a cluster that has made that
move there is nothing for it to authenticate with and offloaded runs cannot get
their node detail back. That case is refused where the DSN is assembled, so no
connection is dialled with an empty password, and each affected run carries the reason on its
own status message. Supporting it would mean the AWS and Azure SDKs in the connector
plus a workload identity on its ServiceAccount, and a second cloud principal for the
operator to grant on the database. That is a deployment change, so it is not
supported.

Sending the whole workflow state up to dagweave lets the dagweave UI stay fast
without round-tripping to your cluster for every view.

## Artifacts: reference, presign, never proxy

`internal/artifacts` is the `artifacts` feature. Artifacts stay in your own
object store (S3 or an S3-compatible service like MinIO). The connector is given
scoped read credentials via the `ArgoConnection`'s `artifactRepoRef` Secret and mints
short-lived presigned GET URLs (minio-go, default 1-hour TTL). Presigning with static
credentials is a pure local HMAC computation. No network call is made to produce a
URL, so the connector never reads, copies or proxies artifact bytes. dagweave later
downloads directly from your store using the presigned URL.

`extract.go` pulls S3 output artifacts out of a workflow's nodes into `ArtifactRef`s.
Refs for declared S3 artifacts are always emitted (so dagweave learns the artifact
exists) with bucket/key; a presigned URL is attached only when the `artifacts`
feature is on and the repo Secret resolves. Only S3 artifacts are surfaced today;
other Argo repositories (GCS, OSS, Azure, HTTP, Git) are skipped because
`ArtifactRef` models an S3 location.

## Logs: Vector DaemonSet to your sink

Log collection is a chart concern, not connector-manager code. When `features.logs`
is enabled the chart deploys a Vector DaemonSet (one pod per node, control-plane
nodes excluded) that tails Argo Workflows pod logs (filtered to pods carrying the
`workflows.argoproj.io/workflow` label) and ships them to a sink you own
(`console`/`s3`/`loki`/`http`). Log bytes are written straight to your
backend and never pass through dagweave, as with artifacts. The exception is
when you ask dagweave to store your logs with `logForwarder.enabled` (off by
default): then the bytes go through the connector, because it is the only thing in
the cluster holding a key dagweave will accept a push from. See the [chart README](../charts/connector/README.md)
for the pipeline and sink options.

When the `logs` feature is on and the `ArgoConnection` sets `spec.logSink`, each
`StatusUpdate` carries `LogRef`s that point dagweave at where a node's logs landed.
The `s3` sink gets an `s3://` location. The other sinks have no per-node
location, so their refs carry a node id and an empty location.

## Process wiring

`cmd/main.go` assembles it all: register the connector and Argo schemes, start the
`ArgoConnection` and `ConnectorConfig` reconcilers, set up the status `Watcher` (with
an artifacts `Resolver`), and add the channel `Runner` with an `Executor` backed by a
`ClientResolver`. The `Runner` and the watch controllers are leader-gated; the
reconcilers run on every replica. Health/readiness probes are plain pings.
