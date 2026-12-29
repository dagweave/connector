# The connector⇄dagweave contract

This is the reference for the API between the in-cluster connector and the
dagweave backend. It is derived from the proto in
`proto/dagweave/connector/v1` (`common.proto`, `connector.proto`,
`enrollment.proto`). A server on the other end of this channel has to
implement it.

The transport is [Connect](https://connectrpc.com); the connector uses the
generated `connectorv1connect` clients. `internal/mockdagweave` is a working
reference implementation of the server side (both services plus the auth
interceptor). Read it alongside this document.

## Direction and roles

The connector is always the client. It opens every connection outbound, so the
cluster never accepts inbound traffic. Within that constraint the logical
flow is:

```
Enroll (once, unauthenticated)
   └─▶ connector_id

ConnectorService (persistent, every call carries a signed assertion)
   Commands       server-stream:  dagweave ──Command──▶ connector   (work down)
   ReportStatus   client-stream:  connector ──StatusUpdate──▶ dagweave (results up)
   Heartbeat      unary:          connector ⇄ dagweave           (liveness/topology)
```

`package dagweave.connector.v1`; Go package
`github.com/dagweave/connector/gen/dagweave/connector/v1` (alias `connectorv1`).

## EnrollmentService

The one-time bootstrap that turns a fresh install into a known identity. It runs
before the persistent channel and is **unauthenticated**: it is the bootstrap, so
it carries no assertion.

### `Enroll(EnrollRequest) → EnrollResponse`

Exchanges a one-time token plus the connector's public key for a durable
`connector_id`. Idempotent for a given token: a second call with an
already-redeemed token should return the same `connector_id`, not mint a new one.

**EnrollRequest**

| Field                  | Type    | Notes |
| ---------------------- | ------- | ----- |
| `enrollment_token`     | string  | One-time token issued by dagweave and pasted into connector config. Consumed on first success, and expires 24 hours after dagweave mints it. |
| `connector_public_key` | bytes   | The connector's Ed25519 public key (raw 32 bytes). dagweave records it and later verifies signed assertions against it. |
| `cluster_id`           | string  | Stable id for the cluster, chosen by the operator. |
| `connector_version`    | string  | Connector build version (semver or git describe). Recorded for support / self-update. |

**EnrollResponse**

| Field          | Type   | Notes |
| -------------- | ------ | ----- |
| `connector_id` | string | Durable id dagweave assigns. Echoed on every later call. Empty when `accepted=false`. |
| `accepted`     | bool   | Whether enrollment succeeded. |
| `message`      | string | Human-readable detail: a welcome note on success, the rejection reason on failure. Safe to log. |

## ConnectorService

The persistent, connector-initiated channel. **Every RPC here must carry a valid
signed assertion** (`Authorization: Bearer <jwt>`, EdDSA, verified against the key
registered at enrollment). See [security.md](security.md).

### `Commands(CommandStreamRequest) → stream Command`

The outbound work channel. The connector opens it and holds it; dagweave streams
`Command`s down as work arrives. The stream stays open until either side closes it
or the connection drops, and the connector reconnects on drop.

**CommandStreamRequest**: `connector_id` (string) only; the stream is the payload.

**Command**

| Field        | Type   | Notes |
| ------------ | ------ | ----- |
| `command_id` | string | Correlation id. Echoed in `StatusUpdate.command_id`. |
| `payload`    | oneof  | Exactly one of the variants below. |

`payload` variants (each is applied verbatim by the connector's executor; see the
design note below):

| Variant                   | Message                 | Effect |
| ------------------------- | ----------------------- | ------ |
| `apply_workflow_template` | `ApplyWorkflowTemplate` | create-or-update a WorkflowTemplate (server-side apply) |
| `submit_workflow`         | `SubmitWorkflow`        | create a Workflow to start a run (not idempotent) |
| `apply_cron_workflow`     | `ApplyCronWorkflow`     | create-or-update a CronWorkflow (server-side apply) |
| `delete_resource`         | `DeleteResource`        | delete a previously applied resource (idempotent) |
| `list_resources`          | `ListResources`         | enumerate WorkflowTemplates and CronWorkflows in the target namespace, one page per command (a read, answered on `list_result`) |
| `list_source_items`       | `ListSourceItems`       | enumerate items in a connected data source so an author can pick a sample record, one page per command (a read, answered on `list_source_items_result`) |
| `get_source_item`         | `GetSourceItem`         | fetch ONE selected item from a connected data source, untruncated (a read, answered on `get_source_item_result`) |
| `get_connector_logs`      | `GetConnectorLogs`      | tail the connector's OWN log lines (a read, answered on `connector_logs_result`) |
| `ensure_run_identity`     | `EnsureRunIdentity`     | build the ServiceAccount, Role and RoleBinding a run executes as, from a permission template the operator wrote (idempotent) |
| `release_run_identity`    | `ReleaseRunIdentity`    | delete a run identity by name (idempotent) |
| `ensure_namespace`        | `EnsureNamespace`       | create the namespace a group's or a run's workloads live in, under the prefix the operator authorised (idempotent) |
| `release_namespace`       | `ReleaseNamespace`      | delete a namespace the connector created, and everything in it (idempotent) |
| `upload_run_artifact`     | `UploadRunArtifact`     | put one attached file into your own object store under `uploads/{namespace}/{uuid}/{filename}` and answer with the key (idempotent per `command_id`) |
| `fetch_artifact`          | `FetchArtifact`         | read one artifact a run produced back out of that store and answer with the bytes, so dagweave can serve them under its own headers |
| `renew_artifact_link`     | `RenewArtifactLink`     | sign a fresh presigned download URL for one object a run produced (a local computation, no read of the bytes) and answer with it and its expiry |

The first four messages have the same shape:

| Field           | Type             | Notes |
| --------------- | ---------------- | ----- |
| `target`        | `ResourceTarget` | where the command applies (namespace + argo instance) |
| `manifest_yaml` | bytes            | the already-compiled Argo manifest as YAML, applied verbatim |

`upload_run_artifact` is the only variant that writes anywhere other than the
Kubernetes API, so its message is shaped around that: `target`, a leaf `filename`
and the `content` bytes, and no field that could name a bucket, an endpoint, a
key or a credential. The store comes from the operator's `artifactRepoRef`
Secret, the connector builds the key, and content over 3 MiB is refused by name
because the bytes ride the command and `connectorSendMaxBytes` is 4 MiB. It is
gated by the target connection's `artifactUploads` feature, which is off on a
stock install and is a separate toggle from `artifacts`. Three more
gates sit alongside it, and all four belong to the operator: a connector built
with the write path wired at all, a connection serving the target, and that
connection having an `artifactRepoRef` to read credentials from.

`filename` has to be a leaf and is refused: a directory
separator, a bare `.` or `..`, a control byte, invalid UTF-8, or more than 255
bytes all fail before the store is touched, because trimming somebody's name
stores their file under one they did not type and cannot search for.
`target.namespace` is checked as a Kubernetes name for the same reason, since it
becomes a segment of the key.

Reply, `upload_run_artifact_result` (`UploadRunArtifactResult`): `ok`, `error`,
`bucket` and `key`. `key` is `uploads/{namespace}/{uuid}/{filename}`, the shape
Argo's own server writes, and it is the value dagweave sets on the workflow's
artifact argument. The uuid is derived from the namespace and the `command_id`
so a command redelivered after a reconnect rewrites the
same object instead of stranding a second copy under a key nobody references.
`ok` arrives only once the store has acknowledged the whole object, so an error
means nothing was written and there is no half-finished object for a workflow to
find. The store's own refusal is relayed here in full, where `fetch_artifact_result` flattens one: on this path every failure is fixed by
something the operator or the caller owns.

`fetch_artifact` is the read in the other direction and it does carry a location:
`target`, `s3_bucket`, `s3_key` and a `max_bytes` ceiling. The asymmetry with
`upload_run_artifact` exists because a key belongs to a run, and the run's
Workflow is usually collected long before anyone opens its artifacts, so the
connector cannot derive one. What bounds the read is the credential: the
same `artifactRepoRef` Secret the presign path already uses, reaching the same
objects every workflow the operator runs already writes. A control plane that has
been taken over can read any object those credentials reach, and an operator who
will not accept that turns `artifacts` off, which refuses the command.

The connector HEADs the object before reading it and refuses anything over the
ceiling without touching the bytes. The check also protects the status stream:
the reply travels up `ReportStatus`, and a `StatusUpdate`
over dagweave's read limit is discarded whole by connect-go, so an oversized
artifact would break the stream carrying every run on the cluster instead of
failing one read. Refusals say exactly what happened, because each names a
value the operator owns; a failure from the store itself is flattened to a fixed
string, because a minio error quotes the endpoint and where the store lives is
the one thing on this path dagweave has never been told.

`serves_artifact_bytes` on `CommandStreamRequest` is how dagweave knows the
connector understands any of this. It has to be asked,
because an unknown `Command` variant is not ignored: the oneof decodes to a nil
payload, falls through to the executor and comes back as a phase error on a
status update.

`renews_artifact_links` on `CommandStreamRequest` does the same for
`renew_artifact_link`. A stream that did not set it is never sent one, and
dagweave tells the user their connector needs upgrading. The gates are the
read's: the artifacts toggle and an `artifactRepoRef`.

#### The read commands

Four variants are reads. They change nothing on the cluster, they carry no
manifest, and each is answered by a `StatusUpdate` whose matching result field is
set and whose `command_id` echoes the command. On a reply the workflow fields
(`workflow_ref`, `phase`, the node and artifact lists) are unset, so a reader
dispatches on which result field is present.

Every one of them is paged or capped. None can be asked for an unbounded amount.

**`list_resources`**: `target` (`ResourceTarget`), `cursor` (string). Enumerates
Argo resource definitions so dagweave can import them. The cursor is opaque, its
format belongs to the connector and changes without notice, and the connector
refuses a cursor it did not issue for that target.

Reply, `list_result` (`ListResourcesResult`): `items` (each `kind`, `name`,
`namespace`, `manifest_yaml`), `error`, `next_cursor`. `next_cursor` is non-empty
only when the page filled, so loop until it is empty: the item count says nothing
about whether more remain. A non-empty `error` means the read failed and `items` is empty.

**`list_source_items`**: `source` (`SourceRef`), `cursor` (string), `query`
(string). Enumerates items in a connected data source (a DB table, an object
bucket) so an author can pick a sample record for a test run.

`query` is documented as a bound filter value and never raw SQL. No v1 driver
implements it: a non-empty value is refused with an error, before the source
Secret is resolved. Send it empty.

`cursor` is opaque here too, and its format is not even shared between two
sources: the Postgres driver pages on an offset, the S3 driver on the last key it
returned. Send back what the previous page handed you and nothing else.

Reply, `list_source_items_result` (`ListSourceItemsResult`): `items` (each an
opaque `id` plus a small `preview` map of display columns, never the whole
record), `next_cursor`, `error`. A page holds at most 50 items and no field can
ask for more. `next_cursor` follows the `list_resources` rule, non-empty only
when the page filled, so loop until it is empty. Preview values are truncated, so treat a `preview` entry as a display
string and never as the value the source holds.

**`get_source_item`**: `source` (`SourceRef`), `item_id` (string). Fetches one
selected item. `item_id` is the opaque `id` echoed from a prior
`list_source_items` preview; the connector binds it as a parameter and never
interpolates it.

Reply, `get_source_item_result` (`GetSourceItemResult`): `item_json` and `error`.
`item_json` is the untruncated form of the preview, not more of
the record. A Postgres source answers with the columns the preview already
carried, typed as JSON and not clipped: the driver holds no `SELECT *` and
both its statements project the operator's column list, so a column left off that
list is unreachable by either command. An S3 source answers with one object's
metadata (key, size, last modified, content type, etag), because the fetch is a
HEAD and neither source command ever reads object bytes. The JSON is capped at
256 KiB and an item over it is refused.

**`get_connector_logs`**: `tail_lines` (uint32); 0 means the connector's default,
and the connector caps whatever is asked for.

Reply, `connector_logs_result` (`GetConnectorLogsResult`): `lines` oldest first,
`truncated` when the buffer dropped older lines, `pod_name` so a reader knows
which replica answered, and `error`.

**`SourceRef`** names which source without naming a credential: `target`
(`ResourceTarget`), `source_id` (the dagweave-assigned id, which the connector
maps to a local Secret) and `source_type` (`"postgres"` or `"s3"`). There is no
field on it that can carry a credential, a host, a bucket or a Secret name. The
operator binds a Secret to a source by labelling it inside the cluster, so
dagweave cannot point a read at a Secret of its choosing;
[security.md](security.md#provisioning-a-source-secret) has that Secret's label,
its keys per driver and the least-privilege credential to put in it.

`source_id` is the only one of the three the connector routes on. `target` rides
along for symmetry with the apply and list commands and is never read: the source
Secret is always looked for in the connector's own namespace, the one it takes
from `POD_NAMESPACE`, so a target naming anywhere else neither moves the lookup
nor fails it.

`source_type` picks the driver. `"s3"` picks the S3 driver and
`"postgres"` or empty picks the Postgres one; anything else, a plausible
`"postgresql"` included, is refused before the Secret is resolved. The connector will not serve a type it
has no driver for.

Both source commands sit behind `features.sources`, off on a stock install. The
gate is read from the connector's own `ConnectorConfig.defaultFeatures` and not
from the target connection's toggles, which is where the source reads part
company with `upload_run_artifact` and `fetch_artifact`: those consult the
ArgoConnection the target resolves to, this one is connector-wide and no target
can switch it on. A read against a connector with it off comes back on the
result's `error` as `source reads are not enabled on this connector`, not as a
stream error and not as an ERROR phase.

Every other source-read failure crosses as one of a small fixed set of strings,
which is stricter than the flattening `fetch_artifact` does. A missing Secret,
two Secrets carrying the same label, a refused source type, a database that would
not answer and a key outside the configured prefix all arrive as `source read
failed: could not read from the data source`, or `... could not read the item`
for the single fetch. A source's host, table, bucket and driver error are what
this perimeter holds in, and they stay in the connector's log. Two
messages are allowed to say more, and neither names a value: a non-empty `query`
comes back as unsupported, and a misconfigured Secret comes back naming the key
at fault. So `error` here places the fault and never diagnoses it.

> **Design note.** Every apply/submit variant ships the compiled Argo manifest as
> YAML bytes. The connector applies Argo's own CRDs directly and
> does not re-model WorkflowTemplate / Workflow / CronWorkflow in proto, so it
> follows Argo's schema. For `delete_resource` only
> `apiVersion`, `kind` and `metadata.name` (plus namespace) are needed, but a full
> manifest is accepted so the compiled bytes sent to apply can be replayed to
> delete.

### `ReportStatus(stream StatusUpdate) → ReportStatusAck`

The inbound result channel. The connector opens a client-stream and sends
`StatusUpdate`s as workflows progress; dagweave returns a single `ReportStatusAck`
when the connector half-closes. Batching many updates onto one stream keeps overhead
low.

**StatusUpdate**

| Field          | Type                     | Notes |
| -------------- | ------------------------ | ----- |
| `command_id`   | string                   | Correlation back to the `Command` that started this workflow. **Empty for runs not initiated by a dagweave command** (e.g. workflows you submitted directly in Argo that the connector still reports on). |
| `workflow_ref` | `WorkflowRef`            | which workflow this update is about |
| `phase`        | `WorkflowPhase`          | current overall phase |
| `message`      | string                   | short human-readable status (e.g. a failure reason) |
| `started_at`   | google.protobuf.Timestamp| when it started running; unset until it leaves PENDING |
| `finished_at`  | google.protobuf.Timestamp| when it reached a terminal phase; unset while running |
| `progress`     | string                   | free-form Argo progress indicator (e.g. `"3/5"`) |
| `nodes`        | repeated `NodeStatus`    | per-node summaries; may be a subset (only changed nodes) on incremental updates |
| `artifacts`    | repeated `ArtifactRef`   | references to output artifacts produced so far (references only) |
| `logs`         | repeated `LogRef`        | references to node logs (references only) |

A `StatusUpdate` is not always a workflow update. Ten more fields carry command
replies and acks, and exactly one of them is set when it is one. On such a message
`command_id` correlates back to the command and the workflow fields above are
unset.

| Field | Type | Answers |
| ----- | ---- | ------- |
| `list_result` | `ListResourcesResult` | `list_resources` |
| `apply_result` | `ApplyResourceResult` | `apply_workflow_template`, `apply_cron_workflow`, `delete_resource` |
| `list_source_items_result` | `ListSourceItemsResult` | `list_source_items` |
| `get_source_item_result` | `GetSourceItemResult` | `get_source_item` |
| `connector_logs_result` | `GetConnectorLogsResult` | `get_connector_logs` |
| `run_identity_result` | `RunIdentityResult` | `ensure_run_identity`, `release_run_identity` |
| `namespace_result` | `NamespaceResult` | `ensure_namespace`, `release_namespace` |
| `upload_run_artifact_result` | `UploadRunArtifactResult` | `upload_run_artifact` |
| `fetch_artifact_result` | `FetchArtifactResult` | `fetch_artifact` |
| `renew_artifact_link_result` | `RenewArtifactLinkResult` | `renew_artifact_link` |
| `command_receipt` | `CommandReceipt` | any command, on arrival |

`command_receipt` differs from the others. It says a `Command`
reached the connector, before the connector has done anything about it. Every
other field above is an outcome. The two answer different questions, and a
connector that sets `acks_commands` on `CommandStreamRequest` is promising the
transport ack, not the outcome.

dagweave blocks a dispatch on three of these, because the thing they create has to
exist before the Workflow naming it is submitted: `run_identity_result`,
`namespace_result` and `upload_run_artifact_result`.

**ReportStatusAck**: `accepted` (uint32): number of `StatusUpdate`s dagweave
accepted, so the connector can confirm nothing was dropped.

### `Heartbeat(HeartbeatRequest) → HeartbeatResponse`

A periodic liveness + topology ping. Absence of heartbeats is how dagweave detects a
dead connector.

**HeartbeatRequest**

| Field               | Type                     | Notes |
| ------------------- | ------------------------ | ----- |
| `connector_id`      | string                   | identity from Enroll |
| `connector_version` | string                   | current build version, repeated each heartbeat so dagweave sees in-place upgrades |
| `served_instances`  | repeated `ServedInstance`| the Argo instances this connector serves right now, with health |
| `disconnecting`     | bool                     | set on the last beat before a planned stop, which a client that runs on a laptop sends when a run ends; dagweave sends no offline alert for the silence after it. This connector never sets it, SIGTERM included |
| `session_id`        | string                   | the same on every beat from one run of the heartbeat loop, goodbye included. dagweave ignores a beat from the goodbye's own session that arrives after the goodbye. That laptop client sets it, and this connector leaves it empty |

**HeartbeatResponse**

| Field         | Type                     | Notes |
| ------------- | ------------------------ | ----- |
| `server_time` | google.protobuf.Timestamp| dagweave's clock; the connector uses it to detect skew and schedule its next ping |
| `directives`  | `Directives`             | optional out-of-band instructions; unset when there is nothing to do |

**Directives**: `requested_update_version` (string): if set, dagweave asks the
operator to self-update to this connector version; empty means "stay put". The
connector ignores it unless self-update is enabled, which it is by default, and the
grant behind it is scoped to the connector's own Deployment; see `docs/security.md`.

**ServedInstance**: `argo_instance_id` (string), `namespace` (string), `healthy`
(bool), `argo_install_scope` (string: `cluster`, `namespaced`, or empty for
unknown, as the operator declared it on the ArgoConnection). dagweave offers a
namespace per run only on `cluster`: a namespace-scoped Argo controller cannot
watch a namespace that did not exist when it started. The connector reports what
was declared and guesses nothing, so unknown is refused like namespaced.

An ArgoConnection yields one entry per namespace in its `spec.namespaces`, in that
order, or a single entry with an empty `namespace` when the list is empty. So
`argo_instance_id` repeats across entries, and an entry is identified by the id and
the namespace together. Entries from one connection differ only in `namespace`.

`trace_url_template` and `workflow_trace_url_template` (string) carry the
ArgoConnection's `spec.traceURLTemplate` and `spec.workflowTraceURLTemplate`
verbatim, so dagweave can deep-link a run's nodes and the run itself to the
operator's own OTel backend. Both empty by default.

`trace_backend_url` (string), `trace_backend` (`TraceBackend`) and
`trace_backend_datasource` (string) carry `spec.traceBackendURL`,
`spec.traceBackend` and `spec.traceBackendDatasource`. They are the shorter way
to say the same thing: name the UI and give its root, and dagweave writes the
query, so the operator does not encode one. The query shape depends on the UI,
not the storage behind it: Jaeger answers on its own search page
and Tempo is read through Grafana Explore, so `TRACE_BACKEND_UNSPECIFIED` yields
no links. Tempo also needs the datasource uid: Grafana
Explore has no way to say "the Tempo one" and would otherwise run TraceQL against
the org's default. Jaeger ignores it. Either template above, when set, wins.

`tracing_state` (`TracingState`) is the connector's verdict on whether Argo is
emitting spans at all, and it can only answer half the question.
`TRACING_STATE_DISABLED` when a page of finished workflows carried none of Argo's
`workflows.argoproj.io/trace-id` annotations, which means the controller is not
creating spans. `TRACING_STATE_UNSPECIFIED` in every other case: nothing finished
to judge from, the connector too old to report it, or a trace id present, which
proves the controller has a tracer and says nothing about whether it has an
exporter. dagweave uses it to explain a missing trace link instead of rendering
nothing, so an unset value must never be read as "off".

`TRACING_STATE_ENABLED` is reserved and no connector sends it. A trace id does not
show that spans are exported: Argo builds the `TracerProvider` whether or not an
endpoint is configured, so every install that has finished a workflow carries trace
ids whether it exports them or not. A receiver must keep handling the value, and
must not treat its absence as evidence of anything.

## Shared value types (`common.proto`)

### ResourceTarget

Names *where* a command applies. A namespace alone is ambiguous because one cluster
can host many Argo installs, so the instance id disambiguates.

| Field              | Type   | Notes |
| ------------------ | ------ | ----- |
| `namespace`        | string | namespace the resource is applied to / deleted from |
| `argo_instance_id` | string | stable id of the Argo instance that owns the resource (assigned by the connector, reported via Heartbeat) |

### WorkflowRef

Identifies the workflow a status update is about. `name`+`namespace` is the
human-facing identity; `uid` pins the exact object instance (names get reused after
deletion); `argo_instance_id` scopes it to the right install.

| Field              | Type   |
| ------------------ | ------ |
| `namespace`        | string |
| `name`             | string |
| `uid`              | string |
| `argo_instance_id` | string |

### WorkflowPhase (enum)

Argo's high-level phase normalised into a closed enum, so dagweave never parses
Argo's phase strings.

| Value                         | # | Meaning |
| ----------------------------- | - | ------- |
| `WORKFLOW_PHASE_UNSPECIFIED`  | 0 | not set / unknown (proto3 zero value) |
| `WORKFLOW_PHASE_PENDING`      | 1 | accepted but not yet started |
| `WORKFLOW_PHASE_RUNNING`      | 2 | at least one node executing |
| `WORKFLOW_PHASE_SUCCEEDED`    | 3 | completed successfully |
| `WORKFLOW_PHASE_FAILED`       | 4 | completed with a task failure |
| `WORKFLOW_PHASE_ERROR`        | 5 | terminated by a system/controller error |

The connector maps only these; Argo node-only phases (Skipped/Omitted) and the empty
phase fall through to `UNSPECIFIED`, so dagweave is never told a run reached a phase
it did not.

### NodeStatus

A compact, lossy summary of one node (step/task). The full node tree is
fetched out-of-band when a user drills in.

| Field     | Type            | Notes |
| --------- | --------------- | ----- |
| `id`      | string          | Argo node id (stable within the workflow) |
| `name`    | string          | node/step/template display name |
| `phase`   | `WorkflowPhase` | current phase of this node |
| `message` | string          | short message, e.g. an error or exit summary |
| `suspend_duration` | string (optional) | a timed Suspend step's duration as written in its template, possibly an unresolved parameter; unset for a Suspend with no duration, other node types and older connectors |

### ArtifactRef

A **reference** to an output artifact, never the bytes. Artifacts live in the
your own object store; dagweave records where they are and hands back a
short-lived presigned URL when a user asks.

| Field           | Type   | Notes |
| --------------- | ------ | ----- |
| `name`          | string | artifact name as declared in the workflow spec |
| `s3_bucket`     | string | bucket the artifact is stored in |
| `s3_key`        | string | object key within the bucket |
| `presigned_url` | string | optional short-lived presigned GET URL; may be empty when the ref is reported before a URL is minted |

### LogRef

Points at *where* a node's logs can be fetched. Like artifacts, log bytes are pulled
out-of-band and never inlined into a `StatusUpdate`.

| Field      | Type   | Notes |
| ---------- | ------ | ----- |
| `node_id`  | string | Argo node id the logs belong to |
| `location` | string | opaque fetch location (e.g. an `s3://` URI) |

## Auth summary

- `Enroll` is unauthenticated.
- Every `ConnectorService` RPC carries `Authorization: Bearer <assertion>`, where
  the assertion is a JWT signed with EdDSA (Ed25519): `sub = connector_id`,
  `aud = dagweave-connector`, `jti`, short expiry (5 min default), signed by the
  private key whose public half was registered at `Enroll`. The connector mints a
  new one per RPC and per stream, so no two calls share a `jti`.
- The server resolves the connector's public key from `sub`, then verifies the
  signature, expiry and audience. Missing/expired/bad-signature ⇒
  `CodeUnauthenticated`.
- The server then spends the `jti`, so re-presenting an assertion it already
  accepted ⇒ `CodeUnauthenticated`, whatever the expiry says. An assertion with no
  `jti` is refused outright, with the same code and an error naming the missing
  claim, so it is not mistaken for a bad signature or a stale expiry.

See `internal/auth` (client side) and `internal/mockdagweave/verifier.go` (reference
server side), and [security.md](security.md) for the model.
