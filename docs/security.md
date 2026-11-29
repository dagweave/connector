# Security model

This document describes the connector's security model as implemented in
`internal/auth`, `internal/artifacts`, `internal/status`, the process wiring in
`cmd/main.go`, and the RBAC in `charts/connector`. It is written for a reviewer
deciding whether to trust the connector inside their cluster.

## Trust boundaries

There are three parties: **your cluster** (where the connector runs),
**dagweave** (the control plane), and **your own data stores** (your
S3/artifact bucket and Argo's offload database). The design keeps dagweave outside
the cluster's inbound perimeter and outside the path of your bulk data.

Two principles do most of the work:

1. **The cluster never accepts inbound connections.** The connector is always the
   client; it dials out to dagweave. There is no listening port for dagweave to
   reach, so the cluster's attack surface toward dagweave is zero inbound. Two
   optional features open a port, and neither changes that sentence: see
   [the OTLP trace receiver](#the-otlp-trace-receiver-otlpreceiverenabled-off)
   and [the log forwarder](#the-log-forwarder-logforwarderenabled-off).
2. **dagweave never handles your bulk data.** Logs and artifacts flow from
   the cluster straight to your own sinks/stores. dagweave receives
   references, not bytes. The one exception is when you ask dagweave to
   store your logs, which is what the log forwarder is for and is off by default.

## Run identity, and what enabling it costs

Off by default, and inert until you write permission templates into
`runIdentity.templates`. Everything below is what changes if you do.

dagweave can ask the connector to build the ServiceAccount, Role and RoleBinding a
workflow runs as. It sends a template id and a parameter map, never a manifest:
the proto has no field for one, and the connector renders the rules from its own
copy of your `ConnectorConfig`. An id that is not in your list is refused by name.

The cost does not depend on use. Kubernetes refuses to let a subject create a Role
granting permissions it does not itself hold, and the alternative (the `escalate`
verb) is a cluster-takeover primitive the connector does not use. So the chart binds the
connector the **union of every template you enabled**, in every namespace in
`runIdentity.namespaces`, for as long as they are configured. Enabling a template
that writes Secrets gives the connector standing Secret writes in those
namespaces, whether or not anyone ever uses it.

One subtlety the rendered union makes visible and the template does not: a rule
whose `resourceNames` contains a `${parameter}` is emitted into the union
*without* `resourceNames`, because the connector must hold the permission for
whatever value a user picks. "Read the ConfigMap you name" costs "read any
ConfigMap in these namespaces". Render it and read it:

```bash
helm template connector charts/connector -f your-values.yaml --set image.tag=v0.0.0-test | \
  yq 'select(.metadata.name == "connector-run-identity")'
```

Three independent conditions all have to be true before anything is created, and
all three are yours: `features.runIdentity` on the ArgoConnection, a non-empty
`spec.namespaces` on it, and the template id being on the menu. An ArgoConnection
with no `spec.namespaces` serves every namespace in the cluster, so run identity
refuses to operate against one.

Cleanup is `metadata.ownerReferences` plus Kubernetes garbage collection: the
three objects become children of the Workflow, and go when it goes, with no
connector involvement. Projected ServiceAccount tokens are bound to the account's
UID, so deleting it really does revoke them. If the connector dies between
creating an identity and submitting its Workflow, a sweep every ten minutes finds
the orphan by its `dagweave.io/run-id` label, adopts it onto the Workflow if one
turned up, and deletes it only if none did and its `dagweave.io/expires-at` has
passed. Repair before reap, so a slow submit never costs a live run its identity.

If dagweave is unreachable, everything is still findable:

```bash
kubectl get sa,role,rolebinding -A -l dagweave.io/owner=dagweave
```

## Ephemeral namespaces, and why this one is cluster-scoped

Off by default, and inert until you set `spec.ephemeralNamespacePrefix` on an
ArgoConnection. Everything below is what changes if you do.

dagweave can ask the connector to create a namespace, and to delete it later,
taking everything inside with it. This is the only cluster-scoped grant the chart
installs, and it is here because Kubernetes offers nothing narrower. A namespace
is not in a namespace, so no Role can hold `create` and `delete` on one. And
`create` cannot be narrowed by `resourceNames` at all: the object has no name yet
when the check runs. `features.ephemeralNamespaces` therefore installs a
ClusterRole with `create`, `delete`, `get` and `list` on namespaces, bound
cluster-wide.

What stands in for the `resourceNames` that cannot exist is your prefix. The
connector refuses to create a name outside `spec.ephemeralNamespacePrefix`, and
refuses to delete a namespace that does not carry the `dagweave.io/owner` label it
writes itself. A fully compromised dagweave can create and destroy namespaces
under one prefix you chose, and nothing else. Leave the prefix empty and nothing
is ever created, whatever the toggle says.

The delete cascades: one delete takes the pods,
the volumes, the ConfigMaps and anything else the workflow made. It is also the
reason to read the object before you install it:

```bash
helm template connector charts/connector -f your-values.yaml --set image.tag=v0.0.0-test | \
  yq 'select(.metadata.name == "connector-ephemeral-namespaces")'
```

Cleanup cannot use the mechanism run identity uses. An `ownerReference` cannot
make a namespace the child of anything, so nothing in Kubernetes collects one on
its own and a delete is always somebody's explicit act. Three things do it, in the
order they usually win: dagweave on the run's terminal transition, the connector's
own sweep every ten minutes, and dagweave's ledger reconcile, whose delete sits on
the durable command queue until the connector reconnects. The connector's sweep
needs nothing from dagweave at all. It reaps a namespace past its
`dagweave.io/expires-at` under a configured prefix, and only when no non-terminal
Workflow is left in it, so a deadline set optimistically never pulls the floor out
from under a long run.

A namespace held in `Terminating` by a finalizer is left alone. The connector will
not remove a finalizer to force one through, because that abandons whatever the
finalizer was protecting. It says so in its log after fifteen minutes and names
the finalizers; dagweave leaves its ledger row open and does not record a
deletion that did not happen. What to do about it is your call:

```bash
kubectl get ns -l dagweave.io/owner=dagweave
kubectl get ns <name> -o json | jq '.spec.finalizers, .status.conditions'
```

One thing that does not compose. Run identity in an ephemeral namespace only works
where you listed that namespace in `runIdentity.namespaces`, because the union
Role is bound per namespace there. A per-group namespace has a name you can
predict and list. A per-run namespace does not, and the API server refuses the
Role. The chart does not offer a ClusterRoleBinding for the union.

`targetNamespaces` does not compose with this at all, and the chart refuses the
pair outright, since it would install something that half works. See the namespace
scoping notes under [feature-gated RBAC](#least-privilege-feature-gated-rbac).

## The log forwarder (`logForwarder.enabled`, off)

One of the two features that make the connector listen. It is for when you want
dagweave to store your logs; every other sink writes to a backend you own and
none of this is installed.

**Why the connector is in the path at all.** dagweave's log ingest demands an
Ed25519 assertion signed by the key this connector enrolled with, and Vector
cannot sign one: it has no such sink, and the key belongs to the connector. So
Vector's loki sink pushes to a connector port, the connector mints a fresh
assertion per batch under its own identity, and forwards to `POST
/api/logs/push`. dagweave verifies the signature, reads the team off the
connector row it just authenticated, and writes to that team's store. No request
anywhere in the chain gets to name the team its bytes land in. The alternative
would be Vector writing straight into a shared Loki with a tenant header, and a
header proves nothing.

**The chart cannot render that alternative.** If a value could take
the connector out of the path, saying it is in the path would mean nothing. Under
`logs.sink.loki.dagweaveHosted=true` the sink's endpoint is the forwarder
Service's own address, written by the template. `logs.sink.loki.endpoint` is not
read there and setting it is refused at render, not silently dropped,
and hosted mode with `logForwarder.enabled=false` is refused too. The Vector
config that ships hosted logs also carries no `tenant_id`: dagweave takes the
team from the assertion and ignores any tenant in the request, so a tenant written
into the config would be a claim nothing honours. Check it against your own
values:

```bash
HOSTED='--set features.logs=true --set logs.sink.type=loki --set logs.sink.loki.dagweaveHosted=true --set logForwarder.enabled=true'
make helm-template HELM_ARGS="$HOSTED" | grep -c tenant_id      # 0
make helm-template HELM_ARGS="$HOSTED" | grep 'endpoint:'       # the forwarder Service, and nothing else
make helm-template HELM_ARGS="$HOSTED --set logs.sink.loki.endpoint=http://loki.mine:3100"   # refused
```

**No second credential.** Nothing is minted, stored or rotated for this. The
assertion comes from the keypair enrolment already bound, expires by itself
inside fifteen minutes, and carries its own audience (`dagweave-log-ingest`), so
one captured off this path cannot be presented to the command channel and a
channel assertion cannot write logs. Deleting the connector in dagweave stops
log ingest with everything else, in one operation.

**It does not change principle 1.** The Service is a `ClusterIP`, there is no
`Ingress` template, and the service type is written into the template, not
read from values. Check it against your own values:

```bash
make helm-template HELM_ARGS='--set logForwarder.enabled=true' | \
  grep -icE 'kind: Ingress|nodePort|LoadBalancer|hostNetwork|hostPort'   # 0
```

**What it does change** is that any pod that can route to the Service can post a
batch, the same as the OTLP receiver below. It takes no credential from the
caller because there is no credential a Vector pod could hold. What that buys an
attacker who already has a pod in your cluster:

- **Junk in your own logs, and bytes on your own bill.** The team comes from an
  assertion only the connector can sign, so a forged batch lands in the pushing
  cluster's own team and nowhere else. It cannot reach any other team.
- **Not reads.** Nothing is served here but the push path and Loki's readiness
  path. There is no query surface, and the reply to a push is dagweave's status
  code and up to four kilobytes of its error text.
- **A batch, not a stream.** One push is capped at 8 MiB, the same ceiling
  dagweave enforces, and refused here before an assertion is spent on it.
- **Lines filed under one of your own runs, without going near the Service.**
  dagweave-hosted mode reads `dagweave.io/workflow-id` and `dagweave.io/owner-id` off the
  pod, and those two labels are the whole claim about whose run a line belongs
  to. Nothing corroborates them: the forwarder relays a batch without parsing
  it, and dagweave's ingest does the same. A pod here that stamps them puts its
  own stdout into whichever of your runs it names. Your own team is still the
  ceiling, for the reason in the first bullet. `podLabelGuard.enabled` refuses a
  pod carrying those labels from anyone but the workflow-controller's
  ServiceAccount. It needs Kubernetes 1.30 and ships off. A
  run dagweave did not start is read back by Argo's own
  `workflows.argoproj.io/workflow` label, the namespace and the node id
  annotation. The guard does not cover that label, so a pod in a served
  namespace can add lines to such a run the same way, still inside your team.

There is no queue in the connector. Vector already retries and buffers to disk,
so dagweave's status comes straight back to it and an unshipped batch stays
Vector's to hold: a second buffer here would be a second copy of your logs with
no volume behind it and a loss window on every pod restart.

## The OTLP trace receiver (`otlpReceiver.enabled`, off)

The other feature that makes the connector listen. Turned on, the connector
accepts Argo's OpenTelemetry spans directly and reduces them to four durations
per workflow step, which shows where a step's time went when you run no
Jaeger or Tempo. It is off in a stock install
and adds no RBAC: the receiver makes no Kubernetes API calls, and the durations
ride on per-node status the `status` feature already reports.

**It does not change principle 1.** The Service is a `ClusterIP`, there is no
`Ingress` template in the chart, and the service type is written into the
template, not read from values, so there is no setting that publishes it.
Nothing outside the cluster can route to it, dagweave still cannot dial in, and
no firewall rule changes. Check it against your own values:

```bash
make helm-template HELM_ARGS='--set otlpReceiver.enabled=true' | \
  grep -icE 'kind: Ingress|nodePort|LoadBalancer|hostNetwork|hostPort'   # 0
```

**What it does change** is that pods inside the same cluster can reach a
connector port that authenticates nobody. OTLP has no credential to present, so
this is a property of the protocol, not a gap in the implementation. What
that buys an attacker who already has a pod in your cluster:

- **Not reads.** The reply is an empty acknowledgement. Only the trace service is
  registered, so reflection, health and the metrics and logs services all answer
  `Unimplemented`. Nothing about any workflow can be read back.
- **Wrong numbers, if they can guess a node id.** A forged span can add to the
  durations shown for a step whose Argo node id the sender knows. Node ids are
  derived from the workflow name, so anyone who can already list workflows can
  work them out. The blast radius is a misleading timing on a dashboard; it
  reaches no control path, and it cannot start, stop or alter a run.
- **A bounded denial of the feature.** Every table in the receiver is fixed-size
  and evicts oldest-first, so a flood costs a known amount of memory and pushes
  out the flooder's own earliest entries. Message size, concurrent streams and
  keepalive aggression are all capped. What it can achieve is real steps losing
  their breakdown, which shows up on `connector_otlp_spans_dropped_total`.

`otlpReceiver.networkPolicy` renders a NetworkPolicy narrowing the source to
peers you name. It is off by default. It does nothing on a CNI that
does not enforce NetworkPolicy, which is worse than no policy because it reads
like protection; the labels identifying "the Argo controller" differ per install,
and a wrong selector silently kills the feature; and selecting the connector pods
denies every other ingress, which is why the rendered policy has to re-allow the
metrics and health ports. Turn it on after checking your CNI.

Spans are summed and dropped. Nothing stores one, no span reaches dagweave, and
there is no span table on either side, the same rule as the Vector log pipeline.

## What a stock install puts in your cluster

`helm install` with only the two required values (`connectorConfig.dagweaveEndpoint` and
`enrollment.token`) creates 24 objects across 14 kinds. Render it and read it before you
install anything. Rendering from this checkout wants a third value, `image.tag`: the
chart in git names no image, because no build was made from it, and it refuses to guess
one. The renders in this document pass a throwaway tag, which changes nothing they are
about.

```bash
make helm-template   # helm template connector charts/connector --set connectorConfig.dagweaveEndpoint=... --set-string enrollment.token=... --set image.tag=...
```

| Kind | Count | Names, for a release called `connector` |
| --- | --- | --- |
| CustomResourceDefinition | 2 | `argoconnections`, `connectorconfigs` (both under `connector.dagweave.com`) |
| ClusterRole | 3 | `connector-manager`, `connector-metrics-auth`, `connector-vector` |
| ClusterRoleBinding | 3 | the same three names |
| ServiceAccount | 2 | `connector`, `connector-vector` |
| Role | 3 | `connector-enrollment`, `connector-leader-election`, `connector-self-update` |
| RoleBinding | 3 | the same three names |
| Deployment | 1 | `connector`, 2 replicas |
| DaemonSet | 1 | `connector-vector`, one pod per node, control-plane nodes excluded |
| ConfigMap | 1 | `connector-vector`, the Vector pipeline |
| Secret | 1 | `connector-enrollment` |
| Service | 1 | `connector-metrics` |
| PodDisruptionBudget | 1 | `connector` |
| ConnectorConfig | 1 | `connector`, a cluster-scoped singleton |
| ArgoConnection | 1 | `default` in the release namespace, serving `argo`. Skipped when the cluster already holds one this release does not own |

One cluster-wide read is worth knowing about: `connector-vector` lists and watches `pods`,
`namespaces` and `nodes`. `connector-manager` can `get` a Secret in any namespace while
`features.artifacts` is on, but only `get`. No `list`, no `watch`, so it cannot enumerate
the cluster's Secrets, only fetch one whose namespace and name an ArgoConnection already
handed it. Set `targetNamespaces` and even that `get` stops being cluster-wide: the counts
below shift by two objects per named namespace, a Role and a RoleBinding, and
`connector-manager` keeps only the two CRD rules.

### The Vector DaemonSet runs as root

`features.logs` is on by default, which means a stock install puts a `connector-vector`
DaemonSet on every node except the control-plane ones. Tainted nodes included: the default
`logs.tolerations` tolerates every taint. It is the object admins are most likely to find
later and least likely to expect, so, in full:

- Image `timberio/vector:0.48.0-distroless-libc`, service account `connector-vector`.
- Pod security context `runAsUser: 0`, `runAsNonRoot: false`, `fsGroup: 0`. It runs as
  uid 0.
- Host mounts: `/var/log` read-only and `/var/lib/vector` read-write with
  `type: DirectoryOrCreate`.

Pod log files under `/var/log/pods` are root-owned on
most distributions and a non-root Vector cannot read them, so it runs as root. If your nodes make them readable
some other way, set `logs.runAsRoot=false` and Vector runs with `runAsNonRoot: true`
instead. The container is otherwise unprivileged: all capabilities dropped, read-only root
filesystem, no privilege escalation, no `hostNetwork` and no `hostPID`.

The pod has no `/var/lib/docker/containers` mount. It only matters on a
dockershim node, where `/var/log/pods` symlinks into it. Kubernetes dropped dockershim in
1.24 and this chart requires 1.25 or newer.

It does not land on control-plane nodes. `logs.tolerations` still tolerates every taint,
because Argo shops routinely put workflows on tainted node pools and dropping those would
lose the logs that matter most. The control-plane exclusion is a separate mechanism:
`logs.excludeNodeLabels` renders a required `nodeAffinity` that refuses any node carrying
`node-role.kubernetes.io/control-plane` or the pre-1.25 `node-role.kubernetes.io/master`.
Tolerations can only ever add nodes, so an exception has to be expressed this way.

Set `logs.excludeNodeLabels: []` if you do want control-plane logs.

One gotcha if you go looking for this: the running pods will not show the nodeAffinity. The
DaemonSet controller evaluates it when picking nodes, then swaps it for a term pinning each
pod to the node it landed on. Check the DaemonSet, not the pod.

`features.logs=false` removes the DaemonSet, its ConfigMap, its ServiceAccount and its
RBAC together.

### What `helm uninstall` leaves behind

Three objects are annotated `helm.sh/resource-policy: keep` and survive an uninstall: the
`connector-enrollment` Secret and both CRDs. The Secret is kept because a connector from
before 0.9.0 wrote its private key into it, and the upgrade copies that key out. Deleting
the CRDs would take every ArgoConnection and ConnectorConfig in the cluster with them.

The `connector-identity` Secret is not Helm's at all. The connector creates it, so
`helm uninstall` leaves it where it is and a reinstall into the same namespace resumes
with the same identity. Delete the namespace and it goes too, and the connector then
needs a new enrollment token.

`/var/lib/vector` is a hostPath, not a Kubernetes object, so it stays on every node the
DaemonSet ever ran on. It holds Vector's read checkpoints, not log bytes. Helm will never
clean it up; remove it yourself if you want the node back to how it was.

### Self-update is on by default and can only rewrite the connector

`selfUpdate.enabled` defaults to true. dagweave can name a version in a heartbeat reply,
and the connector applies it by patching its own Deployment's image tag.

The permission that buys is a namespaced Role, `connector-self-update`, in the release
namespace:

```yaml
rules:
- apiGroups: ["apps"]
  resources: ["deployments"]
  resourceNames: ["connector"]      # the connector's own Deployment
  verbs: ["get", "patch"]
```

`resourceNames` pins the rule to the one Deployment the chart created, so the worst this
grant can do is rewrite the connector itself. No other workload in the namespace is
reachable, and nothing outside the namespace is. `list` and `watch` are absent because the
updater reads its Deployment through the manager's uncached API reader
(`internal/selfupdate/updater.go`, wired in `cmd/main.go`) instead of the
controller-runtime cache. A cached read would start an informer that lists and watches
every Deployment in the cluster, and RBAC cannot scope `list` or `watch` by name, so that
one implementation detail is what makes the pin possible.

This rule exists only in the chart. `config/rbac/role.yaml` is generated by controller-gen
from `+kubebuilder:rbac` markers in the Go source, and a marker there could only produce a
cluster-wide `get`/`patch` over every Deployment in the cluster: controller-gen has no way
to make a rule conditional on a Helm value, and pinning `resourceNames` in a marker would
write one kustomize deployment's name and `namePrefix` into Go, which would then break
silently the day either changed. So there is no marker for it. Nothing is lost, because
self-update cannot start under `kustomize build config/default` anyway: it needs `DEPLOYMENT_NAME` and
`POD_NAMESPACE`, `config/` sets neither, and `cmd/main.go` refuses to guess. The kustomize
overlay is a development scaffold; the chart is what you install, and it is where
this permission belongs.

What the grant does not do is check what it is told to run. The requested tag is not
verified against a signature or a digest, and nothing stops it going backwards. If you pin
connector versions yourself, set `selfUpdate.enabled=false`: the Role, the RoleBinding and
the `DEPLOYMENT_NAME` env all disappear. Pinning `image.digest` blocks it too: the
connector refuses to patch an image pinned by digest, because a tag swapped into a digest
reference would leave the Deployment unpullable. There is also a runtime gate.
`ConnectorConfig.spec.selfUpdate.enabled` carries the same value and the connector re-reads
it before every patch, so you can revoke self-update by editing that object, without a Helm
upgrade.

## Enrollment: token bootstrap

A fresh install has no identity. You generate a one-time enrollment token
in the dagweave UI and provisions it into the enrollment Secret (the Helm chart
renders this Secret from `enrollment.token`). On first start:

1. It looks for its identity Secret (`<fullname>-identity`, `auth.LoadIdentity`). If
   that holds a keypair and an id, it uses them and never reads the token again.
2. Otherwise it generates an Ed25519 keypair and creates the identity Secret with it
   (`auth.SaveIdentity`), then reads the token from the enrollment Secret
   (`auth.ReadEnrollmentToken`). A keypair a connector before 0.9.0 left in the
   enrollment Secret is copied across instead, with the id from the
   `ConnectorConfig` status, so an upgrade never enrols twice.
3. It calls `EnrollmentService.Enroll` with the token, its **public** key, the
   cluster id and its version.
4. dagweave validates the token, records the public key against a freshly minted
   durable `connector_id`, and returns it.

`Enroll` is the only unauthenticated RPC: it is the bootstrap, so it cannot yet
carry an assertion. The token is single-use, and redemption is what spends it:
dagweave clears the stored token hash in the same statement that binds the public
key, so a second presentation resolves to no connector at all and comes back
`Unauthenticated`, the same answer a token nobody ever issued gets. There is a
branch in dagweave that returns the same `connector_id` for an already-enrolled
connector, but clearing the hash puts it out of reach, and dagweave's own comment
calls it belt and braces. Do not read enrollment as idempotent.

The token also expires 24 hours after dagweave mints it
(`CONNECTOR_ENROLLMENT_TOKEN_TTL` on the dagweave side moves that window), and an
unredeemed token past its window answers `PermissionDenied` instead. So a leaked
token is live until the connector redeems it or the day runs out, whichever comes
first, and inert after that. Re-running a working install does not re-enroll: the
connector keeps the id and keypair it was issued and never sends the token again.

One thing that surprises people auditing a live cluster: Helm keeps the values you
installed with in a Secret of its own, so `helm get values <release>` prints the
token back in cleartext for the life of the release. On an enrolled cluster it
opens nothing, for both reasons above. Provision the Secret yourself with
`enrollment.create=false` if you want it out of the release anyway.

dagweave also refuses to bind a public key it has already given an identity to. The
connector records its id beside the keypair in the identity Secret, so a reinstall that
keeps that Secret resumes and does not enroll again. One that lost the id but kept the key
(for example after its `ConnectorConfig` was deleted) comes back with
its old key and a fresh token, and without the check it would become a second connector
holding the first one's credential. If a clean identity is what you want, delete the
identity Secret (and the old keys in the enrollment Secret, if an older connector left
them) so a new keypair is generated, or delete the stale connector in the dagweave UI.

## Keypair: dagweave stores only the public key

The connector's identity is an Ed25519 keypair generated inside the cluster with
`crypto/rand`. The **private key never leaves the cluster**: it is written into the
identity Secret and used only to sign assertions. dagweave receives and stores only
the **public** key, at enrollment. dagweave therefore cannot impersonate the
connector; it can only verify it.

The connector creates the identity Secret itself and the chart never renders it, so
`helm upgrade`, `helm uninstall`, Flux and Argo CD have no manifest to diff it against
and cannot prune or reset it. The enrollment Secret is only read, so a secret tool that
owns it can reset it to its template without touching the key. The chart itself never
contains private keys.

### The connector can read and overwrite its own private key

The paragraphs above are about dagweave, and they are easy to carry further than
they go. The connector's own ServiceAccount holds `get` and `update` on the
identity Secret, pinned to that one name, and `create` on Secrets in the release
namespace, in `charts/connector/templates/enrollment-rbac.yaml`. Nothing gates that
Role. No value in `values.yaml` removes it, and an install that lost it would not run,
because the connector creates the identity Secret on first start and loads it on
every start after. A component that signs with a key can read the key.

So the threat model for the private key is a bug or a compromise in the connector,
and no Kubernetes permission narrows it. A compromised dagweave is a different
question and not this one: dagweave holds only the public key and has no field in
which to ask for the private one.

The cluster-wide `get` that `features.artifacts` installs looks like the rule that
exposes the keypair. It is not, and the difference is what decides whether
narrowing that rule would help. Measured against a live apiserver under envtest
with RBAC enforced, impersonating the connector's ServiceAccount, after a negative
control that an ungranted `get` must 403:

| Secret grants bound to the connector's SA | `get` keypair | `update` keypair | `get` another Secret in the release ns | `get` a Secret in a served ns | `get` a Secret in an unserved ns |
| --- | --- | --- | --- | --- | --- |
| none (control) | 403 | 403 | 403 | 403 | 403 |
| enrollment Role only (`features.artifacts=false`) | allowed | allowed | 403 | 403 | 403 |
| stock: enrollment Role + artifacts ClusterRole | allowed | allowed | allowed | allowed | allowed |
| `targetNamespaces` set: enrollment Role + per-namespace Role | allowed | allowed | 403 | allowed | 403 |

The first two columns never move. Turn artifacts off and every cluster-scoped
Secret rule the chart installs disappears, and the connector reads and overwrites
its own key exactly as before. Over that one Secret the enrollment Role is the
wider grant of the two, because the artifacts rule carries no `update`. What the
artifacts rule costs is the last three columns: any Secret, by name, in any
namespace. Narrowing it is worth arguing about on those grounds, and
`targetNamespaces` is the lever, but the keypair is not one of the reasons.

The two fixes that suggest themselves both fail on this. Giving the enrollment
Secret a namespace of its own does not put it out of the connector's reach: the
Role granting that reach moves with it, and while `targetNamespaces` is empty the
cluster-scoped `get` reaches the new namespace too. Revoking the grant once
enrollment is done does not work either, because the read is not a one-shot. The
channel reads the Secret once per process on the elected leader
(`internal/channel/channel.go`); with the log forwarder on, every replica reads it
as well and re-reads it after any `401` from dagweave
(`internal/logfwd/forwarder.go`); a restart reads it again. RBAC is static in any
case, so nothing in the chart could hand the grant back at a chosen moment.

## Ongoing auth: short-lived signed assertions over TLS

Every `ConnectorService` call (Commands, ReportStatus, Heartbeat) carries a freshly
minted signed assertion:

- A **JWT signed with EdDSA** (Ed25519), claims: `sub = connector_id`,
  `aud = dagweave-connector`, `iat`, `exp`, and a **`jti`**: 128 bits from
  `crypto/rand`, fresh on every mint (`auth.TokenSource.Token`).
- **5-minute TTL by default** (`auth.DefaultTTL`), re-minted on demand. A leaked
  assertion is useless within minutes.
- Attached by a client interceptor as `Authorization: Bearer <jwt>` on every outbound
  unary and streaming RPC (`auth.NewClientInterceptor`).

The verifier that matters in production is dagweave's, in
`api/connector_auth.go`; `internal/mockdagweave/verifier.go` is a local stand-in
for development and carries no replay defence. Both verify in two phases: read
`sub` from the token, look up that connector's registered public key, then verify
the signature, expiry and audience against it (`auth.VerifyAssertion` is the
connector-side reference). Verification pins the algorithm to `EdDSA`
(`jwt.WithValidMethods`), so a token cannot downgrade to `alg: none` or an HMAC
confusion. It also requires the audience and an expiry. Anything missing, expired,
wrong-audience, or bad-signature is rejected with `CodeUnauthenticated`.

**Each assertion is spent once.** After the signature verifies, dagweave records
the `jti` until the token's expiry passes and refuses any later presentation of
it. The record lives in dagweave's database, not in one process, because
any replica can answer the next call and a per-process cache would let a captured
assertion through by aiming it at a different one. The signature is checked first,
so an attacker holding no key cannot put anything in the record. Ordering matters
in the other direction too: the connector mints a new assertion per RPC and per
stream, so single use costs it nothing.

An assertion carrying no `jti` is refused outright: there is nothing to spend,
so letting one through would leave a captured copy usable for its whole five
minutes. Every release stamps one, so no supported install sends none. A build that
predates the claim fails `Unauthenticated` on every channel call.

Assertions are bearer tokens, so they rely on **TLS** for confidentiality in transit;
the connector talks to dagweave over its HTTPS endpoint (`ConnectorConfig.spec.dagweaveEndpoint`).
Single use, not the TTL, is what bounds replay if TLS is somehow stripped.

> Scope note: the assertion authenticates the connector *to* dagweave. It does not by
> itself authenticate dagweave to the connector beyond standard TLS server-cert
> validation, nor does it bind the token to a specific request body. The first of
> those is designed but not built; see `docs/signed-commands-design.md`, which
> also explains why signing commands defends the transport and does not defend
> against a compromised dagweave. Request binding (DPoP-style) is not in the
> current contract.

## Least-privilege, feature-gated RBAC

The connector's Kubernetes permissions are scoped to the features you turn
on. This is enforced in two independent layers:

**Layer 0: where the rules apply at all.** `targetNamespaces` names the namespaces
the connector serves. Leave it empty and the feature rules below are a ClusterRole,
which is the default and a reasonable choice on a cluster that exists
to run Argo. Name namespaces and the same rules are written into a `-workloads`
Role and RoleBinding in each of them instead, and the manager pins its Argo
informers to that list, so a workflow elsewhere is invisible to it, not just denied. What is left at cluster scope is the connector's own two CRDs, the
`metrics-auth` pair and Vector's node-level read. Nothing that reads a
Secret, a pod log or a workflow.

```bash
# with the list set, no ClusterRole grants secrets at all
helm template connector charts/connector -f your-values.yaml --set image.tag=v0.0.0-test \
  | yq 'select(.kind == "ClusterRole") | .rules[] | select(.resources[] == "secrets")'
```

The list is fixed at install time, and that is the trade. The namespaces have to
exist before you install, because helm writes a Role into each one, and a namespace
created afterwards is not served until you add it to the list and run
`helm upgrade`. Until you do, the connector cannot see workflows there and cannot
submit into it. Nothing fails there, but nothing works there either.

That is also why the chart refuses `targetNamespaces` together with
`features.ephemeralNamespaces`. An ephemeral namespace has no name when helm runs,
so no Role can be written into it, the Argo informers never cover it, and the
reaper's check for a still-running workflow errors and skips the delete, which
leaks the namespace it was meant to reap. Run ephemeral namespaces with
`targetNamespaces` empty, or name your namespaces and leave the feature off.
`runIdentity.namespaces` has the same install-time-static limit for the same
reason, and the two lists should usually agree.

**Submit in a namespace is read access to every Secret in it.** The connector's
`secrets` rule is not what decides this. A Workflow's pod can mount any Secret in
its namespace through `secretKeyRef` or a secret volume, and the Argo controller
creates that pod under its own ServiceAccount, so whoever can create a Workflow in
a namespace can have a step print a Secret to its log or write it to an output
artifact. That is Kubernetes working as designed, and no rule on the connector can
narrow it. Give `submit` only to namespaces whose Secrets you would hand to
whoever writes workflows in dagweave.

A namespace you only want to see runs in can carry features of its own:

```yaml
targetNamespaces:
  - argo
  - name: reporting
    features: {status: true, submit: false, logs: false, artifacts: false}
```

`argo` gets the top-level `features`. The `reporting` Role holds only what `status`
needs: `get`, `list` and `watch` on the Argo kinds, ConfigMap reads, pod `list`
and pod metrics `get`. No create on workflows and no Secret rule. The manager
watches both namespaces. The connector gates each command on the
`ArgoConnection` serving its namespace (Layer 2), so the chart renders a second
connection, `default-reporting`, serving `reporting` with those same features, and a
submit aimed there is refused in code before it reaches the apiserver. A plain
name in the list takes the top-level map.

**Layer 1: RBAC that physically isn't installed.** The Helm chart gates blocks of
RBAC rules on `features.{submit,status,logs,artifacts,sources}`. Disable a feature
and its rules are never created:

| Feature     | Default | Rules gated |
| ----------- | ------- | ----------- |
| `submit`    | on  | `argoproj.io` workflows / workflowtemplates / cronworkflows (read-write) + core `pods` `delete` (retrying a run) |
| `status`    | on  | `argoproj.io` (read-only, when `submit` is off) + core `configmaps` + core `pods` + `metrics.k8s.io` pods |
| `logs`      | on  | nothing on the manager; the Vector DaemonSet and its own `pods`/`namespaces`/`nodes` ClusterRole |
| `artifacts` | on  | core `secrets`, `get` only, any served namespace |
| `sources`   | off | core `secrets`, `list`, namespaced Role in the release namespace |

The two Secret grants are narrow because the code behind each one needs little. The artifacts
feature fetches exactly two Secrets, `artifactRepoRef` and `databaseOffloadRef`, at the
namespace and name the ArgoConnection gives it, so `get` covers it. With no `list` or
`watch`, the connector cannot enumerate every Secret in the cluster. When the
chart renders the ArgoConnection and `argoConnection.extraSpec` names `artifactRepoRef` or
`databaseOffloadRef`, the rule goes further and carries those names in `resourceNames`, so
the connector can get those Secrets and no other. Each per-namespace Role gets the names of
the Secrets that live in its namespace, and a namespace holding neither gets no Secret rule.
With `targetNamespaces` empty the ClusterRole carries the names without a namespace, since
one rule cannot pair the two, so a Secret of the same name elsewhere is readable too. Name
neither ref, or apply your own ArgoConnection, and the chart cannot know which Secret you
will point at, so the rule stays an unpinned `get`. The sources feature only ever lists
Secrets in the connector's own namespace, so its grant is a namespaced Role, not a ClusterRole rule.

Both narrowings depend on Secrets bypassing the manager's cache. `cmd/main.go` sets
`client.Options.Cache.DisableFor` for `corev1.Secret`, and the status watcher reads through
`mgr.GetAPIReader()` on top of that. Skip either and a single cached `Get` starts an
informer that LISTs and WATCHes Secrets cluster-wide whatever RBAC says. The failure mode is
nasty: the connector hangs waiting on a cache sync the apiserver will never grant, instead
of returning a clean permission error.

The connector's own-CRD rules and the namespaced leader-election Role are always
present. Self-update is gated the same way but never reaches the ClusterRole: its rule
lives in a namespaced Role pinned by `resourceNames` to the connector's own Deployment,
described above. Because a disabled feature's permissions do not exist, a bug or a compromise
in the connector cannot exercise a capability you switched off: it would be
denied by the apiserver. (See the [chart README](../charts/connector/README.md) for
the authoritative map.)

None of Layer 1 exists on the kustomize path. `config/rbac/role.yaml`
is generated by controller-gen from the `+kubebuilder:rbac` markers in the Go source, and a
marker describes what the code may need, not what an install turned on. controller-gen
cannot emit a conditional rule, so `kustomize build config/default` installs every feature's
rules at once: `configmaps` get/list/watch, `pods` list, `secrets` get and the Argo kinds,
all cluster-wide, whatever `features.*` would have said. The options for changing that are
kustomize components that subtract rules from a generated file, or per-served-namespace
Roles created by the operator at runtime. Both are real work and both fight the generator.
`config/` is a development scaffold and the chart is the documented install path, so the
chart is the gate.

What is enforced instead is the bound underneath it. `test/chart` renders the chart with
every feature on and checks that every rule in `config/rbac/role.yaml` is one that render
also grants, at a scope no wider. kustomize may hold the chart's permissions ungated; it may
not hold a permission no chart install would ever hand out. Drift arrives one
`+kubebuilder:rbac` marker at a time, so the check diffs the two for you.

Read a rule in `role.yaml` as the union of what the code can do, then. It is not what your
cluster grants unless you installed with kustomize, and if you did, you granted all of it.

**Layer 2: per-connection policy checks in code.** Even where a permission exists,
the connector re-checks the feature on the specific `ArgoConnection` serving a target:
the executor refuses to mutate unless that connection enables `submit`; the status
watcher refuses to report unless it enables `status`, and only presigns artifacts when
it enables `artifacts`. So two Argo instances on one cluster can carry different
feature sets and each is honoured independently. The same holds for two connections
to one instance that serve different namespaces, which is how the chart delivers
per-namespace features: the resolver picks the one connection whose `namespaces`
list holds the target, and refuses a target two connections both serve.

`sources` is checked at the cluster level, not per connection, because a source read
resolves a Secret in the connector's own namespace and never names an ArgoConnection. The
channel re-reads `ConnectorConfig.spec.defaultFeatures.sources` before answering
`ListSourceItems` or `GetSourceItem`, and answers with an error if it is off or if the
config cannot be read.

## Secret handling

Five kinds of secret, all Kubernetes Secrets, never inlined into CRDs or the wire.
Four are referenced by name. The fifth, a data source's, is not, and
[Provisioning a source Secret](#provisioning-a-source-secret) below explains why:

- **Enrollment / keypair Secret** (`ConnectorConfig.spec.enrollmentSecretRef`). Holds
  the one-time `enrollment-token` (you provision it) and the `private-key` /
  `public-key` (connector-written at runtime). Reading `secrets` is *not* a blanket
  grant; see the note below on scoping.
- **Artifact repo Secret** (`ArgoConnection.spec.artifactRepoRef`). Credentials for
  your S3/artifact store: bucket, region, endpoint, access/secret keys,
  optional session token. Used to *presign* GET URLs, and where
  `features.artifactUploads` is on, to `PutObject` an attached file under
  `uploads/`. A read-only key is enough for everything except that upload, and
  leaving it read-only is a supported way to refuse uploads at the store.
- **Offload DB Secret** (`ArgoConnection.spec.databaseOffloadRef`). Connection details
  for Argo's status-offload Postgres (a full `dsn`, or host/port/user/password/db with
  optional `sslmode`). Used only to *read* offloaded node status. A password is
  required; the connector cannot authenticate to that database any other way. Argo
  4.1 can, through `persistence.postgresql.awsRDSToken` (AWS RDS IAM) or
  `persistence.postgresql.azureToken` (Entra ID), each minting a short-lived token
  from the controller pod's own cloud credential. The connector holds no cloud
  credential and mints nothing, so a cluster that has moved Argo off passwords
  cannot have its offloaded node status read back. Leaving the `password` key out
  is refused: the reader will not build, and every offloaded run
  says on its own status message that the password is missing, instead of arriving
  with no steps and no reason. A server that genuinely wants no password is told so
  with the `password` key present and empty.
- **Source Secret** (referenced by nothing; carries the label
  `sources.connector.dagweave.io/id`). Connection details and a read-only credential
  for one connected data source, a Postgres table or an S3 bucket, that an author
  picks a sample record from. It lives in the connector's own namespace, and no CRD,
  no command and no wire field names it. Behind `features.sources`, off on a stock
  install.
- **Metrics serving cert.** controller-runtime generates a self-signed cert for the
  metrics endpoint; cert-manager is optional.

The only cluster-scoped `secrets` permission left is the artifacts feature's `get` (Layer 1
above), and only while `targetNamespaces` is empty; name namespaces and that `get` moves
into a Role in each of them. Turn artifacts off and the connector has no cluster-scoped
Secret access at all.
The sources grant never leaves the release namespace. The enrollment Secret does
not depend on it: that one has a namespaced Role of its own, pinned to its name,
in the connector's own namespace, which is also the only place the connector can
write a Secret. Read that Role as the connector's access to its own private key
and not as a fence around it; see
[The connector can read and overwrite its own private key](#the-connector-can-read-and-overwrite-its-own-private-key),
which has the measurement. Credential caches
(the presigner and the offload reader) are built once per Secret ref for the process
lifetime, so a rotated credential is picked up on restart. That is acceptable for read-only
creds.

### Provisioning a source Secret

Turning `features.sources` on installs the RBAC and the runtime gate, and nothing
else. There is no source until you create a Secret and label it, and dagweave will
never tell you that: it hands you a source id and has no idea a Secret exists.

**dagweave sends an id, and you bind that id to a Secret.** Create a source in
dagweave and it returns a source id. That id is the only thing about a source that
ever reaches the connector. The connector resolves it by listing Secrets in its own
namespace, the Helm release namespace it learns from `POD_NAMESPACE`, carrying the
label `sources.connector.dagweave.io/id` with that value. The Secret's name is
yours to pick and is never matched against anything.

`targetNamespaces` does not move it. That list bounds where the connector applies
workflows and has no bearing on this lookup. A source Secret parked in one of those
namespaces is never found, and it fails exactly like one you never created.

```bash
kubectl create secret generic orders-db -n connector-system \
  --from-literal=host=db.internal \
  --from-literal=database=app \
  --from-literal=username=dagweave_source \
  --from-literal=password='...' \
  --from-literal=table=orders \
  --from-literal=id_column=id \
  --from-literal=preview_columns=id,customer,total

kubectl label secret orders-db -n connector-system \
  sources.connector.dagweave.io/id=<the id dagweave returned>
```

The security property here is that a source resolves by a label you applied, not by
a name the control plane supplies. dagweave has no field in which to name a Secret, so
a compromised control plane cannot aim a source read at the enrollment keypair or
at anything else sitting in that namespace. The readable set is exactly the set you
labelled, and a forged `source_id` matches nothing. Be clear about where that
guarantee lives, though: it is in the code, which always sends the label selector.
The RBAC underneath is `list` on `secrets` in the release namespace with no label
restriction of its own, because Kubernetes RBAC cannot express one.

#### Why that grant is not narrower

`resourceNames` is the only scoping RBAC has, and on a `list` rule it does not
narrow the call, it refuses it. The apiserver matches `resourceNames` against a
request name, and a list only carries one when it is filtered by `metadata.name`.
A label-selector list carries no name, so putting `resourceNames` on the
`connector-sources` Role would 403 every source read instead of restricting it.
Against a live apiserver:

| Rule | Request | Result |
| ---- | ------- | ------ |
| `list`, `resourceNames: [s]` | list by label selector | 403 |
| `list`, `resourceNames: [s]` | list by `metadata.name=s` | allowed |
| `get`, `resourceNames: [s]` | `get s` | allowed |
| `list`, no `resourceNames` | list by label selector | the labelled Secret |
| `list`, no `resourceNames` | list, no selector | every Secret in the namespace |

So the grant does permit enumerating the whole namespace, enrollment keypair
included. What stops it is the selector in `internal/source/reader.go`. That control
belongs to the connector, not the apiserver, so tests cover it: `TestEveryReadPathSendsTheSourceLabelSelector` fails if any read path
lists without it, and `TestUnlabelledSecretIsUnreachable` fails if an unlabelled
Secret ever resolves. RBAC still bounds what a lost selector reaches, which is why
the rule stays at one verb in a namespaced Role.

Moving source Secrets into a namespace of their own would narrow it properly, at the
cost of a namespace, a values key, and a second place operators have to remember to
provision into. On a stock install it
also buys less than it looks like: `artifacts` is on by default and already grants
`get` on Secrets in every namespace, so a lost selector reaches the keypair through
that rule whatever this one does. Set `targetNamespaces` and the artifacts `get`
moves into the named namespaces, which leaves this Role the only unpinned Secret
rule in the release namespace. It is not the
only rule there that can read the keypair: the enrollment Role reads it by name in
every install and has to, which is
[its own section](#the-connector-can-read-and-overwrite-its-own-private-key). This
is the only one that could read it by accident. That accident is what narrowing
buys, and it is a smaller claim than putting the keypair out of reach.

**Exactly one match, or the read fails.** Zero and several are both operator errors
and neither is guessed at:

| Matches | Result |
| ------- | ------ |
| 0 | `no registered source Secret for id "x"`, plus the namespace it searched and the label it wanted |
| 1 | the read proceeds |
| 2 or more | `2 source Secrets match id "x"; expected exactly one` |

Neither message crosses the perimeter. Both are logged by the connector, and what
dagweave and the author get back is `source read failed: could not read from the
data source` (or `could not read the item` for a single fetch), carrying no host,
table, bucket or database error. This has a consequence worth
planning for: **when an author says a source will not read, the reason is usually in
the connector's log and not in the UI.**

Two messages survive intact, and they are the two that place the fault without
saying anything about the cluster:

| What the author sees | What it means |
| -------------------- | ------------- |
| `source reads are not enabled on this connector` | The feature gate, not the source. |
| `... the source Secret is misconfigured: check its "preview_columns" key` | The Secret was found. Its keys are wrong, and that one is the one at fault. |
| anything generic | Go and look at the label, then at the connector's log. |

The misconfiguration message names the **key** and never your **value** for it. The
keys are the fixed set this page documents, so which one is wrong tells dagweave
nothing it could not read here; the value is a table, schema or column name out of
your database, and it stays in the connector's log with the rest of the detail. So
`table=Payroll.SSN_Archive!` is reported to the author as a bad `table` key, and the
two names are in your log alone.

Two matches is the easier mistake to make, because copying a Secret to rotate a
credential copies the label with it and breaks the source until one of them is
relabelled.

```bash
kubectl get secret -n connector-system \
  -l sources.connector.dagweave.io/id -L sources.connector.dagweave.io/id
```

**The Secret does not say what it is.** There is no `type` key in it. Which driver
parses it is decided by the source type registered in dagweave: `s3` picks the S3
driver, anything else including an empty type picks Postgres. Point a Postgres
Secret at a source registered as `s3` and it fails on the missing `bucket`.

#### Postgres keys

| Key | Required | Notes |
| --- | -------- | ----- |
| `host` | yes | |
| `port` | no | Defaults to `5432`. |
| `database` | yes | |
| `username` | yes | |
| `password` | no | Not enforced. Leave it out and the connector authenticates with an empty password, which works only against a server that asks for none. |
| `sslmode` | no | Defaults to `require`. Set it explicitly, `disable` included, if your server differs. |
| `table` | yes | One table per source. `schema.table` reaches one the role's `search_path` does not cover. |
| `id_column` | yes | The primary key. Sort key for paging, lookup key for fetching one item. Has to appear in `preview_columns` as well. |
| `preview_columns` | yes | Comma-separated, 20 maximum, and it has to include `id_column`. **The driver refuses to read without it**, and that refusal names this key. |

**Write a name the way you would write it in `psql`.** The rules below spell out
what that means.

The grammar these keys accept is one identifier, or two separated by a dot for
`table`:

```
table  := part | part "." part      the first part is the schema
column := part
part   := ident | '"' ident '"'
ident  := [A-Za-z_][A-Za-z0-9_]*
```

- **Schema qualification.** `public.orders` names the schema and the table. Leave
  the schema off and the name is resolved through the connecting role's
  `search_path`. Reaching a table outside that path needs no
  `ALTER ROLE ... SET search_path` against your database.
- **Case follows Postgres.** An unqualified name folds to lower case and a quoted
  one keeps its case, the same rule the server applies to `CREATE TABLE`. So
  `Orders` finds the table `CREATE TABLE Orders` made, and `"Orders"` finds the one
  `CREATE TABLE "Orders"` made. `\d` prints the second in quotes and the first
  without, so copying what it prints is right either way.

Each part is validated on its own and double-quoted on its own, so the dot lands
between two identifiers and never inside one, and the parser consumes the quotes you write. What reaches the database is
still nothing but letters, digits and underscores inside quotes. `id, *`,
`id); DROP TABLE orders --` and `"orders; DROP TABLE users --"` are all
configuration errors rejected before any query is built.

> **Quoted names.** `Orders` means `orders`. If a source names a table or column that was created with quotes and
> a capital in it, quote it in the Secret.

#### `preview_columns` is the column allowlist

`preview_columns` is the whole projection: both
statements the driver can issue select those columns and nothing more, and there
is no `SELECT *` in the driver at all.

- Listing returns those columns, each truncated to 256 characters, 50 rows a page.
- Fetching one item returns the same columns as JSON, untruncated, capped at
  256 KiB. That JSON is what ends up in the run the author is building.

A column you leave out cannot reach dagweave by either call. Keeping
`password_hash`, `ssn` or `api_token` off the list is what keeps them in your
cluster, and it is the only thing that does: the connector has no field-level
redaction and no second allowlist behind this one.

`id_column` has to be one of them, and the driver refuses to read a source where
it is not. Its value crosses whatever you do: it is the opaque key an author
selects with, and it is in the fetched JSON too. Making you name it is what keeps
`preview_columns` a complete list of what leaves, so it is a complete list of what leaves, with no
silent exception on the end. A table keyed on an email address or a national id
sends that key by being connected at all, so give the source a synthetic key, or
do not connect the table.

To have Postgres enforce the same allowlist, instead of a Secret that
anyone with write access to the namespace could edit, grant per column:

```sql
CREATE ROLE dagweave_source LOGIN PASSWORD '...';
GRANT CONNECT ON DATABASE app TO dagweave_source;
GRANT USAGE ON SCHEMA public TO dagweave_source;
GRANT SELECT (id, customer, total) ON public.orders TO dagweave_source;
```

That grant is the backstop worth having, because the connector's own read-only
belts do not bound *which* table gets read. Every connection sets
`default_transaction_read_only=on` and a 15-second `statement_timeout`, every query
runs inside a read-only transaction under a matching client deadline, and a page is
50 rows. All of that stops a write and a runaway query. None of it stops an edited
`table` value. Your grant does.

#### S3 keys

| Key | Required | Notes |
| --- | -------- | ----- |
| `bucket` | yes | The only required key. |
| `prefix` | no | Scopes the source to a key prefix. Empty means the whole bucket. |
| `region` | no | Signing region, and picks the AWS host when `endpoint` is empty. |
| `endpoint` | no | Empty targets AWS (`s3.<region>.amazonaws.com`, or `s3.amazonaws.com` with no region). Set it for MinIO, R2, Backblaze. A scheme here decides TLS and overrides `insecure`. |
| `access_key_id` | no | |
| `secret_access_key` | no | Leave either one empty and requests are signed anonymously, which is useful only against a public bucket. |
| `session_token` | no | For STS credentials. |
| `insecure` | no | `true` or `1` connects over plain HTTP. |
| `addressing_style` | no | `path` or `virtual-hosted`. Empty auto-detects, and the auto-detection picks virtual-hosted only for Amazon, Google and Aliyun endpoints, so set `path` yourself if your store needs it. |

There is no `preview_columns` equivalent because there is nothing to project. A
fetch is a HEAD: it answers with `key`, `size`, `last_modified`, `content_type` and
`etag`, and no object bytes are read by either call.

The object key is the S3 counterpart of `id_column` and it crosses for the same
reason: it is what an author picks an object by, so it is in every preview and in
the fetched metadata. There is nothing you could withhold instead, so there is no rule to enforce. If your
keys carry personal identifiers, `prefix` is the only lever that bounds which of
them dagweave sees.

`prefix` is the scoping control, and it is a directory boundary and not a
string prefix. `prefix: public` bounds the source to `public/`, so
`publications/secret.json` is outside it and so is `public-internal/x`. A fetch
whose key is absolute, holds a `.` or `..` segment, or sits outside the prefix is
refused before S3 is called at all.

The credential wants `s3:ListBucket` on the bucket, conditioned on the prefix if
you set one, and `s3:GetObject` beneath it, since a HEAD is authorised as
`GetObject`. Nothing else: the driver has no code path that writes or deletes.

## No artifact or log byte-proxying

The connector never streams your bulk data through dagweave.

- **Artifacts.** The connector holds scoped read credentials and mints presigned GET
  URLs with minio-go. Presigning static credentials is a **local HMAC computation**,
  with no network round-trip and no object read. The connector puts bucket/key (and, when the
  feature is on, a short-lived URL) into an `ArtifactRef`; dagweave downloads directly
  from your store. The connector does not read, copy or relay the bytes.
  Output artifacts, that is. Bytes do travel the other way once
  `features.artifactUploads` is on, and that direction has its own section below.
- **Logs.** A Vector DaemonSet (deployed by the chart when `features.logs` is on)
  ships Argo pod logs straight to a sink you own (S3 / Loki / HTTP). The bytes
  go cluster to your sink; dagweave is not in that path. The connector only reports `LogRef`s pointing at where the logs landed. To have
  dagweave to hold the logs instead, turn on `logForwarder.enabled` and
  `logs.sink.loki.dagweaveHosted`, and then the bytes do go through the connector
  and dagweave; that is the only sink they do, and the chart will not render a
  hosted config that skips the connector. See
  [the log forwarder](#the-log-forwarder-logforwarderenabled-off).

Presigned URLs are short-lived (default 1-hour TTL) so a captured URL expires quickly.

### The one write, behind `features.artifactUploads` (off)

There is exactly one thing the connector puts into your store, and it is
off on a stock install: a file somebody attached when starting a run, written to
`uploads/{namespace}/{uuid}/{filename}` so the workflow can consume it as an input
artifact. Argo's own server does the same thing in the same place.

It is a separate feature from `artifacts`. An operator who turned that one on
allowed reads of their bucket, which is not permission to spend a write credential
there on bytes an end user uploaded.

What bounds it:

- **The command names no destination.** `UploadRunArtifact` carries a target, a leaf
  filename and the bytes. No bucket, no endpoint, no key, no prefix, no URL. The
  endpoint comes from the operator's own Secret, so the SSRF shape that argues
  against fetching a caller-supplied URL has nothing to grab here either.
- **The connector builds the key.** The prefix is fixed, the namespace has to be a
  valid Kubernetes name, and the filename has to be a leaf: a slash, a backslash,
  `.`, `..`, a C0 byte or DEL, or anything over 255 bytes is refused, not
  cleaned up. The uuid segment is derived from the command id, so a redelivered
  command rewrites its own object instead of leaving a stray copy behind.
- **3 MiB per file**, checked before the store is touched, because the bytes ride
  the command and dagweave will not send a message over 4 MiB.
- **Nothing half-written.** One PUT, length known up front, Content-MD5 checked by
  the server, multipart off. A failed or severed upload leaves no object at all,
  and dagweave learns the key only after the store has taken the whole thing.
- **The credential is yours** and stays in your cluster. dagweave sends
  bytes and a filename; it never sees the endpoint, the bucket or the keys.

The RBAC that goes with it is the `secrets get` the artifacts feature already uses,
because there is nothing else in Kubernetes to grant. Whether the connector may
actually write is an S3 policy on the operator's own credential, and a key without
`PutObject` on `uploads/*` means every upload comes back refused in the store's own
words.

### The connector's own logs are the one exception

The connector's own log lines do go to dagweave, on request. Without that, the only
way to find out why a dispatch never arrived is `kubectl` into the connector's
namespace, which is the cluster access the product otherwise spares an author.

It is a pull, not a feed. dagweave sends a `GetConnectorLogs` command down the
outbound channel and the connector answers with a bounded tail from an in-memory
ring buffer (`internal/selflog`, 500 lines / 256 KiB, capped again per request).
Nothing is shipped unasked, no pod log is read, and no RBAC is needed: the buffer
is the logger's own output teed in `cmd/main.go`. Only the elected leader runs the
channel, so the tail always describes the replica that would have dispatched, and
the buffer starts empty after a restart.

Read it as cluster detail leaving the cluster, because it is. Those lines carry
target namespaces, Argo instance ids and raw cluster errors, including the detailed
source-read errors this connector keeps out of its `StatusUpdate`s.
dagweave gates the read at admin-or-owner, audits every attempt including refusals,
and stores none of the lines. There is currently **no chart toggle to refuse log
egress**; an operator who wants one should file it.

## Single-writer via leader election

The outbound channel and the status watch run only on the elected leader (the channel
`Runner` is a non-leader-election `Runnable` the manager gates on leadership; the status
controllers are ordinary leader-gated controllers). One writer to dagweave at a time
prevents two replicas from both dispatching, which would submit duplicate workflow
runs, and means status is reported from a single, consistent source. The standby takes
over on leader loss and rebuilds state from the (level-triggered) watches, so failover
does not replay stale commands.

## Known gaps

- Nothing authenticates dagweave to the connector beyond TLS. This is the largest
  remaining hole and it gets worse as the connector gains permission-granting
  powers; `docs/signed-commands-design.md` sets out the shape and the two
  questions (key rotation, and a replay record that survives a connector leader
  failover) that need answering before it can be built.
- An HTTP/2 `REFUSED_STREAM` retry can put the same assertion on the wire twice,
  which dagweave rejects as a replay. The reconnect loop mints a fresh one, so
  the effect is a logged `Unauthenticated` and a retry, and the connector does not
  get stuck.

These are functional gaps, not weaknesses in the auth model, but they affect what a
reviewer should expect to observe.
