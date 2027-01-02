# dagweave connector Helm chart

Installs the dagweave **connector**, an in-cluster Kubernetes operator that
links your Argo Workflows instances to the dagweave control plane. The
chart ships **high-availability defaults** and installs RBAC **per feature**, so a
capability you disable never gets its cluster permissions. Set
`targetNamespaces` to the namespaces your Argo instances live in and those
per-feature rules become namespaced Roles instead of a ClusterRole.

## TL;DR

```bash
helm install connector oci://ghcr.io/dagweave/oss/connector --version <chart-version> \
  --namespace connector-system --create-namespace \
  --set connectorConfig.dagweaveEndpoint=https://dagweave.example.com \
  --set-string enrollment.token=<one-time-enrollment-token>
```

`connectorConfig.dagweaveEndpoint` and `enrollment.token` are required on install
unless you disable `connectorConfig.create` / `enrollment.create` and manage those
objects yourself. The chart guards these with a clear `helm.sh/fail` message.
Upgrades do not need the token again; see [Enrolment](#enrolment).

That command is the whole setup. The chart also renders an ArgoConnection that
lets the connector run workflows in the `argo` namespace, so runs work as soon as
it enrols. See [ArgoConnection](#argoconnection) to change the namespaces.

### A dagweave signed by your own CA

If your dagweave's certificate is not one the public trust store already carries,
give the connector the CA that signed it. Without this it cannot enrol: it will not
send an enrolment token over anything but TLS, and it cannot verify TLS it has no
root for.

```
kubectl create secret generic dagweave-ca -n connector-system \
  --from-file=ca.crt=/path/to/your-ca.crt

helm install connector oci://ghcr.io/dagweave/oss/connector \
  --set dagweaveCA.secretName=dagweave-ca \
  ...
```

The bundle is mounted read-only and added to the connector's trust with
`SSL_CERT_DIR`, so the public roots still work. Use `dagweaveCA.key` if the key
inside your Secret is not `ca.crt`.

## What gets installed

| Object | Notes |
| --- | --- |
| Deployment | controller-manager, `replicaCount` replicas, leader election on |
| ServiceAccount | dedicated, name derived from the release |
| ClusterRole + Binding | own-CRD rules always; **feature-gated** Argo/pod/secret rules too, but only while `targetNamespaces` is empty |
| ClusterRole + Binding (`metrics-auth`) | only when metrics are served securely |
| Role + Binding (`-workloads`) | the same feature-gated rules, one pair per entry in `targetNamespaces`, cut down to that entry's own features when it has them |
| Role + Binding (`leader-election`) | namespaced lease/event permissions |
| Role + Binding (`self-update`) | `apps/deployments` get/patch, `resourceNames` pinned to the connector's own Deployment; only when `selfUpdate.enabled` |
| PodDisruptionBudget | `maxUnavailable: 1` |
| Service (`-metrics`) + optional ServiceMonitor | metrics on `:8443` |
| Service (`-otlp`) + optional NetworkPolicy | ClusterIP for Argo's spans, only when `otlpReceiver.enabled`; off by default |
| Service (`-logs`) | ClusterIP for Vector's batches on their way to dagweave-hosted log storage, only when `logForwarder.enabled`; off by default |
| ValidatingAdmissionPolicy + binding (`-pod-labels`) | refuses a pod that stamps the dagweave log labels unless the workflow-controller made it, only when `podLabelGuard.enabled`; off by default, needs Kubernetes 1.30 |
| CustomResourceDefinitions | `ArgoConnection`, `ConnectorConfig` (installed from `crds/`; skip with Helm's `--skip-crds`) |
| ConnectorConfig | cluster-scoped singleton pointing at dagweave |
| ArgoConnection | `default` in the release namespace, serving `argoConnection.namespaces`; skipped when the cluster holds one this release does not own |
| Secret (`-enrollment`) | one-time enrolment token; no private keys |
| DaemonSet + ConfigMap + ServiceAccount + ClusterRole + Binding (`-vector`) | log collection, on by default; runs as root, see below |

Defaults add up to 24 objects across 14 kinds. `docs/security.md` lists them
individually, along with the three that outlive `helm uninstall`.

## ArgoConnection

The connector runs nothing until an ArgoConnection says which Argo Workflows
instance and namespaces it serves. The chart renders one named `default` in the
release namespace, with `argoInstanceID: local`, the namespaces in
`argoConnection.namespaces` (`argo` by default) and the features from the
top-level `features` map. Helm owns it and the connector reconciles it. Change
it with values and `helm upgrade`, never with `kubectl edit`, or the next upgrade
puts it back.

```bash
helm upgrade connector oci://ghcr.io/dagweave/oss/connector -n connector-system \
  --reset-then-reuse-values --set 'argoConnection.namespaces={argo,team-a}'
```

`argoConnection.features` overrides a feature for this connection only.
`argoConnection.extraSpec` takes any other spec field as written, such as
`ephemeralNamespacePrefix`, `argoInstallScope`, `logSink` or the tracing fields
below. With `targetNamespaces` set, each namespace here must be on that list too,
or the connector has no RBAC there. Set `argoConnection.create=false` to manage
your own.

## High availability (default)

The defaults avoid a single point of failure:

- **`replicaCount: 2`**: active/standby via leader election.
- **`leaderElection.enabled: true`**: the manager leader-elects, and the
  Deployment keeps `--leader-elect` so the standby is a hot spare, not a second
  active reconciler.
- **PodDisruptionBudget** `maxUnavailable: 1`: voluntary disruptions (node
  drains, upgrades) can never remove every replica at once. Switch to
  `minAvailable` by setting `podDisruptionBudget.minAvailable`.
- **topologySpreadConstraints** across **`topology.kubernetes.io/zone`** and
  **`kubernetes.io/hostname`**, `whenUnsatisfiable: ScheduleAnyway` by default so
  single-zone / small clusters still schedule. Flip to `DoNotSchedule` for hard
  spreading.
- **Soft podAntiAffinity** on `kubernetes.io/hostname` (preferred). Set
  `podAntiAffinity.type: hard` to require distinct nodes.

All of the above are individually overridable; see `values.yaml`.

## Namespace scoping (`targetNamespaces`)

`targetNamespaces` decides where the feature rules below land. Name your Argo
namespaces and the chart writes a `-workloads` Role plus RoleBinding into each
one, and the manager pins its Argo watches to the same list, so a workflow
anywhere else is invisible to it. Cluster scope then holds the connector's own
two CRDs, the `metrics-auth` pair and Vector's node-level read, and nothing more.

```yaml
targetNamespaces:
  - argo
  - team-data
```

```bash
# no ClusterRole grants secrets once the list is non-empty
helm template connector charts/connector \
  --set connectorConfig.dagweaveEndpoint=https://x --set-string enrollment.token=t --set image.tag=v0.0.0-test \
  --set 'targetNamespaces={argo,team-data}' \
  | yq 'select(.kind == "ClusterRole") | .rules[] | select(.resources[] == "secrets")'   # -> no output
```

Two things it costs. The namespaces have to exist before you install, because
helm writes a Role into each one. And the list only changes when you change it,
so a namespace created later goes unserved until you upgrade. That second one
rules out `features.ephemeralNamespaces` completely, so the chart refuses the
pair.

An empty list keeps the rules cluster-wide. That suits a cluster dedicated to
Argo, and it is the only setting that picks up a new namespace on its own,
but on the defaults it means Secret `get` and pod read in every namespace and
create/delete on Argo workflows anywhere in the cluster. Choose it
explicitly.

### Features per namespace

`submit` in a namespace means read access to every Secret in it. A Workflow's pod
can mount any Secret in its namespace through `secretKeyRef` or a secret volume,
and the Argo controller creates that pod, so anyone who can create a Workflow
there can read the Secret through it. The connector's own `secrets` rule doesn't
come into it.

So a namespace you only want to watch can carry features of its own:

```yaml
targetNamespaces:
  - argo
  - name: reporting
    features: {status: true, submit: false, logs: false, artifacts: false}
```

`argo` takes the top-level `features` map. `reporting` takes its own, and a key it
leaves out comes from the top-level map. Its Role holds the read-only Argo,
ConfigMap and pod rules `status` needs and nothing else. Only `submit`, `status`,
`logs`, `artifacts` and `artifactUploads` can be set per namespace. `logs` can
only be turned off there, because Vector is one DaemonSet for the cluster, and
turning it off drops the namespace from Vector's source. The manager still
watches both namespaces.

The connector checks features per `ArgoConnection`, so the chart renders a
second one, `default-reporting`, serving `reporting` with exactly those features, and
takes `reporting` off `argoConnection.namespaces`. A submit aimed at `reporting` is
refused by the connector because that connection has `submit` off. It never gets
as far as an RBAC denial. The chart refuses an empty `argoConnection.namespaces`
next to such an entry, because an empty list serves every namespace and would
overlap the new connection.

## Feature gating (least privilege)

`features.{submit,status,logs,artifacts,sources,runIdentity,ephemeralNamespaces}`
each gate a block of RBAC rules, placed by `targetNamespaces` above. Disabling a
feature drops exactly its rules:

| Feature | Default | Rules gated |
| --- | --- | --- |
| `submit` | `true` | `argoproj.io` workflows/workflowtemplates/cronworkflows (read-write) |
| `status` | `true` | `argoproj.io` (read-only, only if `submit` off) + core `configmaps` + core `pods` + `metrics.k8s.io` pods |
| `logs` | `true` | nothing on the manager; the Vector DaemonSet and its own ClusterRole |
| `artifacts` | `true` | core `secrets`, `get` only, any served namespace; pinned by `resourceNames` when `argoConnection.extraSpec` names the Secrets |
| `sources` | `false` | core `secrets`, `list`, namespaced Role in the release namespace |
| `runIdentity` | `false` | core `serviceaccounts` + `rbac.authorization.k8s.io` roles/rolebindings, plus the union of every permission template, bound per namespace in `runIdentity.namespaces` |
| `ephemeralNamespaces` | `false` | core `namespaces` create/delete/get/list, and this one is bound cluster-wide |
| `clusterWorkflowTemplates` | `false` | `argoproj.io` `clusterworkflowtemplates` get/create/patch/delete, cluster-wide, and only while `submit` is on |

Those last two rows are the grants no setting can move out of cluster scope,
for the same underlying reason: the objects they name are not in a namespace, so
there is no Role that can hold the verbs and no `targetNamespaces` value that
changes it. Both are off by default and a stock install renders neither.

For `ephemeralNamespaces`, `create` cannot be narrowed by `resourceNames` either,
because the object has no name yet when the check runs. What bounds it is
`spec.ephemeralNamespacePrefix` on your ArgoConnection. The connector will not
create a name outside it, and will not delete a namespace missing the
`dagweave.io/owner` label it writes itself. Leave the prefix empty and nothing is
ever created. It cannot be combined with `targetNamespaces`, and the chart refuses to
install the pair.

For `clusterWorkflowTemplates`, the cost is narrower but worth naming: with
`targetNamespaces` set, `helm template` otherwise shows no cluster-scoped rule
over Argo objects at all, and turning this on ends that. It buys the deploy path
for the Inspector's "Cluster-scoped template" checkbox. The verbs are only what
the executor calls: `get` to classify created vs updated, `create` and `patch`
for the server-side apply, and `delete` for a removal. There is no `list` and no `watch`.

Core `pods` is `list` alone. All three readers List by label:
`podResourcesForWorkflow` for per-node resources, `controllerPodsFor` and
`executorImageVersion` for the Argo version. Nothing looks a pod up by name, and the
manager caches only the Argo types, so no informer watches one behind your back. Unlike
the Secret narrowing below, this one carries no image dependency: a verb nothing calls
cannot be missed by a binary of any age.

The connector's own two CRDs are `get`, `list` and `watch`. The
controllers Get and List them and the manager watches both, while every write lands on
the `/status` subresource, which is a separate rule and keeps `get`, `patch` and
`update`. The connector never creates, deletes, patches or updates an `ArgoConnection`
or a `ConnectorConfig` spec. The chart renders both and Helm writes them. `internal/executor`
refuses to apply either kind at all, so write verbs on these CRDs would hand back what that
refusal takes away: a dagweave that could push a manifest could turn on a feature
you had switched off.

The two Secret grants differ, because the code behind each one needs little. The artifacts
feature fetches exactly two Secrets, `artifactRepoRef` and `databaseOffloadRef`, at the
namespace and name the ArgoConnection gives it, so `get` covers it. The namespace still
cannot be pinned in the chart, since a `SecretReference` can point anywhere. Having no `list` or `watch` takes away the
ability to enumerate every Secret in the cluster. The sources feature only ever lists
Secrets in the connector's own namespace, so its grant is a namespaced Role, not
a ClusterRole rule.

Both narrowings depend on Secrets bypassing the manager's cache. `cmd/main.go` sets
`client.Options.Cache.DisableFor` for `corev1.Secret`, and the status watcher reads through
`mgr.GetAPIReader()` on top of that. Skip either and a single cached `Get` starts an
informer that LISTs and WATCHes Secrets cluster-wide whatever RBAC says. That is why that
narrowing is tied to the image the chart installs: it needs a binary that reads Secrets
uncached, and an older one hangs on a cache sync it can never complete. The published
chart carries that pairing, since the release stamps the tag it built from the same
commit.

The enrolment Role holds three Secret rules. The Secret `connector.enrollmentSecretName`
names gets `get` alone, pinned by `resourceNames`: the connector reads its token there and
never writes, so a secret tool that owns that Secret can reset it without wiping anything.
The identity Secret, `<fullname>-identity`, gets `get` and `update`, pinned the same way.
The connector creates that Secret itself, so the third rule is `create` on Secrets.
`resourceNames` cannot scope a create, so that rule covers any name, but only in the
release namespace, because it is a Role. `list` and `watch` are absent because
`resourceNames` cannot scope either, and each would return every Secret in the release
namespace in one call. Point `ConnectorConfig.enrollmentSecretRef` at a different name and
you have to set `enrollment.secretName` to match, or the connector cannot read its token.

## Enrolment

`enrollment.create` renders a Secret holding the one-time `enrollment.token`
issued by dagweave. The `ConnectorConfig.enrollmentSecretRef` points at it. The
connector only ever reads this Secret. It exchanges the token for a durable identity
and keeps its keypair and enrolled id in a Secret of its own, `<fullname>-identity`
in the release namespace, which it creates. The chart never renders that Secret and
never contains private keys, so Helm, Flux and Argo CD have nothing to diff or prune.

That split is what lets any secret tool own the token Secret. SOPS, External Secrets,
Sealed Secrets and Argo CD self-heal can all put the token Secret back to its template,
or empty or delete it, and nothing breaks.

The token is required on install and optional on every upgrade after that. Leave it
empty on an upgrade and the Secret renders without a `stringData` block, which leaves
the live token alone. Set it on an upgrade and the stored token is replaced, which
changes nothing once the connector has an identity.

If the identity Secret is lost, for example because the release namespace was deleted,
the connector has to enrol again and the old token is spent. Get a new one from dagweave
(remove the cluster and add it again), put it in the enrolment Secret, and the
connector enrols within a minute. The `Enrolled` condition on the `ConnectorConfig` says
the same thing.

Dagweave can also lose the connector, for example when its database is rebuilt or
restored from before the connector enrolled. It then refuses the connector as unknown.
The connector drops the id from its identity Secret but keeps the keypair, then enrols
again with the token in the enrolment Secret. That works only while the token is still
valid. If it is spent, the `Enrolled` condition says to get a new one, as above.

### Where the token ends up

Helm stores the values you installed with in a Secret of its own, so
`helm get values <release>` prints the token back in cleartext for as long as the
release exists. Worth knowing before pasting that output into a ticket. It opens
nothing on an enrolled cluster; see [Enrollment: token bootstrap](../../docs/security.md#enrollment-token-bootstrap)
for why, and set `enrollment.create=false` with a Secret you provision yourself if
you want it out of the release regardless.

The private key in the identity Secret is the credential that stays live, and no
chart setting moves it. `docs/security.md` covers what can reach it.

## Workflow tracing (deep-links, not a trace store)

Recent Argo Workflows releases can export OpenTelemetry spans for a workflow's
whole lifetime: node phase changes, pod creation, lock acquisition, artifact
save and load. **It is off in a stock install.** The controller starts tracing
only when it finds an OTLP endpoint in its own environment, so you switch it on
by putting `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` (or the shared
`OTEL_EXPORTER_OTLP_ENDPOINT`) on the `workflow-controller` Deployment and
pointing it at your collector. There is no `tracing` key in
`workflow-controller-configmap`; the OTEL variables that do live in there
configure the *executor's* traces, not the controller's. See the
[Argo tracing docs](https://argo-workflows.readthedocs.io/en/latest/tracing/).
dagweave neither collects nor stores traces.

What dagweave does is link out to yours. Set the two template fields on the
ArgoConnection and each of that instance's runs grows a whole-run trace link,
with a per-node one on every step. In this chart they go under
`argoConnection.extraSpec`:

```yaml
argoConnection:
  extraSpec:
    # Jaeger's tag search. {namespace}, {name} and {nodeId} are substituted per
    # node; Grafana Tempo and Honeycomb take the same three in their own shapes.
    traceURLTemplate: 'https://jaeger.example.com/search?service=argo-workflows-controller&tags=%7B%22node_id%22%3A%22{nodeId}%22%7D'
    # The whole run. Argo's workflow span carries no node id, so this one drops it.
    workflowTraceURLTemplate: 'https://jaeger.example.com/search?service=argo-workflows-controller&tags=%7B%22namespace%22%3A%22{namespace}%22%2C%22name%22%3A%22{name}%22%7D'
```

Or name your backend and give it a root, and dagweave writes both queries for
you. `traceBackend` is `jaeger` or `tempo`; there is no guessing it from the URL,
because Jaeger answers on its own search page and Tempo is read through Grafana
Explore, and the two take unrelated parameters:

```yaml
argoConnection:
  extraSpec:
    traceBackend: tempo
    # A Grafana root for tempo, a Jaeger UI root for jaeger.
    traceBackendURL: https://grafana.example.com
    # Tempo only, and it is not optional: Grafana Explore has no way to say "the
    # Tempo one", so without a uid it would run TraceQL against whichever
    # datasource your org defaults to. No uid, no links.
    traceBackendDatasource: tempo-prod
```

Name no backend and nothing changes: no links, as before. A template you wrote
by hand wins over anything derived from these.

Argo stamps `name` and `namespace` on the workflow span and adds `node_id` on
each node span, and it writes the trace id onto the Workflow object, where a per-node
link cannot reach it. So both templates are **search queries**
against your backend, not lookups by trace id. Leave a template unset and
that link is not rendered.

That trace id is also how the connector answers whether tracing is on at all.
Every heartbeat scans a page of finished workflows per namespace and reports
what it found, so dagweave can tell you the controller is not tracing instead of
showing you an empty panel. Finding no trace id is evidence, not proof, because the
page is whatever the API server returned first. A namespace with nothing
finished in it yields no verdict. The scan reads
workflow metadata through permissions the `submit` and `status` features already
install; it adds no RBAC of its own.

## OTLP trace receiver (`otlpReceiver.enabled`, off)

Deep links only help if you already run a trace backend. This is the
option for everyone else: the connector accepts Argo's spans itself, sums them
per node, and drops them. There is no collector to install and no trace store to
operate.

```bash
helm upgrade --install connector ... --set otlpReceiver.enabled=true
# then, on the workflow-controller Deployment:
#   OTEL_EXPORTER_OTLP_ENDPOINT=http://connector-otlp.<namespace>.svc:4317
```

That single variable gets you **pod creation** time per node: how long Argo's
controller took to create the step's pod, which the Workflow object does not
record. **Artifact load, artifact save and log save** come from the
executor, not the controller, so they need the same variable on the
executor too (`executor.env` in `workflow-controller-configmap`). Set only the
controller's and you get the smaller breakdown, not a wrong one: a duration
nobody measured is absent, never zero, all the way to the run view.

What reaches dagweave is four durations attached to the per-node status the
`status` feature already sends. No span leaves the cluster, there is no span
table anywhere, and the receiver refuses to be a trace backend for anything else.

### What this does to the network

It is one of the two ports the connector can listen on, and it does not change
the outbound-only story: a `ClusterIP` Service, no `Ingress` template, and no
service-type value to set, so nothing outside the cluster can route to it and no
firewall rule moves. Prove it on your own values:

```bash
helm template connector charts/connector --set otlpReceiver.enabled=true ... | \
  grep -icE 'kind: Ingress|nodePort|LoadBalancer|hostNetwork|hostPort'   # 0
```

Inside the cluster it takes no credentials, because OTLP carries none. Any pod
that can route to the Service can post spans. The damage that buys is bounded:
the reply is empty, so nothing can be read back; the only writable state is a
duration on a node whose id the sender guessed; and the buffers are fixed-size,
so flooding evicts the flooder's own oldest entries and bumps
`connector_otlp_spans_dropped_total`. Watch that counter with
`connector_otlp_spans_received_total` if you want to know the endpoint is doing
what you think.

`otlpReceiver.networkPolicy.enabled` renders a policy narrowing that to peers you
name in `otlpReceiver.networkPolicy.from`. It is off by default and stays a
decision you make, not one the chart makes for you: it does nothing on a CNI that
does not enforce NetworkPolicy, and the labels that identify "the Argo
controller" differ per install. The rendered policy selects the connector pods,
which would otherwise deny the metrics and health ports too, so it re-allows both.

## Logs for runs Dagweave did not start

A Workflow that a CronWorkflow, `argo submit` or Argo CD starts shows up in
Dagweave as a run. In dagweave-hosted mode (`logs.sink.loki.dagweaveHosted=true`)
Vector ships the pods carrying the labels Dagweave stamps when it starts a run
itself, and also every other Argo Workflows pod in the namespaces the chart's
ArgoConnection serves, labelled with the Argo workflow name, namespace, node and
container. The run view reads them back from there.

Those bytes go to dagweave-hosted log storage like any other step's. With
`argoConnection.create=false` the chart can't see which namespaces you serve, so
only the Vector source's bound limits what ships: `targetNamespaces`, or every
namespace when that is empty. Set `logs.adoptedNamespaces` to the namespaces your own ArgoConnection serves to narrow it further; left empty, nothing changes. `podLabelGuard` still covers runs Dagweave started
but not Argo's own workflow label, so a pod wearing that label in a served
namespace can add lines to that run's log view. That stays inside your own team.

## Metrics

Metrics serve on `:8443` over HTTPS with authn/authz by default
(`metrics.secure: true`), which installs the `metrics-auth` ClusterRole
(TokenReview / SubjectAccessReview). controller-runtime generates a self-signed
serving cert, so **cert-manager is not required**. Enable Prometheus scraping
with `metrics.serviceMonitor.enabled=true` (needs the Prometheus Operator CRDs).

## Image versions and pinning

The image reference comes from three values, in this order of precedence:

| Setting | Result |
| --- | --- |
| `image.digest` | `repository@sha256:...`, and self-update refuses to move it |
| `image.tag` | `repository:tag` |
| neither | falls back to `appVersion`, which the release stamps to the build it published alongside the chart |
| neither, and no `appVersion` either | the render fails and says so |

So the published chart installs one specific build, never `latest`. That pin
belongs to the published artifact and not to the chart in git: `appVersion` is
stamped by `helm package --app-version` at release time, and a checkout has no
build of its own to name.

The checkout names no image and refuses to render, so a path install has to say
which build it means. `latest` is not a pin: it is whatever the newest release
moved the tag to. `test/chart` fails if a working-tree render ever resolves to an
image.

### Architectures

The image publishes as a multi-arch index covering `linux/amd64` and `linux/arm64`, so it installs
unchanged on Graviton, Ampere and the ARM node pools on GKE and AKS. A cluster mixing both needs
nothing extra: each node pulls the manifest matching it.

That changes what `image.digest` should be. A tag resolves to an index, not to one
image, so pin the index digest, which is the one on the `Name:` line of `docker buildx imagetools
inspect ghcr.io/dagweave/oss/connector:<tag>`. The per-architecture digests listed under it are one
platform each, and a pod pinned to one of those will not run on a node of any other.

Chart versions are immutable. Charts publish from a `v*` git tag whose number has
to match `Chart.yaml`, and the release fails if that version
is already in the registry, so `0.3.0` is the same bytes whenever you install it.

### Who wins, `helm upgrade` or self-update

Both write the same field, so the order matters. A digest pin wins outright: the
connector refuses a directive that would move it, and nothing touches the image
until you change the value. Without a digest, `helm upgrade` wins at the moment it
runs, and self-update owns the tag in between. An upgrade re-applies the chart's
tag over whatever self-update last wrote, and the next heartbeat moves the
connector forward again if dagweave's target is newer. Neither can loop, because
the version a connector reports is the same string as the tag it was published
under.

If Helm installed the release by server-side apply, as Helm 4 does, self-update
writes the tag under Helm's field manager, so the next upgrade does not conflict.
A connector older than chart 0.17.6 wrote it under its own. If `helm upgrade`
then fails with `conflict with "manager"` on the image, run it once with
`--force-conflicts`.

Set `selfUpdate.enabled=false` if you want the chart to be the only writer.

## Key values

See `values.yaml` for the fully commented set. Common overrides:

```yaml
replicaCount: 2
image:
  repository: ghcr.io/dagweave/oss/connector
  tag: ""            # defaults to the appVersion only a published chart carries
  digest: ""         # sha256:... wins over tag and stops self-update
targetNamespaces: []  # empty = every namespace; list yours to get Roles instead
features:
  submit: true
  status: true
  logs: true
  artifacts: true
topologySpreadConstraints:
  whenUnsatisfiable: ScheduleAnyway   # DoNotSchedule for hard spread
podAntiAffinity:
  type: soft          # or hard
crds:
  install: true
otlpReceiver:
  enabled: false      # in-cluster OTLP receiver; one of two ports the connector can open
  port: 4317
logForwarder:
  enabled: false      # in-cluster log forwarder; only for dagweave-hosted logs
  port: 8082
podLabelGuard:
  enabled: false      # needs k8s 1.30; refuses a forged dagweave.io/workflow-id
  allowedServiceAccounts: []   # e.g. argo/argo, the workflow-controller's own SA
connectorConfig:
  create: true
  dagweaveEndpoint: ""   # required when create=true
enrollment:
  create: true
  token: ""              # required when create=true
```

## Development

```bash
make helm-lint       # helm lint the chart
make helm-template   # render to stdout
# append overrides:  make helm-template HELM_ARGS='--set features.logs=false'
```
