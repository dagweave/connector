#!/usr/bin/env bash
# Watches a connector enrol, for real, from nothing.
#
# hack/chart-cluster-test.sh proves the chart's RBAC lets the connector reach the
# network, by pointing it at a host that does not resolve. This is the other half:
# a real dagweave, a real cluster, a real enrolment token, and a connector that
# has to come back online. A connector that resumes an identity it already has
# proves the resume path and nothing else, so this starts from nothing.
#
# dagweave's Enroll sets Enrolled, records the public key, the cluster id and the
# connector version, and only then flips the status to online. So a row reading
# online means the keypair crossed the wire and dagweave kept its half.
#
# A missing docker daemon or a missing dagweave checkout fails the run.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

dagweave_dir="${DAGWEAVE_DIR:-../dagweave}"
cluster="${ENROL_TEST_CLUSTER:-connector-enrol-test}"
# Its own project, so a dev stack already up survives the teardown.
project="${ENROL_TEST_PROJECT:-dagweave-enrol-test}"
node_image="${ENROL_TEST_NODE_IMAGE:-rancher/k3s:v1.30.4-k3s1}"
api_port="${ENROL_TEST_API_PORT:-8080}"
ns=connector-system
release=enrol-test
img="connector:enrol-test"
api="http://localhost:${api_port}"
tls_port="${ENROL_TEST_TLS_PORT:-8443}"
proxy_name="${ENROL_TEST_PROXY:-enrol-test-tls}"
certs=""
# What the CONNECTOR is pointed at. It must be https and it must be a name the pod
# can resolve, and internal/auth/endpoint.go allows plain http for localhost only,
# which a pod can never be. host.k3d.internal is how a pod reaches the host.
connector_endpoint="https://host.k3d.internal:${tls_port}"
# The connector watches Argo's own types, so a cluster without them is not a
# cluster it can work in. Pinned to what make k3d-up installs, not to go.mod,
# because a test that floats to the newest Argo stops testing this connector.
# Without the CRDs the leader dies on "if kind is a CRD, it should be installed
# before calling Start ... CronWorkflow" and never enrols.
argo_version="${ENROL_TEST_ARGO_VERSION:-v4.1.6}"
argo_manifest="https://github.com/argoproj/argo-workflows/releases/download/${argo_version}/quick-start-minimal.yaml"

need() { command -v "$1" >/dev/null 2>&1 || { echo "enrol-cluster-test: $1 is not on PATH." >&2; exit 1; }; }
need docker
need helm
need kubectl
need curl

docker info >/dev/null 2>&1 || {
	echo "enrol-cluster-test: FAIL, no docker daemon. This gate does not skip; start docker and re-run." >&2
	exit 1
}

[ -d "$dagweave_dir" ] || {
	echo "enrol-cluster-test: FAIL, no dagweave checkout at $dagweave_dir." >&2
	echo "       Pass DAGWEAVE_DIR=<checkout>. A missing checkout is an error here, not a skip," >&2
	echo "       the same as make contract-test." >&2
	exit 1
}
dagweave_dir="$(cd "$dagweave_dir" && pwd)"
# dagweave writes catalog/bundle.json from its pin instead of committing it, and the api image embeds the file.
[ ! -x "$dagweave_dir/scripts/catalog-bundle.sh" ] || GOTOOLCHAIN=auto "$dagweave_dir/scripts/catalog-bundle.sh" --if-stale

# The api publishes a fixed host port, so another listener on it would look like an
# enrolment failure. Report which it is.
if ss -ltn 2>/dev/null | grep -q ":${api_port} "; then
	echo "enrol-cluster-test: FAIL, something is already listening on :${api_port}," >&2
	echo "       which is the port dagweave's compose publishes. A run started into that reads" >&2
	echo "       as a connector that could not enrol. Stop it, or set ENROL_TEST_API_PORT." >&2
	exit 1
fi

# Same shape as k3d below. The dev shell does not carry openssl, so a missing
# binary is fetched.
if command -v openssl >/dev/null 2>&1; then
	openssl() { command openssl "$@"; }
else
	openssl() { nix run nixpkgs#openssl -- "$@"; }
fi

if command -v k3d >/dev/null 2>&1; then
	k3d() { command k3d "$@"; }
else
	k3d() { nix run nixpkgs#k3d -- "$@"; }
fi
compose() { docker compose -p "$project" -f "$dagweave_dir/compose.yaml" "$@"; }
kube() { kubectl --context "k3d-$cluster" "$@"; }

cleanup() {
	echo
	echo "== tearing down =="
	k3d cluster delete "$cluster" >/dev/null 2>&1 || true
	docker rm -f "$proxy_name" >/dev/null 2>&1 || true
	compose down -v --remove-orphans >/dev/null 2>&1 || true
	[ -n "$certs" ] && rm -rf "$certs"
}
trap cleanup EXIT

echo "== starting dagweave from $dagweave_dir =="
# Only the api. Its depends_on brings postgres, and the web build takes minutes this
# test does not need.
compose up -d --build api >/dev/null

for _ in $(seq 1 60); do
	curl -fsS "$api/api/examples" >/dev/null 2>&1 && break
	sleep 2
done
curl -fsS "$api/api/examples" >/dev/null 2>&1 || {
	echo "enrol-cluster-test: FAIL, dagweave never answered on $api." >&2
	compose logs --tail=30 api >&2 || true
	exit 1
}
echo "   dagweave is answering on $api"

echo "== asking dagweave for a connector, exactly as the product does =="
created="$(curl -fsS -X POST "$api/api/connectors" \
	-H 'Content-Type: application/json' -H 'X-Requested-With: enrol-cluster-test' \
	--data '{"name":"enrol-cluster-test"}')"
# The token is a credential. It goes into a variable and a --set-string, never a log.
token="$(printf '%s' "$created" | sed -n 's/.*"enrollmentToken":"\([^"]*\)".*/\1/p')"
id="$(printf '%s' "$created" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')"
[ -n "$token" ] && [ -n "$id" ] || {
	echo "enrol-cluster-test: FAIL, dagweave created no connector to enrol." >&2
	printf '%s\n' "$created" | head -c 300 >&2
	exit 1
}
echo "   connector $id created, token captured (${#token} characters, not printed)"

echo "== building the image and a cluster to run it in =="
docker build -q -t "$img" . >/dev/null
k3d cluster delete "$cluster" >/dev/null 2>&1 || true
k3d cluster create "$cluster" --image "$node_image" --wait --timeout 180s >/dev/null
k3d image import "$img" -c "$cluster" >/dev/null

echo "== a certificate for host.k3d.internal, and a proxy to serve it =="
# The connector refuses to send an enrolment token in cleartext, correctly, so a
# test of enrolment needs real TLS. The certificate is self-signed, generated per
# run and removed at the end, because a checked-in certificate expires.
certs="$(mktemp -d)"
gen() {
	if ! openssl "$@" >"$certs/openssl.log" 2>&1; then
		echo "enrol-cluster-test: FAIL, openssl $1 did not work:" >&2
		tail -5 "$certs/openssl.log" >&2
		exit 1
	fi
}
gen req -x509 -newkey rsa:2048 -sha256 -days 2 -nodes \
	-keyout "$certs/ca.key" -out "$certs/ca.crt" \
	-subj "/CN=enrol-cluster-test CA"
gen req -newkey rsa:2048 -nodes -keyout "$certs/server.key" -out "$certs/server.csr" \
	-subj "/CN=host.k3d.internal"
# The SAN is required: Go ignores the CN and rejects a CN-only certificate.
printf 'subjectAltName=DNS:host.k3d.internal\n' >"$certs/ext"
gen x509 -req -in "$certs/server.csr" -CA "$certs/ca.crt" -CAkey "$certs/ca.key" \
	-CAcreateserial -out "$certs/server.crt" -days 2 -sha256 -extfile "$certs/ext"
chmod 644 "$certs"/*.crt "$certs"/*.key

cat >"$certs/Caddyfile" <<CADDY
{
	auto_https off
	admin off
}
:${tls_port} {
	tls /certs/server.crt /certs/server.key
	reverse_proxy api:8080
}
CADDY

docker rm -f "$proxy_name" >/dev/null 2>&1 || true
docker run -d --name "$proxy_name" --network "${project}_default" \
	-p "${tls_port}:${tls_port}" -v "$certs:/certs:ro" \
	-v "$certs/Caddyfile:/etc/caddy/Caddyfile:ro" caddy:2-alpine >/dev/null
# --resolve, because host.k3d.internal is a name k3d gives its PODS and this check
# runs on the host, where it resolves to nothing. Keeping the name in the URL makes
# curl verify the certificate's SAN, which is what the connector will check.
probe() {
	curl -fsS --cacert "$certs/ca.crt" --resolve "host.k3d.internal:${tls_port}:127.0.0.1" \
		"$connector_endpoint/api/examples" >/dev/null 2>&1
}
for _ in $(seq 1 30); do
	probe && break
	sleep 2
done
probe || {
	echo "enrol-cluster-test: FAIL, the TLS proxy never served $connector_endpoint." >&2
	docker logs "$proxy_name" 2>&1 | tail -15 >&2
	exit 1
}
echo "   $connector_endpoint serves the api over TLS"

echo "== installing Argo Workflows $argo_version, which the connector watches =="
kube create namespace argo >/dev/null 2>&1 || true
# --server-side because Argo's CRDs are far past the 262144-byte annotation limit
# that a client-side apply writes into last-applied-configuration.
if ! kube apply --server-side --force-conflicts -n argo -f "$argo_manifest" >/tmp/argo-apply.$$ 2>&1; then
	echo "enrol-cluster-test: FAIL, could not install Argo $argo_version from" >&2
	echo "       $argo_manifest" >&2
	tail -10 /tmp/argo-apply.$$ >&2
	rm -f /tmp/argo-apply.$$
	exit 1
fi
rm -f /tmp/argo-apply.$$
kube wait --for=condition=Established --timeout=90s crd/cronworkflows.argoproj.io crd/workflows.argoproj.io >/dev/null

echo "== installing the chart, pointed at the dagweave on this host =="
# Before the release, because the chart mounts this by name and a Deployment whose
# volume names a missing Secret never starts a pod.
kube create namespace "$ns" >/dev/null 2>&1 || true
kube -n "$ns" create secret generic enrol-test-ca --from-file=ca.crt="$certs/ca.crt" >/dev/null
# host.k3d.internal is how a pod reaches the host k3d runs on.
helm --kube-context "k3d-$cluster" install "$release" ./charts/connector \
	--namespace "$ns" --create-namespace \
	--set-string connectorConfig.dagweaveEndpoint="$connector_endpoint" \
	--set-string enrollment.token="$token" \
	--set-string dagweaveCA.secretName=enrol-test-ca \
	--set image.repository=connector \
	--set image.tag=enrol-test \
	--set image.pullPolicy=IfNotPresent \
	--wait --timeout 5m >/dev/null

# There is no kubectl patch here: the chart's dagweaveCA mounts the CA itself, so a
# green run shows the chart does it.

echo "== waiting for dagweave to call it online =="
status=""
for _ in $(seq 1 60); do
	row="$(curl -fsS "$api/api/connectors" 2>/dev/null || true)"
	status="$(printf '%s' "$row" | sed -n "s/.*\"id\":\"$id\"[^}]*\"status\":\"\([a-z]*\)\".*/\1/p")"
	[ "$status" = online ] && break
	sleep 3
done

if [ "$status" != online ]; then
	echo
	echo "enrol-cluster-test: FAIL, the connector never reached online. dagweave says: ${status:-nothing}" >&2
	# Every pod, not one. The chart runs two replicas active/passive and only the
	# leader enrols, so `kubectl logs deploy/...` picks a pod arbitrarily and can
	# show the follower waiting on a lease while the leader holds the error.
	echo "--- connector logs, all replicas ---" >&2
	for pod in $(kube -n "$ns" get pods -l app.kubernetes.io/name=connector -o name 2>/dev/null); do
		echo "  [$pod]" >&2
		kube -n "$ns" logs "$pod" --tail=25 >&2 2>&1 || true
	done
	# Whether the cluster can reach the dagweave on the host at all. A connector that
	# cannot resolve host.k3d.internal fails identically to one refused by dagweave,
	# and the two need different fixes.
	echo "--- can a pod reach $api from inside the cluster? ---" >&2
	kube -n "$ns" run reachability --rm -i --restart=Never --image=curlimages/curl:8.11.1 --command -- \
		curl -sS -m 10 -o /dev/null -w 'host.k3d.internal answered HTTP %{http_code}\n' \
		"http://host.k3d.internal:${api_port}/api/examples" >&2 2>&1 || true
	echo "--- dagweave logs ---" >&2
	compose logs --tail=20 api >&2 2>&1 || true
	exit 1
fi

# online alone could be a status set by hand. These are what Enroll writes beside
# it, and they exist only if the keypair crossed the wire.
row="$(curl -fsS "$api/api/connectors")"
missing=""
printf '%s' "$row" | grep -q '"keyFingerprint":"[0-9a-f]' || missing="$missing keyFingerprint"
printf '%s' "$row" | grep -q '"connectorVersion":"[^"]' || missing="$missing connectorVersion"
if [ -n "$missing" ]; then
	echo "enrol-cluster-test: FAIL, online but missing what enrolment writes:$missing" >&2
	echo "       A row that says online without those is a status, not an enrolment." >&2
	exit 1
fi

# One run on the new connector, because enrolled does not mean usable. Everything
# above proves a connector can introduce itself, not that dagweave can then hand it
# work. This joins a fresh enrolment to its first dispatch, in the order a new
# user meets them.
echo
echo "== and one real run on it, which is what connecting a cluster is for =="

# A run without an ArgoConnection dies with
#   executor: resolver: no ArgoConnection serves namespace "argo"
# The chart renders one, so the helm install above is the whole setup. Check it is
# there instead of adding one, which would overlap it and make the run ambiguous.
if ! kube -n "$ns" get argoconnection default >/dev/null 2>&1; then
	echo "enrol-cluster-test: FAIL, the chart made no ArgoConnection, so this run would be refused." >&2
	exit 1
fi
echo "   the chart's ArgoConnection serves namespace argo, with no second step"

wf="$(curl -fsS -X POST "$api/api/workflows" \
	-H 'Content-Type: application/json' -H 'X-Requested-With: enrol-cluster-test' \
	--data '{"name":"enrol-cluster-test","nodes":[{"id":"n1","typeId":"run-container","nodeVersion":"1.0.0","config":{"image":"alpine:3.20","command":"sh","args":["-c","echo enrolled and running"]}}],"edges":[],"params":[]}' |
	sed -n 's/.*"id":"\([^"]*\)".*/\1/p')"
[ -n "$wf" ] || {
	echo "enrol-cluster-test: FAIL, dagweave would not save a workflow to run." >&2
	exit 1
}

# Both fields are required or the endpoint answers a bare 400: it wants the
# connector and the namespace, and Argo lives in argo because this script installed
# it there. No -f, which would hide the response body.
run_code="$(curl -sS -o /tmp/enrol-run.$$ -w '%{http_code}' -X POST "$api/api/workflows/$wf/run" \
	-H 'Content-Type: application/json' -H 'X-Requested-With: enrol-cluster-test' \
	--data "{\"connectorId\":\"$id\",\"namespace\":\"argo\"}")"
run="$(cat /tmp/enrol-run.$$)"
rm -f /tmp/enrol-run.$$
if [ "$run_code" != 200 ]; then
	echo "enrol-cluster-test: FAIL, dagweave refused to dispatch to the connector it just enrolled." >&2
	echo "       HTTP $run_code: $run" >&2
	exit 1
fi
# The run endpoint answers {"runId": "..."}.
run_id="$(printf '%s' "$run" | sed -n 's/.*"runId":"\([^"]*\)".*/\1/p')"
[ -n "$run_id" ] || {
	echo "enrol-cluster-test: FAIL, the dispatch was accepted and named no run." >&2
	echo "       dagweave said: $run" >&2
	exit 1
}
echo "   dispatched run $run_id"

# Three minutes: the image has to be pulled onto a cluster created minutes ago, so
# the first run is the slowest.
phase=""
for _ in $(seq 1 90); do
	phase="$(curl -fsS "$api/api/runs/$run_id" | sed -n 's/.*"phase":"\([^"]*\)".*/\1/p')"
	# dagweave reports phases in upper case (SUCCEEDED, RUNNING), unlike Argo.
	case "$phase" in SUCCEEDED | FAILED | ERROR) break ;; esac
	sleep 2
done
if [ "$phase" != SUCCEEDED ]; then
	echo "enrol-cluster-test: FAIL, the run on a freshly enrolled connector ended ${phase:-nothing}, want SUCCEEDED." >&2
	echo "       A connector that enrols and cannot be given work is not connected." >&2
	echo "       dagweave says: $(curl -sS "$api/api/runs/$run_id" | head -c 400)" >&2
	kube -n argo get wf 2>&1 | tail -5 >&2 || true
	kube -n argo get pods 2>&1 | tail -8 >&2 || true
	exit 1
fi
echo "   the run succeeded on a connector that did not exist ten minutes ago"

echo
echo "enrol-cluster-test: PASS. A connector installed from this chart enrolled with a real"
echo "dagweave, came back online carrying the key fingerprint and version that only a"
echo "completed enrolment writes, and then ran a workflow dagweave dispatched to it."
