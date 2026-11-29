#!/usr/bin/env bash
# Installs the connector chart on a real, throwaway cluster and checks the one
# thing nothing else checks: that the chart's own RBAC lets the connector get as
# far as the network.
#
# Why it is needed: nothing else checks this. test/contract runs a real Runner
# against a real dagweave, but on envtest with a client holding every permission,
# so it cannot see what the chart grants. test/e2e deploys through kustomize
# (`make install`, `make deploy`) and asserts the pod runs and serves metrics,
# which is not the artefact users install. make helm-lint and helm-template check
# YAML, not behaviour. Unit tests use a fake client with no RBAC, so they cannot see
# a missing permission either, such as "secrets ... is forbidden: cannot update
# resource secrets" when the connector persists its keypair and RBAC grants only
# get/list/watch.
#
# What it asserts: it points the connector at an endpoint that does not resolve, so
# enrolment must fail, and it checks how it fails: on the network, never on
# permissions. A run is green when the connector is up, has written its keypair
# into the identity Secret, and has logged no authorization refusal. Proving a
# successful enrolment needs a dagweave to enrol against; hack/enrol-cluster-test.sh
# does that.
#
# No docker daemon fails the run.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

cluster="${CHART_TEST_CLUSTER:-connector-chart-test}"
# nixpkgs' k3d still defaults to k3s v1.21, and the chart's Chart.yaml floor is
# kubeVersion ">=1.25.0-0", so the default node image fails the install before
# anything here is exercised. Pin one, and pin it near what clusters commonly run
# and not at the newest tag, so this tests a version users run.
node_image="${CHART_TEST_NODE_IMAGE:-rancher/k3s:v1.30.4-k3s1}"
ns=connector-system
release=chart-test
img="connector:chart-test"
# Any host that does not resolve. The connector must reach the network and fail there.
endpoint="${CHART_TEST_ENDPOINT:-https://dagweave.invalid}"

need() { command -v "$1" >/dev/null 2>&1 || { echo "chart-cluster-test: $1 is not on PATH." >&2; exit 1; }; }
need docker
need helm
need kubectl

if ! docker info >/dev/null 2>&1; then
	echo "chart-cluster-test: FAIL, no docker daemon. This gate does not skip; start docker and re-run." >&2
	exit 1
fi

# k3d is fetched when missing, because it is the only tool here the dev shell
# does not already provide.
if command -v k3d >/dev/null 2>&1; then
	k3d() { command k3d "$@"; }
else
	k3d() { nix run nixpkgs#k3d -- "$@"; }
fi

kube() { kubectl --context "k3d-$cluster" "$@"; }

cleanup() {
	echo
	echo "== tearing down =="
	k3d cluster delete "$cluster" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "== building the image the chart will run =="
docker build -q -t "$img" . >/dev/null

echo "== creating cluster $cluster on $node_image =="
k3d cluster delete "$cluster" >/dev/null 2>&1 || true
k3d cluster create "$cluster" --image "$node_image" --wait --timeout 180s >/dev/null
k3d image import "$img" -c "$cluster" >/dev/null

echo "== installing the chart =="
# A checkout carries no appVersion, so the chart refuses to guess a build and the
# tag has to be named. The token is never redeemed: the endpoint does not resolve.
# No --wait: helm 4 waits for the ConnectorConfig to be Ready, which needs an enrolment this endpoint never allows.
helm --kube-context "k3d-$cluster" install "$release" ./charts/connector \
	--namespace "$ns" --create-namespace \
	--set-string connectorConfig.dagweaveEndpoint="$endpoint" \
	--set-string enrollment.token=chart-test-token-never-redeemed \
	--set image.repository=connector \
	--set image.tag=chart-test \
	--set image.pullPolicy=IfNotPresent \
	--timeout 4m

echo "== letting it try to enrol =="
deploy="$(kube -n "$ns" get deploy -o jsonpath='{.items[0].metadata.name}')"
kube -n "$ns" rollout status "deploy/$deploy" --timeout=2m
sleep 20

logs="$(kube -n "$ns" logs "deploy/$deploy" --tail=400 2>&1 || true)"

fail=0

# The canary: the shape an RBAC refusal prints.
if grep -qiE 'is forbidden|cannot (get|list|watch|create|update|patch|delete) resource|RBAC' <<<"$logs"; then
	echo
	echo "chart-cluster-test: FAIL, the chart's RBAC refused the connector something it needs." >&2
	grep -iE 'is forbidden|cannot (get|list|watch|create|update|patch|delete) resource|RBAC' <<<"$logs" | head -5 >&2
	fail=1
fi

# The connector creates its own identity Secret before it enrols and keeps the
# keypair there. RBAC grants create on Secrets in this namespace and get and
# update on that one name. If the create is refused the key never lands. The
# enrollment Secret must stay as the chart wrote it: the connector only reads it.
secret="$(kube -n "$ns" get secret -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | grep -- '-identity$' | head -1 || true)"
if [ -z "$secret" ]; then
	echo "chart-cluster-test: FAIL, no identity Secret exists, so the connector could not create one." >&2
	fail=1
else
	names="$(kube -n "$ns" get secret "$secret" -o json | grep -oE '"[a-zA-Z0-9._-]+":' | tr -d '":' | sort -u | tr '\n' ' ')"
	echo "   identity Secret $secret carries: $names"
	if ! grep -q 'private-key' <<<"$names"; then
		echo "chart-cluster-test: FAIL, the identity Secret holds no keypair." >&2
		fail=1
	fi
fi
enrol="$(kube -n "$ns" get secret -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | grep -- '-enrollment$' | head -1 || true)"
if [ -n "$enrol" ] && kube -n "$ns" get secret "$enrol" -o json | grep -q '"private-key"'; then
	echo "chart-cluster-test: FAIL, the connector wrote its keypair into the enrollment Secret, which it must only read." >&2
	fail=1
fi

# The positive control: it must actually have tried and failed on the network. A
# connector that never reached the wire proves nothing about its permissions.
if ! grep -qiE 'no such host|lookup|dial|connection refused|transport|unavailable|enroll' <<<"$logs"; then
	echo "chart-cluster-test: FAIL, nothing in the log shows an enrolment attempt reaching the network." >&2
	echo "   Without that this run proves nothing: the connector may have stopped before RBAC mattered." >&2
	printf '%s\n' "$logs" | tail -20 >&2
	fail=1
fi

echo
if [ "$fail" -eq 0 ]; then
	echo "chart-cluster-test: PASS. The chart installs, the connector starts, keeps its keypair,"
	echo "reaches the network and is refused by nothing but $endpoint not existing."
else
	exit 1
fi
