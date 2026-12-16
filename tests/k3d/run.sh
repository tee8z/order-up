#!/usr/bin/env bash
# Disposable Linux-only preflight for a single local Docker daemon.
set -Eeuo pipefail
umask 077
cd "$(dirname "$0")"
unset DOCKER_CONTEXT DOCKER_TLS_VERIFY DOCKER_CERT_PATH KUBERNETES_MASTER KUBERNETES_SERVICE_HOST KUBERNETES_SERVICE_PORT
export DOCKER_HOST=unix:///var/run/docker.sock
tmp=$(mktemp -d)
export HOME="$tmp" KUBECONFIG="$tmp/config" DOCKER_CONFIG="$tmp/.docker"
task_label=sandbox.users.io/order-up-verification
name=outest-$(cut -c1-12 /proc/sys/kernel/random/uuid)
node=k3d-$name-server-0
context=k3d-$name
image='docker.io/rancher/k3s@sha256:3bbeca94f0c61095d6426f42985d54f0d287bdacb24234041df12533a2ce133e'
# k3d 5.8.3 needs the shared image volume when creating its tools node.
export K3D_IMAGE_TOOLS=ghcr.io/k3d-io/k3d-tools@sha256:c5ceb2b9e8ff2cf55917b0bee8bc9c54fe1483a16366b734117e2cfac1417bed
controller=registry.k8s.io/agent-sandbox/agent-sandbox-controller
digest=sha256:31d7b52e203f7ee833e7d0050e2ba3a97be88c980387f7128c831798eb0a38d3
created=false
port=$(python3 -c 'import socket
with socket.socket() as s:
    s.bind(("127.0.0.1",0))
    print(s.getsockname()[1])')
function report_usage() {
    local pid
    pid=$(docker inspect -f '{{.State.Pid}}' "$node")
    local cg
    cg=/sys/fs/cgroup$(cut -d: -f3 "/proc/$pid/cgroup")
    echo "server cgroup peak bytes=$(cat "$cg/memory.peak") cpu $(head -1 "$cg/cpu.stat")"
}
function cleanup() {
    local status=$? start=$SECONDS
    trap - EXIT ERR
    set +e
    if [[ $created == true ]]; then
        if docker inspect "$node" >/dev/null 2>&1; then
            if [[ $(docker inspect -f '{{.State.Running}}' "$node") == true ]]; then
                report_usage
                # Let K3s shut down all nested containers before k3d removes the node.
                docker stop --timeout 45 "$node" >/dev/null || timeout 30 docker wait "$node"
            fi
        fi
        k3d cluster delete "$name" >/dev/null || status=1
        if docker container inspect "$node" >/dev/null 2>&1 ||
            docker container inspect "$context-tools" >/dev/null 2>&1 ||
            docker network inspect "$context" >/dev/null 2>&1 ||
            docker volume inspect "$context-images" >/dev/null 2>&1; then
            echo "Residual resources for $name" >&2
            status=1
        fi
    fi
    rm -rf -- "$tmp"
    echo "cleanup seconds=$((SECONDS-start)) total=$SECONDS exit=$status"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
echo "trial $name"
docker info --format '{{.ServerVersion}} {{.CgroupVersion}}'
if docker container inspect "$node" >/dev/null 2>&1 || docker network inspect "$context" >/dev/null 2>&1; then
    exit 1
fi
curl --fail --silent --show-error --location --max-time 45 https://github.com/kubernetes-sigs/agent-sandbox/releases/download/v1.0.14/sandbox-with-extensions.yaml >"$tmp/release.yaml"
echo "7cabe92916d420097f3f540f4b7e8b5bd93fcd38ed9a159e00e8b8a5f9489a40  $tmp/release.yaml" | sha256sum -c -
sed "s|image: $controller:v1.0.14$|image: $controller@$digest|" "$tmp/release.yaml" >"$tmp/local.yaml"
grep -Fq "image: $controller@$digest" "$tmp/local.yaml"
if ! docker image inspect "$K3D_IMAGE_TOOLS" >/dev/null 2>&1; then
    docker pull -q "$K3D_IMAGE_TOOLS"
fi
if ! docker image inspect "$image" >/dev/null 2>&1; then
    docker pull -q "$image"
fi
echo "image bytes=$(docker image inspect "$image" --format '{{.Size}}') preparation seconds=$SECONDS"
started=$SECONDS
created=true
k3d cluster create "$name" --image "$image" --servers 1 --agents 0 --servers-memory 4g \
    --api-port "127.0.0.1:$port" --no-lb \
    --kubeconfig-update-default=false --kubeconfig-switch-context=false \
    --k3s-arg '--disable=traefik,servicelb,metrics-server@server:0' \
    --wait=false --timeout 120s
echo "setting runtime caps"
docker update --cpus 2 "$node" >/dev/null
docker inspect "$node" | jq -e --arg port "$port" '.[0].HostConfig |
  .Memory == 4294967296 and .NanoCpus == 2000000000 and
  (.PortBindings | [ .[][] ]) == [{"HostIp":"127.0.0.1","HostPort":$port}]' >/dev/null
echo "waiting for loopback API"
curl -ksS --retry 8 --retry-max-time 100 --retry-all-errors --connect-timeout 3 --max-time 6 "https://127.0.0.1:$port/readyz" -o /dev/null
k3d kubeconfig get "$name" >"$KUBECONFIG"
function local_kubectl() {
    kubectl --kubeconfig "$KUBECONFIG" --context "$context" --request-timeout 130s "$@"
}
[[ $(kubectl config current-context) == "$context" ]]
[[ $(local_kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}') == "https://127.0.0.1:$port" ]]
local_kubectl wait --for=create "node/$node" --timeout=60s
local_kubectl wait --for=condition=Ready "node/$node" --timeout=100s
echo "ready seconds=$((SECONDS-started))"
local_kubectl version -o json | jq -er '.serverVersion.gitVersion|select(startswith("v1.35.11+"))'
local_kubectl apply --server-side -f "$tmp/local.yaml" >"$tmp/apply.txt"
local_kubectl wait --for=condition=Established --timeout=45s crd/{sandboxclaims.extensions,sandboxes,sandboxtemplates.extensions,sandboxwarmpools.extensions}.agents.x-k8s.io
if ! local_kubectl -n agent-sandbox-system rollout status deployment/agent-sandbox-controller --timeout=110s; then
    local_kubectl get pods -A
    local_kubectl get events -A --field-selector type=Warning |tail -8
    exit 1
fi
echo "extensions ready seconds=$((SECONDS-started))"
local_kubectl get pods -A

function kitchen() {
    local ns=$1
    shift
    local_kubectl -n "$ns" --as="system:serviceaccount:$ns:controller" "$@"
}

function wait_for_quota() {
    local ns=$1 field=$2 expected=$3
    local_kubectl -n "$ns" wait --for=jsonpath="{.status.$field.count/sandboxclaims\.extensions\.agents\.x-k8s\.io}=$expected" resourcequota/workers --timeout=40s
}

function prepare_kitchen() {
    local ns=$1
    local_kubectl create namespace "$ns"
    local_kubectl label namespace "$ns" pod-security.kubernetes.io/enforce=restricted
    local_kubectl -n "$ns" create serviceaccount controller
    local_kubectl -n "$ns" create serviceaccount verifier
    local_kubectl -n "$ns" create role claims --verb=get,list,watch,create,delete --resource=sandboxclaims.extensions.agents.x-k8s.io
    local_kubectl -n "$ns" create role observe --verb=get,list,watch --resource=pods,resourcequotas
    for role in claims observe; do
        local_kubectl -n "$ns" create rolebinding "$role" --role="$role" --serviceaccount="$ns:controller"
    done
    local_kubectl -n "$ns" apply -f storage.yaml -f workers.yaml -f owner.yaml
    wait_for_quota "$ns" used 0
    kitchen "$ns" get pods -l app=verifier -o json | jq -e '.items|length==0' >/dev/null
}

function submit_claim() {
    local ns=$1 claim=$2 other=$3 hold=${4:-false} mirror_ip other_ip
    mirror_ip=$(local_kubectl -n "$ns" get pod owner -o jsonpath='{.status.podIP}')
    other_ip=$(local_kubectl -n "$other" get pod owner -o jsonpath='{.status.podIP}')
    [[ -n $mirror_ip && -n $other_ip && $mirror_ip != "$other_ip" ]]
    kitchen "$ns" create -f - <<YAML
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxClaim
metadata:
  name: worker-$claim
  labels: {voltage.cloud/worker-task: "$claim"}
spec:
  warmPoolRef: {name: verify}
  env:
    - {name: ORDER_UP_VERIFY, containerName: verifier, value: "$ns-result"}
    - {name: HOLD_FOR_CANCEL, containerName: verifier, value: "$hold"}
    - {name: MIRROR, containerName: verifier, value: "$mirror_ip"}
    - {name: OTHER, containerName: verifier, value: "$other_ip"}
  additionalPodMetadata:
    labels: {"$task_label": "$claim"}
  lifecycle:
    shutdownTime: "$(date -u -d '+5 minutes' +%FT%TZ)"
    shutdownPolicy: Delete
    ttlSecondsAfterFinished: 240
YAML
}

function expect_quota_refusal() {
    if submit_claim "$@" 2>"$tmp/quota"; then
        echo "quota not enforced" >&2
        return 1
    fi
    grep -q 'exceeded quota' "$tmp/quota" || { cat "$tmp/quota" >&2; return 1; }
}

function validate_kitchen() {
    local ns=$1 other=$2
    for op in 'get sandboxclaims/worker-task' 'delete sandboxclaims/worker-task' 'get pods' 'get pvc'; do
        read -r -a args <<<"$op"
        if local_kubectl --as="system:serviceaccount:$ns:controller" -n "$other" "${args[@]}" 2>"$tmp/denied"; then
            echo "unexpected cross-namespace access" >&2
            return 1
        fi
        grep -q 'Forbidden' "$tmp/denied" || { cat "$tmp/denied" >&2; return 1; }
    done
    expect_quota_refusal "$ns" overflow "$other"
    kitchen "$ns" wait --for=create pods -l "$task_label=task" --timeout=50s
    kitchen "$ns" wait --for=jsonpath='{.status.containerStatuses[0].state.terminated.exitCode}' pods -l "$task_label=task" --timeout=80s
    local sandbox message
    sandbox=$(kitchen "$ns" get sandboxclaims/worker-task -o json |
        jq -er 'select(.metadata.labels["voltage.cloud/worker-task"] == "task") | .status.sandbox.name | select(length > 0)')
    message=$(kitchen "$ns" get pods -l "$task_label=task" -o json | jq -er --arg sandbox "$sandbox" --arg expected "$ns-result" '
        select((.items | length) == 1) | .items[0] | select(
          .metadata.labels.app=="verifier" and
          any(.metadata.ownerReferences[]; .kind=="Sandbox" and .name==$sandbox) and
          .metadata.deletionTimestamp == null and .spec.automountServiceAccountToken == false and
          (.status.containerStatuses[] | select(.name=="verifier").state.terminated |
            .exitCode == 0 and .message == $expected)) |
          .status.containerStatuses[] | select(.name=="verifier").state.terminated.message')
    # Persist exactly the validated message before removing the worker.
    printf '%s' "$message" |
        local_kubectl -n "$ns" exec -i owner -c history -- sh -ec 'test ! -e /history/result && cat > /history/result'
    echo "PASS $ns isolation, quota, Git fetch and cold result"
}

function wait_for_live_worker() {
    local ns=$1 claim=$2
    kitchen "$ns" wait --for=create pods -l "$task_label=$claim" --timeout=50s
    kitchen "$ns" wait --for=condition=Ready pods -l "$task_label=$claim" --timeout=40s
}

# Check every slot is still running and return the identities outside the slot being replaced.
function surviving_workers() {
    local ns=$1 limit=$2 exclude=$3
    kitchen "$ns" get pods -l app=verifier -o json |
        jq -ce --arg label "$task_label" --arg exclude "$exclude" --argjson limit "$limit" '
            .items | select(length == $limit and all(.[];
                .metadata.deletionTimestamp == null and .status.containerStatuses[0].state.running != null)) |
            map(select(.metadata.labels[$label] != $exclude) | .metadata.uid) |
            select(length == $limit - 1) | sort'
}

function exercise_quota_recovery() {
    local ns=$1 other=$2 limit=$3 i survivors after
    local_kubectl -n "$ns" patch resourcequota workers --type=merge \
        -p '{"spec":{"hard":{"count/sandboxclaims.extensions.agents.x-k8s.io":"'"$limit"'"}}}'
    wait_for_quota "$ns" hard "$limit"
    for ((i=1; i<=limit; i++)); do
        submit_claim "$ns" "slot-$i" "$other" true
    done
    for ((i=1; i<=limit; i++)); do
        wait_for_live_worker "$ns" "slot-$i"
    done
    expect_quota_refusal "$ns" waiting "$other" true
    survivors=$(surviving_workers "$ns" "$limit" slot-1)
    kitchen "$ns" delete sandboxclaims/worker-slot-1 --cascade=foreground --timeout=60s
    kitchen "$ns" wait --for=delete pods -l "$task_label=slot-1" --timeout=60s
    wait_for_quota "$ns" used "$((limit-1))"

    # The fixture retries the same refused request once the API reports a free slot.
    submit_claim "$ns" waiting "$other" true
    wait_for_live_worker "$ns" waiting
    wait_for_quota "$ns" used "$limit"
    after=$(surviving_workers "$ns" "$limit" waiting)
    [[ $after == "$survivors" ]]

    # Delete only expected claims so an extra dispatch would fail the drain check.
    local -a remaining=(worker-waiting)
    for ((i=2; i<=limit; i++)); do
        remaining+=("worker-slot-$i")
    done
    kitchen "$ns" delete sandboxclaims "${remaining[@]}" --cascade=foreground --timeout=60s
    kitchen "$ns" wait --for=delete pods -l app=verifier --timeout=60s
    wait_for_quota "$ns" used 0
    local_kubectl -n "$ns" get pods,sandboxes,sandboxclaims -o json |
        jq -e '.items | length == 1 and .[0].kind == "Pod" and .[0].metadata.name == "owner"' >/dev/null
    echo "PASS $ns quota $limit, live cancellation, waiting claim retry and drain"
}

function fixture_diagnostics() {
    trap - ERR
    local_kubectl get pods,sandboxclaims,sandboxes,resourcequotas -A || true
    local_kubectl get sandboxclaims -A -o json | jq -r '.items[] | .status.conditions[]? | [.reason,.message] | @tsv' || true
    for ns in kitchen-a kitchen-b; do
        local_kubectl -n "$ns" logs owner -c seed --tail=4 2>/dev/null || true
        local_kubectl -n "$ns" logs -l "$task_label=task" -c verifier --tail=6 2>/dev/null || true
    done
    local_kubectl get events -A --field-selector type=Warning |tail -6 || true
    local_kubectl get pods -A -l "$task_label=task" -L app || true
    local_kubectl get networkpolicy -A || true
    docker logs "$node" 2>&1 | grep -Eio 'kube-router|netpol|network policy|ipset.{0,12}error' |tail -6 || true
}
trap fixture_diagnostics ERR
for kitchen_id in kitchen-a kitchen-b; do
    prepare_kitchen "$kitchen_id"
done
for kitchen_id in kitchen-a kitchen-b; do
    local_kubectl -n "$kitchen_id" wait --for=condition=Ready pod/owner --timeout=100s
done
submit_claim kitchen-a task kitchen-b
submit_claim kitchen-b task kitchen-a
validate_kitchen kitchen-a kitchen-b
validate_kitchen kitchen-b kitchen-a
for kitchen_id in kitchen-a kitchen-b; do
    kitchen "$kitchen_id" delete sandboxclaims/worker-task --cascade=foreground --timeout=60s
    kitchen "$kitchen_id" wait --for=delete pods -l "$task_label=task" --timeout=60s
    local_kubectl -n "$kitchen_id" delete pod/owner --timeout=45s
    local_kubectl -n "$kitchen_id" get pods,sandboxes,sandboxclaims -o json | jq -e '.items|length==0' >/dev/null
    local_kubectl -n "$kitchen_id" create -f owner.yaml
    local_kubectl -n "$kitchen_id" wait --for=condition=Ready pod/owner --timeout=80s
    result=$(local_kubectl -n "$kitchen_id" exec owner -c history -- cat /history/result)
    [[ $result == "$kitchen_id-result" ]]
    echo "PASS $kitchen_id independent PVC after pod replacement"
done
exercise_quota_recovery kitchen-a kitchen-b 4
exercise_quota_recovery kitchen-a kitchen-b 2
echo "PASS two kitchens drained at ${SECONDS}s"
