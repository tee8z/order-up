#!/usr/bin/env bash
# Disposable Linux-only cross-pod K3s v1.35.11 benchmark & validation harness for
# fast Rust verification:
#   1. Cross-pod Git fetch & internal verify ref (refs/order-up/verify/<sha>)
#      across 3 concurrent verifier pods over cluster TLS.
#   2. Cross-pod warm target/ fingerprint reuse (Pod A warmer -> Pod B PR pod)
#      proving 0 dependency / build.rs recompilation on a 1-file PR edit.
#   3. Cross-pod compile-once -> zero-compile Stage B fan-out with K8s 1.35
#      native sidecars (postgres:17-alpine on tmpfs emptyDir + redis:7-alpine).
#   4. Cross-pod sccache WebDAV RO vs RW + NetworkPolicy egress enforcement.
set -Eeuo pipefail
umask 077
cd "$(dirname "$0")"

unset DOCKER_CONTEXT DOCKER_TLS_VERIFY DOCKER_CERT_PATH KUBERNETES_MASTER KUBERNETES_SERVICE_HOST KUBERNETES_SERVICE_PORT
export DOCKER_HOST=unix:///var/run/docker.sock

for bin in docker k3d kubectl jq python3 openssl curl; do
    if ! command -v "$bin" >/dev/null 2>&1; then
        echo "missing required tool in PATH: $bin" >&2
        exit 1
    fi
done

tmp=$(mktemp -d)
chmod 755 "$tmp"

export HOME="$tmp/home" KUBECONFIG="$tmp/config" DOCKER_CONFIG="$tmp/.docker"
mkdir -p "$HOME" "$DOCKER_CONFIG"

name=oubench-$(cut -c1-12 /proc/sys/kernel/random/uuid)
node=k3d-$name-server-0
context=k3d-$name
ns=order-up-ci
task_label=sandbox.users.io/order-up-verification

# Exact pinned cluster & controller digests (matching tests/k3d/run.sh).
k3s_image='docker.io/rancher/k3s@sha256:3bbeca94f0c61095d6426f42985d54f0d287bdacb24234041df12533a2ce133e'
export K3D_IMAGE_TOOLS='ghcr.io/k3d-io/k3d-tools@sha256:c5ceb2b9e8ff2cf55917b0bee8bc9c54fe1483a16366b734117e2cfac1417bed'
controller='registry.k8s.io/agent-sandbox/agent-sandbox-controller'
controller_digest='sha256:31d7b52e203f7ee833e7d0050e2ba3a97be88c980387f7128c831798eb0a38d3'
sandbox_release_sha256='7cabe92916d420097f3f540f4b7e8b5bd93fcd38ed9a159e00e8b8a5f9489a40'

rust_bench_image="${OU_BENCH_RUST_IMAGE:-ou-bench-rust:v1}"
runner_bench_image="${OU_BENCH_RUNNER_IMAGE:-ou-bench-runner:v1}"
pg_image='postgres:17-alpine'
redis_image='redis:7-alpine'
sccache_version='v0.21.0'
sccache_sha256='178e37c0b0d48f8f95f72b6ea9e1f2c1327be93822dc98de36d25c851dc65c80'

created=false
port=$(python3 -c 'import socket
with socket.socket() as s:
    s.bind(("127.0.0.1",0))
    print(s.getsockname()[1])')

function local_kubectl() {
    kubectl --kubeconfig "$KUBECONFIG" --context "$context" --request-timeout 130s "$@"
}

function report_usage() {
    local pid cg
    pid=$(docker inspect -f '{{.State.Pid}}' "$node" 2>/dev/null || true)
    if [[ -n $pid && -r "/proc/$pid/cgroup" ]]; then
        cg=/sys/fs/cgroup$(cut -d: -f3 "/proc/$pid/cgroup")
        if [[ -r "$cg/memory.peak" && -r "$cg/cpu.stat" ]]; then
            echo "server cgroup peak bytes=$(cat "$cg/memory.peak") cpu $(head -1 "$cg/cpu.stat")"
        fi
    fi
}

function cleanup() {
    local status=$? start=$SECONDS
    trap - EXIT ERR
    set +e
    if [[ $created == true ]]; then
        if docker inspect "$node" >/dev/null 2>&1; then
            if [[ $(docker inspect -f '{{.State.Running}}' "$node") == true ]]; then
                report_usage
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

function fixture_diagnostics() {
    trap - ERR
    echo "=== BENCH DIAGNOSTICS ===" >&2
    local_kubectl get pods,sandboxclaims,sandboxes,svc,networkpolicy -A >&2 || true
    local_kubectl -n "$ns" get events --sort-by=.lastTimestamp | tail -20 >&2 || true
    for pod in git-mirror artifact-proxy sccache-proxy controller; do
        echo "--- logs $pod ---" >&2
        local_kubectl -n "$ns" logs "$pod" --tail=25 2>/dev/null >&2 || true
    done
    for pod in $(local_kubectl -n "$ns" get pods -l voltage.cloud/ci-role=verifier -o jsonpath='{.items[*].metadata.name}' 2>/dev/null || true); do
        echo "--- logs $pod ---" >&2
        local_kubectl -n "$ns" logs "$pod" -c verifier --tail=40 2>/dev/null >&2 || true
    done
}
trap fixture_diagnostics ERR

echo "bench trial $name"
docker info --format 'docker={{.ServerVersion}} cgroup={{.CgroupVersion}}'

# ---------------------------------------------------------------------------
# 1. Prepare deterministic lightweight bench images (cached in local Docker)
# ---------------------------------------------------------------------------
if ! docker image inspect "$rust_bench_image" >/dev/null 2>&1; then
    echo "building $rust_bench_image (Rust 1.89 + git + python3 + openssl + zstd + sccache $sccache_version)..."
    mkdir -p "$tmp/docker-rust"
    cat >"$tmp/docker-rust/Dockerfile" <<DOCKERFILE
FROM docker.io/library/rust:1.89-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends \
      git python3 openssl curl zstd ca-certificates \
    && rm -rf /var/lib/apt/lists/*
RUN curl -fsSL "https://github.com/mozilla/sccache/releases/download/${sccache_version}/sccache-${sccache_version}-x86_64-unknown-linux-musl.tar.gz" -o /tmp/sccache.tar.gz \
    && echo "${sccache_sha256}  /tmp/sccache.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/sccache.tar.gz -C /tmp \
    && mv "/tmp/sccache-${sccache_version}-x86_64-unknown-linux-musl/sccache" /usr/local/bin/sccache \
    && chmod 0755 /usr/local/bin/sccache \
    && rm -rf /tmp/sccache*
DOCKERFILE
    docker build --provenance=false --sbom=false -q -t "$rust_bench_image" "$tmp/docker-rust" >/dev/null
fi

if ! docker image inspect "$runner_bench_image" >/dev/null 2>&1; then
    echo "building $runner_bench_image (zero-compiler Stage B runner: NO rustc/cargo/git)..."
    mkdir -p "$tmp/docker-runner"
    cat >"$tmp/docker-runner/Dockerfile" <<'DOCKERFILE'
FROM docker.io/library/debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
      python3 curl zstd ca-certificates \
    && rm -rf /var/lib/apt/lists/*
DOCKERFILE
    docker build --provenance=false --sbom=false -q -t "$runner_bench_image" "$tmp/docker-runner" >/dev/null
fi

for img in "$K3D_IMAGE_TOOLS" "$k3s_image" "$pg_image" "$redis_image"; do
    if ! docker image inspect "$img" >/dev/null 2>&1; then
        docker pull -q "$img"
    fi
done

curl --fail --silent --show-error --location --max-time 45 \
    https://github.com/kubernetes-sigs/agent-sandbox/releases/download/v1.0.14/sandbox-with-extensions.yaml \
    >"$tmp/release.yaml"
echo "${sandbox_release_sha256}  $tmp/release.yaml" | sha256sum -c - >/dev/null
sed "s|image: $controller:v1.0.14$|image: $controller@$controller_digest|" "$tmp/release.yaml" >"$tmp/local.yaml"
grep -Fq "image: $controller@$controller_digest" "$tmp/local.yaml"

# ---------------------------------------------------------------------------
# 2. Boot disposable K3s v1.35.11 cluster + agent-sandbox-controller
# ---------------------------------------------------------------------------
started=$SECONDS
created=true
k3d cluster create "$name" --image "$k3s_image" --servers 1 --agents 0 \
    --servers-memory 6g \
    --api-port "127.0.0.1:$port" --no-lb \
    --kubeconfig-update-default=false --kubeconfig-switch-context=false \
    --k3s-arg '--disable=traefik,servicelb,metrics-server@server:0' \
    --wait=false --timeout 120s >/dev/null

docker update --cpus 4 "$node" >/dev/null
docker exec "$node" sh -ec 'mkdir -p /var/lib/ci-nvme/seeds && chmod 1777 /var/lib/ci-nvme/seeds'
curl -ksS --retry 10 --retry-max-time 100 --retry-all-errors --connect-timeout 3 --max-time 6 \
    "https://127.0.0.1:$port/readyz" -o /dev/null
k3d kubeconfig get "$name" >"$KUBECONFIG"

local_kubectl wait --for=create "node/$node" --timeout=60s >/dev/null
local_kubectl wait --for=condition=Ready "node/$node" --timeout=100s >/dev/null
local_kubectl version -o json | jq -er '.serverVersion.gitVersion | select(startswith("v1.35.11+"))' >/dev/null

echo "importing bench images into k3d..."
docker_arch=$(uname -m | sed 's/x86_64/amd64/;s/aarch64/arm64/')
for img in "$rust_bench_image" "$runner_bench_image" "$pg_image" "$redis_image"; do
    docker save --platform "linux/${docker_arch}" "$img" |
        docker exec -i "$node" ctr --address /run/k3s/containerd/containerd.sock -n k8s.io images import --platform "linux/${docker_arch}" - >/dev/null
done

local_kubectl apply --server-side -f "$tmp/local.yaml" >/dev/null
local_kubectl wait --for=condition=Established --timeout=45s \
    crd/{sandboxclaims.extensions,sandboxes,sandboxtemplates.extensions,sandboxwarmpools.extensions}.agents.x-k8s.io >/dev/null
local_kubectl -n agent-sandbox-system rollout status deployment/agent-sandbox-controller --timeout=110s >/dev/null
echo "cluster + agent-sandbox ready in $((SECONDS-started))s"

# ---------------------------------------------------------------------------
# 3. Generate cluster-internal TLS CA + cert for git-mirror & HMAC secrets
# ---------------------------------------------------------------------------
mkdir -p "$tmp/tls"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 \
    -keyout "$tmp/tls/ca.key" -out "$tmp/tls/ca.crt" \
    -subj "/CN=order-up-ci-bench-ca" 2>/dev/null
cat >"$tmp/tls/san.cnf" <<'EOF'
[req]
distinguished_name = dn
req_extensions = v3_req
prompt = no
[dn]
CN = git-mirror.order-up-ci.svc
[v3_req]
subjectAltName = DNS:git-mirror,DNS:git-mirror.order-up-ci,DNS:git-mirror.order-up-ci.svc,DNS:git-mirror.order-up-ci.svc.cluster.local,DNS:git-mirror-push,DNS:git-mirror-push.order-up-ci,DNS:git-mirror-push.order-up-ci.svc,DNS:git-mirror-push.order-up-ci.svc.cluster.local
EOF
openssl req -new -newkey rsa:2048 -nodes \
    -keyout "$tmp/tls/server.key" -out "$tmp/tls/server.csr" \
    -config "$tmp/tls/san.cnf" 2>/dev/null
openssl x509 -req -in "$tmp/tls/server.csr" -CA "$tmp/tls/ca.crt" -CAkey "$tmp/tls/ca.key" \
    -CAcreateserial -out "$tmp/tls/server.crt" -days 2 \
    -extfile "$tmp/tls/san.cnf" -extensions v3_req 2>/dev/null

mirror_push_token=$(openssl rand -hex 24)
artifact_hmac_key=$(openssl rand -hex 32)

# ---------------------------------------------------------------------------
# 4. Create namespace, scripts ConfigMap, infra pods, NetworkPolicies, Templates
# ---------------------------------------------------------------------------
local_kubectl create namespace "$ns" >/dev/null
local_kubectl -n "$ns" create serviceaccount verifier >/dev/null
local_kubectl -n "$ns" create configmap git-mirror-ca --from-file=ca.crt="$tmp/tls/ca.crt" >/dev/null
local_kubectl -n "$ns" create secret generic git-mirror-tls \
    --from-file=server.crt="$tmp/tls/server.crt" \
    --from-file=server.key="$tmp/tls/server.key" >/dev/null

mkdir -p "$tmp/scripts"

cat >"$tmp/scripts/init_workspace.sh" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
repo_bare=/repos/demo/workspace.git
work=/tmp/seed-ws
rm -rf "$repo_bare" "$work"
mkdir -p "$(dirname "$repo_bare")" "$work"
git init --bare -q -b main "$repo_bare"
git -C "$repo_bare" config http.receivepack true
git -C "$repo_bare" config uploadpack.allowAnySHA1InWant true
git -C "$repo_bare" config uploadpack.allowReachableSHA1InWant true

git init -q -b main "$work"
cd "$work"
git config user.name "Bench Warmer"
git config user.email "bench@order-up.invalid"
git config commit.gpgsign false

mkdir -p crates/heavy-dep/src crates/mid-lib/src crates/app/src

cat >Cargo.toml <<'TOML'
[workspace]
members = ["crates/heavy-dep", "crates/mid-lib", "crates/app"]
resolver = "2"
TOML

cat >crates/heavy-dep/Cargo.toml <<'TOML'
[package]
name = "heavy-dep"
version = "0.1.0"
edition = "2021"
build = "build.rs"
TOML

cat >crates/heavy-dep/build.rs <<'RS'
use std::env;
use std::fs;
use std::path::Path;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=src/lib.rs");
    let out_dir = env::var("OUT_DIR").expect("OUT_DIR");
    let mut code = String::from("pub const BUILD_MAGIC: u64 = 42;\n");
    for i in 0..160u64 {
        code.push_str(&format!(
            "#[inline(never)] pub fn generated_kernel_{i}(x: u64) -> u64 {{ x.wrapping_mul({}).wrapping_add({}) ^ ({i} << 3) }}\n",
            i * 31 + 7,
            i * 17 + 11
        ));
    }
    code.push_str("pub fn run_all_kernels(seed: u64) -> u64 {\n    let mut acc = seed;\n");
    for i in 0..160u64 {
        code.push_str(&format!("    acc = generated_kernel_{i}(acc);\n"));
    }
    code.push_str("    acc\n}\n");
    fs::write(Path::new(&out_dir).join("generated.rs"), code).expect("write generated.rs");
}
RS

cat >crates/heavy-dep/src/lib.rs <<'RS'
include!(concat!(env!("OUT_DIR"), "/generated.rs"));

macro_rules! define_tables {
    ($($name:ident => $mul:expr),* $(,)?) => {
        $(
            #[inline(never)]
            pub fn $name(v: &[u64]) -> u64 {
                let mut acc = BUILD_MAGIC;
                for (idx, &x) in v.iter().enumerate() {
                    acc = acc.wrapping_mul($mul).wrapping_add(x ^ (idx as u64));
                }
                acc
            }
        )*
    };
}

define_tables!(
    t01 => 3, t02 => 5, t03 => 7, t04 => 11, t05 => 13, t06 => 17, t07 => 19, t08 => 23,
    t09 => 29, t10 => 31, t11 => 37, t12 => 41, t13 => 43, t14 => 47, t15 => 53, t16 => 59,
    t17 => 61, t18 => 67, t19 => 71, t20 => 73, t21 => 79, t22 => 83, t23 => 89, t24 => 97,
    t25 => 101, t26 => 103, t27 => 107, t28 => 109, t29 => 113, t30 => 127, t31 => 131, t32 => 137,
);

pub fn heavy_hash(seed: u64) -> u64 {
    let data = [seed, seed + 1, seed + 2, seed + 3];
    run_all_kernels(seed)
        ^ t01(&data) ^ t08(&data) ^ t16(&data) ^ t24(&data) ^ t32(&data)
}
RS

cat >crates/mid-lib/Cargo.toml <<'TOML'
[package]
name = "mid-lib"
version = "0.1.0"
edition = "2021"

[dependencies]
heavy-dep = { path = "../heavy-dep" }
TOML

cat >crates/mid-lib/src/lib.rs <<'RS'
pub fn compute(input: u64) -> u64 {
    heavy_dep::heavy_hash(input).wrapping_add(heavy_dep::BUILD_MAGIC)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mid_compute_deterministic() {
        assert_eq!(compute(7), compute(7));
        assert_ne!(compute(7), compute(8));
    }
}
RS

cat >crates/app/Cargo.toml <<'TOML'
[package]
name = "app"
version = "0.1.0"
edition = "2021"

[dependencies]
mid-lib = { path = "../mid-lib" }
TOML

cat >crates/app/src/lib.rs <<'RS'
pub fn app_value(x: u64) -> u64 {
    mid_lib::compute(x)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpStream;
    use std::time::Duration;

    #[test]
    fn unit_app_value_works() {
        assert_eq!(app_value(10), app_value(10));
    }

    fn read_pg_msg(stream: &mut TcpStream) -> (u8, Vec<u8>) {
        let mut hdr = [0u8; 5];
        stream.read_exact(&mut hdr).expect("read pg header");
        let len = u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
        assert!(len >= 4, "invalid pg message len {len}");
        let mut body = vec![0u8; len - 4];
        stream.read_exact(&mut body).expect("read pg body");
        (hdr[0], body)
    }

    #[test]
    fn integration_postgres_sidecar_select_42() {
        let mut stream = TcpStream::connect("127.0.0.1:5432").expect("connect postgres 127.0.0.1:5432");
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();

        let params = b"user\0postgres\0database\0postgres\0\0";
        let len = (8 + params.len()) as u32;
        let mut startup = Vec::with_capacity(len as usize);
        startup.extend_from_slice(&len.to_be_bytes());
        startup.extend_from_slice(&196608u32.to_be_bytes());
        startup.extend_from_slice(params);
        stream.write_all(&startup).unwrap();

        loop {
            let (tag, body) = read_pg_msg(&mut stream);
            assert_ne!(tag, b'E', "postgres startup error: {:?}", String::from_utf8_lossy(&body));
            if tag == b'Z' {
                break;
            }
        }

        let sql = b"SELECT 40 + 2;\0";
        let qlen = (4 + sql.len()) as u32;
        let mut qmsg = Vec::with_capacity(1 + qlen as usize);
        qmsg.push(b'Q');
        qmsg.extend_from_slice(&qlen.to_be_bytes());
        qmsg.extend_from_slice(sql);
        stream.write_all(&qmsg).unwrap();

        let mut saw_42 = false;
        loop {
            let (tag, body) = read_pg_msg(&mut stream);
            assert_ne!(tag, b'E', "postgres query error: {:?}", String::from_utf8_lossy(&body));
            if tag == b'D' && String::from_utf8_lossy(&body).contains("42") {
                saw_42 = true;
            }
            if tag == b'Z' {
                break;
            }
        }
        assert!(saw_42, "expected SELECT 40 + 2 to return 42 from postgres:17-alpine");
    }

    #[test]
    fn integration_redis_sidecar_ping_set_get() {
        let mut stream = TcpStream::connect("127.0.0.1:6379").expect("connect redis 127.0.0.1:6379");
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        stream.set_write_timeout(Some(Duration::from_secs(5))).unwrap();

        stream.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
        let mut buf = [0u8; 64];
        let n = stream.read(&mut buf).unwrap();
        assert!(std::str::from_utf8(&buf[..n]).unwrap().starts_with("+PONG"));

        stream
            .write_all(b"*3\r\n$3\r\nSET\r\n$9\r\nbench_key\r\n$11\r\nhello_k3s13\r\n")
            .unwrap();
        let n = stream.read(&mut buf).unwrap();
        assert!(std::str::from_utf8(&buf[..n]).unwrap().starts_with("+OK"));

        stream
            .write_all(b"*2\r\n$3\r\nGET\r\n$9\r\nbench_key\r\n")
            .unwrap();
        let n = stream.read(&mut buf).unwrap();
        assert!(std::str::from_utf8(&buf[..n]).unwrap().contains("hello_k3s13"));
    }
}
RS

cargo generate-lockfile --offline >/dev/null
git add .
GIT_AUTHOR_DATE="1700000000 +0000" GIT_COMMITTER_DATE="1700000000 +0000" \
    git commit -qm "chore: initial multi-crate rust workspace"
git push -q "$repo_bare" main:refs/heads/main
git -C "$repo_bare" symbolic-ref HEAD refs/heads/main
rm -rf "$work"
echo "seeded $repo_bare main=$(git -C "$repo_bare" rev-parse main)"
EOF

cat >"$tmp/scripts/git_mirror_server.py" <<'PY'
import base64
import os
import ssl
import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

REPO_ROOT = "/repos"
GIT_HTTP_BACKEND = "/usr/lib/git-core/git-http-backend"
PUSH_TOKEN = os.environ["MIRROR_PUSH_TOKEN"]


def read_request_body(handler):
    te = handler.headers.get("Transfer-Encoding", "").lower()
    if "chunked" in te:
        chunks = []
        while True:
            line = handler.rfile.readline()
            if not line:
                break
            size_str = line.split(b";", 1)[0].strip()
            size = int(size_str, 16)
            if size == 0:
                while True:
                    trailer = handler.rfile.readline()
                    if trailer in (b"", b"\r\n", b"\n"):
                        break
                break
            chunks.append(handler.rfile.read(size))
            handler.rfile.read(2)  # trailing CRLF
        return b"".join(chunks)
    length = int(handler.headers.get("Content-Length", "0") or "0")
    return handler.rfile.read(length) if length > 0 else b""


def make_handler(allow_push: bool):
    class GitMirrorHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            mode = "rw" if allow_push else "ro"
            print(f"[git-mirror:{mode}] {self.address_string()} " + (fmt % args), flush=True)

        def _handle(self):
            parts = urlsplit(self.path)
            if parts.path == "/healthz":
                body = b"ok\n"
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)
                return

            is_push = "git-receive-pack" in parts.path or "git-receive-pack" in parts.query
            if is_push and not allow_push:
                body = b"push forbidden on read-only mirror port\n"
                self.send_response(403)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(body)
                return

            remote_user = ""
            if allow_push:
                auth = self.headers.get("Authorization", "")
                expected = "Basic " + base64.b64encode(f"controller:{PUSH_TOKEN}".encode()).decode()
                if auth != expected:
                    body = b"unauthorized\n"
                    self.send_response(401)
                    self.send_header("WWW-Authenticate", 'Basic realm="git-mirror-push"')
                    self.send_header("Content-Length", str(len(body)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(body)
                    return
                remote_user = "controller"

            req_body = read_request_body(self)
            env = {
                "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                "GIT_PROJECT_ROOT": REPO_ROOT,
                "GIT_HTTP_EXPORT_ALL": "1",
                "REQUEST_METHOD": self.command,
                "PATH_INFO": parts.path,
                "QUERY_STRING": parts.query,
                "CONTENT_TYPE": self.headers.get("Content-Type", ""),
                "CONTENT_LENGTH": str(len(req_body)),
                "HTTP_GIT_PROTOCOL": self.headers.get("Git-Protocol", ""),
            }
            if remote_user:
                env["REMOTE_USER"] = remote_user

            proc = subprocess.run(
                [GIT_HTTP_BACKEND],
                input=req_body,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=env,
            )
            if proc.returncode != 0:
                err = proc.stderr or b"git-http-backend failed\n"
                self.send_response(500)
                self.send_header("Content-Length", str(len(err)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(err)
                return

            raw = proc.stdout
            sep = b"\r\n\r\n" if b"\r\n\r\n" in raw else b"\n\n"
            hdr_blob, resp_body = raw.split(sep, 1)
            status_code = 200
            headers = []
            for line in hdr_blob.decode("iso-8859-1").splitlines():
                if not line.strip() or ":" not in line:
                    continue
                k, v = line.split(":", 1)
                k, v = k.strip(), v.strip()
                if k.lower() == "status":
                    status_code = int(v.split()[0])
                elif k.lower() not in ("transfer-encoding", "connection", "content-length"):
                    headers.append((k, v))

            self.send_response(status_code)
            for k, v in headers:
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(resp_body)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(resp_body)

        def do_GET(self):
            self._handle()

        def do_POST(self):
            self._handle()

    return GitMirrorHandler


def serve(port: int, allow_push: bool):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain("/tls/server.crt", "/tls/server.key")
    srv = ThreadingHTTPServer(("0.0.0.0", port), make_handler(allow_push))
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    srv.serve_forever()


t_ro = threading.Thread(target=serve, args=(8444, False), daemon=True)
t_rw = threading.Thread(target=serve, args=(8443, True), daemon=True)
t_ro.start()
t_rw.start()
print("git-mirror listening on :8444 (ro) and :8443 (rw)", flush=True)
t_ro.join()
PY

cat >"$tmp/scripts/artifact_proxy.py" <<'PY'
import hashlib
import hmac
import os
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

STORE = "/store"
HMAC_KEY = os.environ["ARTIFACT_HMAC_KEY"].encode()
os.makedirs(STORE, exist_ok=True)


def verify_sig(method: str, name: str, qs: dict) -> bool:
    exp = (qs.get("exp") or [""])[0]
    sig = (qs.get("sig") or [""])[0]
    if not exp.isdigit() or int(exp) < int(time.time()):
        return False
    msg = f"{method}:{name}:{exp}".encode()
    want = hmac.new(HMAC_KEY, msg, hashlib.sha256).hexdigest()
    return hmac.compare_digest(want, sig)


class ArtifactHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        print("[artifact-proxy] " + (fmt % args), flush=True)

    def _reply(self, code: int, body: bytes, ctype: str = "application/octet-stream", extra=None):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _artifact_name(self, path: str):
        if not path.startswith("/artifacts/"):
            return None
        name = path[len("/artifacts/"):]
        if not name or "/" in name or ".." in name:
            return None
        return name

    def do_GET(self):
        parts = urlsplit(self.path)
        if parts.path == "/healthz":
            return self._reply(200, b"ok\n", "text/plain")
        name = self._artifact_name(parts.path)
        if not name:
            return self._reply(404, b"not found\n", "text/plain")
        if not verify_sig("GET", name, parse_qs(parts.query)):
            return self._reply(403, b"invalid signature\n", "text/plain")
        target = os.path.join(STORE, name)
        if not os.path.isfile(target):
            return self._reply(404, b"missing artifact\n", "text/plain")
        with open(target, "rb") as fh:
            data = fh.read()
        sha = hashlib.sha256(data).hexdigest()
        return self._reply(200, data, "application/zstd", {"X-Content-SHA256": sha})

    def do_PUT(self):
        parts = urlsplit(self.path)
        name = self._artifact_name(parts.path)
        if not name:
            return self._reply(404, b"not found\n", "text/plain")
        if not verify_sig("PUT", name, parse_qs(parts.query)):
            return self._reply(403, b"invalid signature\n", "text/plain")
        length = int(self.headers.get("Content-Length", "0") or "0")
        data = self.rfile.read(length)
        sha = hashlib.sha256(data).hexdigest()
        tmp_path = os.path.join(STORE, name + ".tmp")
        final_path = os.path.join(STORE, name)
        with open(tmp_path, "wb") as fh:
            fh.write(data)
        os.replace(tmp_path, final_path)
        return self._reply(201, sha.encode(), "text/plain", {"X-Content-SHA256": sha})


srv = ThreadingHTTPServer(("0.0.0.0", 8080), ArtifactHandler)
print("artifact-proxy listening on :8080", flush=True)
srv.serve_forever()
PY

cat >"$tmp/scripts/sccache_proxy.py" <<'PY'
import email.utils
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

CACHE_ROOT = "/cache"
os.makedirs(CACHE_ROOT, exist_ok=True)
LOCK = threading.Lock()
STATS = {
    "rw_puts": 0,
    "rw_hits": 0,
    "rw_misses": 0,
    "ro_hits": 0,
    "ro_misses": 0,
    "ro_put_denied": 0,
}


def read_body(handler):
    te = handler.headers.get("Transfer-Encoding", "").lower()
    if "chunked" in te:
        chunks = []
        while True:
            line = handler.rfile.readline()
            if not line:
                break
            size = int(line.split(b";", 1)[0].strip(), 16)
            if size == 0:
                while handler.rfile.readline() not in (b"", b"\r\n", b"\n"):
                    pass
                break
            chunks.append(handler.rfile.read(size))
            handler.rfile.read(2)
        return b"".join(chunks)
    length = int(handler.headers.get("Content-Length", "0") or "0")
    return handler.rfile.read(length) if length > 0 else b""


def safe_path(url_path: str):
    rel = urlsplit(url_path).path.lstrip("/")
    if not rel:
        return CACHE_ROOT
    norm = os.path.normpath(rel)
    if norm.startswith("..") or os.path.isabs(norm):
        return None
    return os.path.join(CACHE_ROOT, norm)


def make_handler(allow_write: bool):
    mode = "rw" if allow_write else "ro"

    class WebDavHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            print(f"[sccache-{mode}] " + (fmt % args), flush=True)

        def _send(self, code: int, body: bytes = b"", headers=None, head_only: bool = False):
            self.send_response(code)
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Connection", "close")
            self.end_headers()
            if not head_only and body:
                self.wfile.write(body)

        def do_OPTIONS(self):
            allow = "GET, HEAD, PUT, MKCOL, PROPFIND, OPTIONS" if allow_write else "GET, HEAD, PROPFIND, OPTIONS"
            self._send(200, b"", {"DAV": "1, 2", "Allow": allow})

        def do_PROPFIND(self):
            _ = read_body(self)
            target = safe_path(self.path)
            if not target or not os.path.exists(target):
                return self._send(404, b"")
            href = urlsplit(self.path).path
            st = os.stat(target)
            lm = email.utils.formatdate(st.st_mtime, usegmt=True)
            if os.path.isdir(target):
                prop = f"<D:resourcetype><D:collection/></D:resourcetype><D:getlastmodified>{lm}</D:getlastmodified>"
            else:
                prop = f"<D:resourcetype/><D:getcontentlength>{st.st_size}</D:getcontentlength><D:getlastmodified>{lm}</D:getlastmodified>"
            xml = (
                '<?xml version="1.0" encoding="utf-8"?>'
                '<D:multistatus xmlns:D="DAV:"><D:response>'
                f'<D:href>{href}</D:href>'
                f'<D:propstat><D:prop>{prop}</D:prop>'
                '<D:status>HTTP/1.1 200 OK</D:status></D:propstat>'
                '</D:response></D:multistatus>'
            ).encode()
            self._send(207, xml, {"Content-Type": "application/xml; charset=utf-8"})

        def do_HEAD(self):
            self._get_or_head(head_only=True)

        def do_GET(self):
            parts = urlsplit(self.path)
            if parts.path == "/healthz":
                return self._send(200, b"ok\n", {"Content-Type": "text/plain"})
            if parts.path == "/__stats":
                with LOCK:
                    blob = json.dumps(STATS).encode()
                return self._send(200, blob, {"Content-Type": "application/json"})
            self._get_or_head(head_only=False)

        def _get_or_head(self, head_only: bool):
            target = safe_path(self.path)
            if not target or not os.path.isfile(target):
                with LOCK:
                    STATS[f"{mode}_misses"] += 1
                return self._send(404, b"", head_only=head_only)
            with open(target, "rb") as fh:
                data = fh.read()
            if not head_only:
                with LOCK:
                    STATS[f"{mode}_hits"] += 1
            return self._send(200, data, {"Content-Type": "application/octet-stream"}, head_only=head_only)

        def do_MKCOL(self):
            if not allow_write:
                with LOCK:
                    STATS["ro_put_denied"] += 1
                return self._send(403, b"read-only cache\n")
            target = safe_path(self.path)
            if not target:
                return self._send(400, b"bad path\n")
            if os.path.isdir(target):
                return self._send(405, b"")
            os.makedirs(target, exist_ok=True)
            return self._send(201, b"")

        def do_PUT(self):
            if not allow_write:
                _ = read_body(self)
                with LOCK:
                    STATS["ro_put_denied"] += 1
                return self._send(403, b"read-only cache\n")
            target = safe_path(self.path)
            if not target or target == CACHE_ROOT:
                return self._send(400, b"bad path\n")
            data = read_body(self)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            tmp_path = f"{target}.{threading.get_ident()}.tmp"
            with open(tmp_path, "wb") as fh:
                fh.write(data)
            os.replace(tmp_path, target)
            with LOCK:
                STATS["rw_puts"] += 1
            return self._send(201, b"")

        def do_DELETE(self):
            if not allow_write:
                with LOCK:
                    STATS["ro_put_denied"] += 1
                return self._send(403, b"read-only cache\n")
            return self._send(405, b"")

    return WebDavHandler


def serve(port: int, allow_write: bool):
    srv = ThreadingHTTPServer(("0.0.0.0", port), make_handler(allow_write))
    srv.serve_forever()


t_ro = threading.Thread(target=serve, args=(8081, False), daemon=True)
t_rw = threading.Thread(target=serve, args=(8082, True), daemon=True)
t_ro.start()
t_rw.start()
print("sccache-proxy listening on :8081 (ro) and :8082 (rw)", flush=True)
t_ro.join()
PY

cat >"$tmp/scripts/normalize_mtimes.py" <<'PY'
import os
import subprocess
import sys

work, base, head = sys.argv[1], sys.argv[2], sys.argv[3]
base_ts = int(
    subprocess.check_output(["git", "-C", work, "log", "-1", "--format=%ct", base], text=True).strip()
)
changed = set()
if base != head:
    raw_diff = subprocess.check_output(
        ["git", "-C", work, "diff", "--name-only", "--no-renames", "-z", base, head]
    )
    changed = {p.decode() for p in raw_diff.split(b"\0") if p}

raw_ls = subprocess.check_output(["git", "-C", work, "ls-files", "-z"])
tracked = [p.decode() for p in raw_ls.split(b"\0") if p]

base_ns = base_ts * 1_000_000_000
normalized = 0
for rel in tracked:
    path = os.path.join(work, rel)
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        continue
    if os.path.islink(path) or not os.path.isfile(path):
        continue
    if rel not in changed:
        os.utime(path, ns=(base_ns, base_ns))
        normalized += 1
    else:
        if st.st_mtime_ns <= base_ns:
            bump = (base_ts + 1) * 1_000_000_000
            os.utime(path, ns=(bump, bump))

print(f"normalized={normalized} changed={len(changed)} base_ts={base_ts}")
PY

local_kubectl -n "$ns" create configmap ci-scripts \
    --from-file="$tmp/scripts/init_workspace.sh" \
    --from-file="$tmp/scripts/git_mirror_server.py" \
    --from-file="$tmp/scripts/artifact_proxy.py" \
    --from-file="$tmp/scripts/sccache_proxy.py" \
    --from-file="$tmp/scripts/normalize_mtimes.py" >/dev/null

# Deploy infra pods + Services + NetworkPolicies + SandboxTemplates + WarmPools
local_kubectl -n "$ns" apply -f - <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: git-mirror
  labels: {app: git-mirror}
spec:
  automountServiceAccountToken: false
  enableServiceLinks: false
  terminationGracePeriodSeconds: 1
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile: {type: RuntimeDefault}
  initContainers:
    - name: init-repo
      image: ${rust_bench_image}
      imagePullPolicy: Never
      command: ["bash", "/scripts/init_workspace.sh"]
      env:
        - {name: HOME, value: /tmp}
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: {drop: ["ALL"]}
      volumeMounts:
        - {name: repos, mountPath: /repos}
        - {name: scripts, mountPath: /scripts, readOnly: true}
        - {name: scratch, mountPath: /tmp}
  containers:
    - name: server
      image: ${rust_bench_image}
      imagePullPolicy: Never
      command: ["python3", "/scripts/git_mirror_server.py"]
      env:
        - {name: MIRROR_PUSH_TOKEN, value: "${mirror_push_token}"}
      ports:
        - {name: https-ro, containerPort: 8444}
        - {name: https-rw, containerPort: 8443}
      readinessProbe:
        httpGet: {path: /healthz, port: 8444, scheme: HTTPS}
        periodSeconds: 1
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: {drop: ["ALL"]}
      volumeMounts:
        - {name: repos, mountPath: /repos}
        - {name: scripts, mountPath: /scripts, readOnly: true}
        - {name: tls, mountPath: /tls, readOnly: true}
        - {name: scratch, mountPath: /tmp}
  volumes:
    - {name: repos, emptyDir: {}}
    - {name: scratch, emptyDir: {}}
    - {name: scripts, configMap: {name: ci-scripts}}
    - {name: tls, secret: {secretName: git-mirror-tls}}
---
apiVersion: v1
kind: Service
metadata:
  name: git-mirror
spec:
  selector: {app: git-mirror}
  ports:
    - {name: https-ro, port: 443, targetPort: 8444}
---
apiVersion: v1
kind: Service
metadata:
  name: git-mirror-push
spec:
  selector: {app: git-mirror}
  ports:
    - {name: https-rw, port: 8443, targetPort: 8443}
---
apiVersion: v1
kind: Pod
metadata:
  name: artifact-proxy
  labels: {app: artifact-proxy}
spec:
  automountServiceAccountToken: false
  enableServiceLinks: false
  terminationGracePeriodSeconds: 1
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile: {type: RuntimeDefault}
  containers:
    - name: proxy
      image: ${runner_bench_image}
      imagePullPolicy: Never
      command: ["python3", "/scripts/artifact_proxy.py"]
      env:
        - {name: ARTIFACT_HMAC_KEY, value: "${artifact_hmac_key}"}
      ports:
        - {name: http, containerPort: 8080}
      readinessProbe:
        httpGet: {path: /healthz, port: 8080}
        periodSeconds: 1
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: {drop: ["ALL"]}
      volumeMounts:
        - {name: store, mountPath: /store}
        - {name: scripts, mountPath: /scripts, readOnly: true}
  volumes:
    - {name: store, emptyDir: {}}
    - {name: scripts, configMap: {name: ci-scripts}}
---
apiVersion: v1
kind: Service
metadata:
  name: artifact-proxy
spec:
  selector: {app: artifact-proxy}
  ports:
    - {name: http, port: 8080, targetPort: 8080}
---
apiVersion: v1
kind: Pod
metadata:
  name: sccache-proxy
  labels: {app: sccache-proxy}
spec:
  automountServiceAccountToken: false
  enableServiceLinks: false
  terminationGracePeriodSeconds: 1
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile: {type: RuntimeDefault}
  containers:
    - name: proxy
      image: ${runner_bench_image}
      imagePullPolicy: Never
      command: ["python3", "/scripts/sccache_proxy.py"]
      ports:
        - {name: ro, containerPort: 8081}
        - {name: rw, containerPort: 8082}
      readinessProbe:
        httpGet: {path: /healthz, port: 8081}
        periodSeconds: 1
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: {drop: ["ALL"]}
      volumeMounts:
        - {name: cache, mountPath: /cache}
        - {name: scripts, mountPath: /scripts, readOnly: true}
  volumes:
    - {name: cache, emptyDir: {}}
    - {name: scripts, configMap: {name: ci-scripts}}
---
apiVersion: v1
kind: Service
metadata:
  name: sccache-ro
spec:
  selector: {app: sccache-proxy}
  ports:
    - {name: ro, port: 8080, targetPort: 8081}
---
apiVersion: v1
kind: Service
metadata:
  name: sccache-rw
spec:
  selector: {app: sccache-proxy}
  ports:
    - {name: rw, port: 8080, targetPort: 8082}
---
apiVersion: v1
kind: Pod
metadata:
  name: controller
  labels: {app: controller}
spec:
  automountServiceAccountToken: false
  enableServiceLinks: false
  terminationGracePeriodSeconds: 1
  securityContext:
    runAsNonRoot: true
    runAsUser: 10001
    runAsGroup: 10001
    fsGroup: 10001
    seccompProfile: {type: RuntimeDefault}
  containers:
    - name: controller
      image: ${rust_bench_image}
      imagePullPolicy: Never
      command: ["sleep", "600"]
      env:
        - {name: HOME, value: /tmp}
        - {name: GIT_SSL_CAINFO, value: /etc/git-ca/ca.crt}
        - {name: MIRROR_PUSH_TOKEN, value: "${mirror_push_token}"}
      securityContext:
        allowPrivilegeEscalation: false
        readOnlyRootFilesystem: true
        capabilities: {drop: ["ALL"]}
      volumeMounts:
        - {name: scratch, mountPath: /tmp}
        - {name: ca, mountPath: /etc/git-ca, readOnly: true}
  volumes:
    - {name: scratch, emptyDir: {}}
    - {name: ca, configMap: {name: git-mirror-ca}}
---
# Strict default-deny egress for all verifier pods; PR pods may reach ONLY DNS,
# git-mirror RO (:8444), sccache-ro (:8081), and artifact-proxy (:8080).
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: verifier-pr-egress
spec:
  podSelector:
    matchLabels:
      voltage.cloud/ci-role: verifier
      voltage.cloud/ci-trust: pr
  policyTypes: [Ingress, Egress]
  egress:
    - to:
        - namespaceSelector:
            matchLabels: {kubernetes.io/metadata.name: kube-system}
      ports:
        - {protocol: UDP, port: 53}
        - {protocol: TCP, port: 53}
    - to:
        - podSelector:
            matchLabels: {app: git-mirror}
      ports:
        - {protocol: TCP, port: 8444}
    - to:
        - podSelector:
            matchLabels: {app: sccache-proxy}
      ports:
        - {protocol: TCP, port: 8081}
    - to:
        - podSelector:
            matchLabels: {app: artifact-proxy}
      ports:
        - {protocol: TCP, port: 8080}
---
# Main-only warmer pods additionally reach sccache-rw (:8082).
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: verifier-warmer-egress
spec:
  podSelector:
    matchLabels:
      voltage.cloud/ci-role: verifier
      voltage.cloud/ci-trust: main-only
  policyTypes: [Ingress, Egress]
  egress:
    - to:
        - namespaceSelector:
            matchLabels: {kubernetes.io/metadata.name: kube-system}
      ports:
        - {protocol: UDP, port: 53}
        - {protocol: TCP, port: 53}
    - to:
        - podSelector:
            matchLabels: {app: git-mirror}
      ports:
        - {protocol: TCP, port: 8444}
    - to:
        - podSelector:
            matchLabels: {app: sccache-proxy}
      ports:
        - {protocol: TCP, port: 8081}
        - {protocol: TCP, port: 8082}
    - to:
        - podSelector:
            matchLabels: {app: artifact-proxy}
      ports:
        - {protocol: TCP, port: 8080}
---
# Destination-side Ingress policies (defense-in-depth, closing cold-pod egress
# programming race windows on kube-router):
# - sccache-rw (:8082) is reachable ONLY from main-only warmer pods.
# - git-mirror-push (:8443) is reachable ONLY from the controller pod.
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: protect-sccache-proxy
spec:
  podSelector:
    matchLabels: {app: sccache-proxy}
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector:
            matchLabels: {voltage.cloud/ci-role: verifier}
      ports:
        - {protocol: TCP, port: 8081}
    - from:
        - podSelector:
            matchLabels: {voltage.cloud/ci-trust: main-only}
      ports:
        - {protocol: TCP, port: 8082}
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: protect-git-mirror
spec:
  podSelector:
    matchLabels: {app: git-mirror}
  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector:
            matchLabels: {voltage.cloud/ci-role: verifier}
        - podSelector:
            matchLabels: {app: controller}
      ports:
        - {protocol: TCP, port: 8444}
    - from:
        - podSelector:
            matchLabels: {app: controller}
      ports:
        - {protocol: TCP, port: 8443}
---
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxTemplate
metadata:
  name: ci-rust-warmer
spec:
  envVarsInjectionPolicy: Allowed
  volumeClaimTemplatesPolicy: Disallowed
  networkPolicyManagement: Unmanaged
  podTemplate:
    metadata:
      labels:
        voltage.cloud/ci-role: verifier
        voltage.cloud/ci-trust: main-only
    spec:
      serviceAccountName: verifier
      automountServiceAccountToken: false
      enableServiceLinks: false
      restartPolicy: Never
      activeDeadlineSeconds: 180
      terminationGracePeriodSeconds: 2
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        seccompProfile: {type: RuntimeDefault}
      volumes:
        - {name: work, emptyDir: {}}
        - {name: tmp, emptyDir: {}}
        - {name: ca, configMap: {name: git-mirror-ca}}
        - {name: scripts, configMap: {name: ci-scripts}}
        - name: seeds
          hostPath: {path: /var/lib/ci-nvme/seeds, type: Directory}
      containers:
        - name: verifier
          image: ${rust_bench_image}
          imagePullPolicy: Never
          env:
            - {name: HOME, value: /tmp}
            - {name: GIT_SSL_CAINFO, value: /etc/git-ca/ca.crt}
            - {name: ORDER_UP_CANONICAL_WORK_DIR, value: /work/repo}
            - {name: ORDER_UP_TARGET_SEED_DIR, value: /var/lib/ci-nvme/seeds}
            - {name: SCCACHE_WEBDAV_ENDPOINT, value: "http://sccache-rw.order-up-ci.svc:8080"}
            - {name: SCCACHE_WEBDAV_RW_MODE, value: READ_WRITE}
            - {name: SCCACHE_IGNORE_SERVER_IO_ERROR, value: "0"}
          command: ["bash", "-ec"]
          args:
            - |
              eval "\$BENCH_CMD"
          volumeMounts:
            - {name: work, mountPath: /work}
            - {name: tmp, mountPath: /tmp}
            - {name: ca, mountPath: /etc/git-ca, readOnly: true}
            - {name: scripts, mountPath: /scripts, readOnly: true}
            - {name: seeds, mountPath: /var/lib/ci-nvme/seeds}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: ["ALL"]}
---
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxWarmPool
metadata:
  name: ci-rust-warmer
spec:
  replicas: 0
  sandboxTemplateRef: {name: ci-rust-warmer}
---
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxTemplate
metadata:
  name: ci-rust
spec:
  envVarsInjectionPolicy: Allowed
  volumeClaimTemplatesPolicy: Disallowed
  networkPolicyManagement: Unmanaged
  podTemplate:
    metadata:
      labels:
        voltage.cloud/ci-role: verifier
        voltage.cloud/ci-trust: pr
    spec:
      serviceAccountName: verifier
      automountServiceAccountToken: false
      enableServiceLinks: false
      restartPolicy: Never
      activeDeadlineSeconds: 180
      terminationGracePeriodSeconds: 2
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        seccompProfile: {type: RuntimeDefault}
      volumes:
        - {name: work, emptyDir: {}}
        - {name: tmp, emptyDir: {}}
        - {name: ca, configMap: {name: git-mirror-ca}}
        - {name: scripts, configMap: {name: ci-scripts}}
        - name: seeds
          hostPath: {path: /var/lib/ci-nvme/seeds, type: Directory}
      containers:
        - name: verifier
          image: ${rust_bench_image}
          imagePullPolicy: Never
          env:
            - {name: HOME, value: /tmp}
            - {name: GIT_SSL_CAINFO, value: /etc/git-ca/ca.crt}
            - {name: ORDER_UP_CANONICAL_WORK_DIR, value: /work/repo}
            - {name: ORDER_UP_TARGET_SEED_DIR, value: /var/lib/ci-nvme/seeds}
            - {name: SCCACHE_WEBDAV_ENDPOINT, value: "http://sccache-ro.order-up-ci.svc:8080"}
            - {name: SCCACHE_WEBDAV_RW_MODE, value: READ_ONLY}
            - {name: SCCACHE_IGNORE_SERVER_IO_ERROR, value: "1"}
          command: ["bash", "-ec"]
          args:
            - |
              eval "\$BENCH_CMD"
          volumeMounts:
            - {name: work, mountPath: /work}
            - {name: tmp, mountPath: /tmp}
            - {name: ca, mountPath: /etc/git-ca, readOnly: true}
            - {name: scripts, mountPath: /scripts, readOnly: true}
            - {name: seeds, mountPath: /var/lib/ci-nvme/seeds, readOnly: true}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: ["ALL"]}
---
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxWarmPool
metadata:
  name: ci-rust
spec:
  replicas: 0
  sandboxTemplateRef: {name: ci-rust}
---
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxTemplate
metadata:
  name: ci-test-runner
spec:
  envVarsInjectionPolicy: Allowed
  volumeClaimTemplatesPolicy: Disallowed
  networkPolicyManagement: Unmanaged
  podTemplate:
    metadata:
      labels:
        voltage.cloud/ci-role: verifier
        voltage.cloud/ci-trust: pr
    spec:
      serviceAccountName: verifier
      automountServiceAccountToken: false
      enableServiceLinks: false
      restartPolicy: Never
      activeDeadlineSeconds: 120
      terminationGracePeriodSeconds: 2
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        seccompProfile: {type: RuntimeDefault}
      volumes:
        - {name: work, emptyDir: {}}
        - {name: tmp, emptyDir: {}}
      containers:
        - name: verifier
          image: ${runner_bench_image}
          imagePullPolicy: Never
          env:
            - {name: HOME, value: /tmp}
          command: ["/bin/sh", "-ec"]
          args:
            - |
              eval "\$BENCH_CMD"
          volumeMounts:
            - {name: work, mountPath: /work}
            - {name: tmp, mountPath: /tmp}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: ["ALL"]}
---
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxWarmPool
metadata:
  name: ci-test-runner
spec:
  replicas: 0
  sandboxTemplateRef: {name: ci-test-runner}
---
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxTemplate
metadata:
  name: ci-test-services
spec:
  envVarsInjectionPolicy: Allowed
  volumeClaimTemplatesPolicy: Disallowed
  networkPolicyManagement: Unmanaged
  podTemplate:
    metadata:
      labels:
        voltage.cloud/ci-role: verifier
        voltage.cloud/ci-trust: pr
    spec:
      serviceAccountName: verifier
      automountServiceAccountToken: false
      enableServiceLinks: false
      restartPolicy: Never
      activeDeadlineSeconds: 150
      terminationGracePeriodSeconds: 2
      securityContext:
        seccompProfile: {type: RuntimeDefault}
      volumes:
        - {name: work, emptyDir: {}}
        - {name: tmp, emptyDir: {}}
        - name: pgdata
          emptyDir: {medium: Memory, sizeLimit: 256Mi}
        - name: pgrun
          emptyDir: {medium: Memory, sizeLimit: 32Mi}
        - name: redisdata
          emptyDir: {medium: Memory, sizeLimit: 64Mi}
      initContainers:
        # Real K8s 1.35 native sidecar: Postgres 17 on tmpfs emptyDir.
        - name: postgres
          image: ${pg_image}
          imagePullPolicy: IfNotPresent
          restartPolicy: Always
          env:
            - {name: POSTGRES_USER, value: postgres}
            - {name: POSTGRES_DB, value: postgres}
            - {name: POSTGRES_HOST_AUTH_METHOD, value: trust}
            - {name: PGDATA, value: /var/lib/postgresql/data/pgdata}
          args:
            - -c
            - fsync=off
            - -c
            - full_page_writes=off
            - -c
            - synchronous_commit=off
          ports:
            - {containerPort: 5432}
          readinessProbe:
            exec: {command: ["pg_isready", "-U", "postgres", "-h", "127.0.0.1", "-p", "5432"]}
            initialDelaySeconds: 1
            periodSeconds: 1
          volumeMounts:
            - {name: pgdata, mountPath: /var/lib/postgresql/data}
            - {name: pgrun, mountPath: /var/run/postgresql}
        # Real K8s 1.35 native sidecar: Redis 7.
        - name: redis
          image: ${redis_image}
          imagePullPolicy: IfNotPresent
          restartPolicy: Always
          args: ["--save", "", "--appendonly", "no"]
          ports:
            - {containerPort: 6379}
          readinessProbe:
            exec: {command: ["redis-cli", "-h", "127.0.0.1", "ping"]}
            initialDelaySeconds: 1
            periodSeconds: 1
          volumeMounts:
            - {name: redisdata, mountPath: /data}
      containers:
        - name: verifier
          image: ${runner_bench_image}
          imagePullPolicy: Never
          env:
            - {name: HOME, value: /tmp}
          command: ["/bin/sh", "-ec"]
          args:
            - |
              eval "\$BENCH_CMD"
          volumeMounts:
            - {name: work, mountPath: /work}
            - {name: tmp, mountPath: /tmp}
          securityContext:
            runAsNonRoot: true
            runAsUser: 10001
            runAsGroup: 10001
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: ["ALL"]}
---
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxWarmPool
metadata:
  name: ci-test-services
spec:
  replicas: 0
  sandboxTemplateRef: {name: ci-test-services}
YAML

for pod in git-mirror artifact-proxy sccache-proxy controller; do
    local_kubectl -n "$ns" wait --for=condition=Ready "pod/$pod" --timeout=90s >/dev/null
done
echo "infra pods ready (git-mirror, artifact-proxy, sccache-proxy, controller)"

function sign_artifact_url() {
    local method=$1 artifact=$2 exp
    exp=$(( $(date +%s) + 600 ))
    local sig
    sig=$(python3 - "$artifact_hmac_key" "$method" "$artifact" "$exp" <<'PY'
import hashlib, hmac, sys
key, method, name, exp = sys.argv[1].encode(), sys.argv[2], sys.argv[3], sys.argv[4]
print(hmac.new(key, f"{method}:{name}:{exp}".encode(), hashlib.sha256).hexdigest())
PY
)
    printf 'http://artifact-proxy.%s.svc:8080/artifacts/%s?exp=%s&sig=%s' "$ns" "$artifact" "$exp" "$sig"
}

function submit_bench_claim() {
    local claim=$1 pool=$2 cmd=$3
    local cmd_json
    cmd_json=$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$cmd")
    local_kubectl -n "$ns" create -f - >/dev/null <<YAML
apiVersion: extensions.agents.x-k8s.io/v1beta1
kind: SandboxClaim
metadata:
  name: worker-${claim}
spec:
  warmPoolRef: {name: "${pool}"}
  env:
    - name: BENCH_CMD
      containerName: verifier
      value: ${cmd_json}
  additionalPodMetadata:
    labels: {"${task_label}": "${claim}"}
  lifecycle:
    shutdownTime: "$(date -u -d '+5 minutes' +%FT%TZ)"
    shutdownPolicy: Delete
    ttlSecondsAfterFinished: 240
YAML
}

function wait_claim_result() {
    local claim=$1 timeout_s=${2:-150}
    local_kubectl -n "$ns" wait --for=create pods -l "$task_label=$claim" --timeout=60s >/dev/null
    local deadline=$((SECONDS + timeout_s))
    local exit_code=""
    while (( SECONDS < deadline )); do
        exit_code=$(local_kubectl -n "$ns" get pods -l "$task_label=$claim" -o json |
            jq -r '.items[0].status.containerStatuses[]? | select(.name=="verifier") | .state.terminated.exitCode // empty')
        if [[ -n $exit_code ]]; then
            break
        fi
        sleep 1
    done
    if [[ -z $exit_code ]]; then
        echo "timed out waiting for claim $claim" >&2
        return 1
    fi
    if [[ $exit_code != 0 ]]; then
        echo "claim $claim failed with exitCode=$exit_code" >&2
        local_kubectl -n "$ns" logs -l "$task_label=$claim" -c verifier >&2 || true
        return 1
    fi
    local_kubectl -n "$ns" get pods -l "$task_label=$claim" -o json |
        jq -er '.items[0].status.containerStatuses[] | select(.name=="verifier") | .state.terminated.message'
}

# ---------------------------------------------------------------------------
# SCENARIO 1: Cross-Pod Controller Push -> Internal Verify Ref -> 3 Concurrent
#             Verifier Pods Fetching Over Cluster TLS
# ---------------------------------------------------------------------------
echo "=== Scenario 1: Cross-Pod Git Push (refs/order-up/verify/<sha>) & 3-Pod Concurrent Fetch ==="
read -r base_sha head_sha push_ms < <(local_kubectl -n "$ns" exec controller -- bash -ec '
    rm -rf /tmp/ctrl-ws
    git clone -q "https://git-mirror.order-up-ci.svc/demo/workspace.git" /tmp/ctrl-ws
    cd /tmp/ctrl-ws
    git config user.name "Order Up Controller"
    git config user.email "controller@order-up.invalid"
    git config commit.gpgsign false
    base=$(git rev-parse HEAD)

    # Confirm RO port :443 refuses push (403)
    if git push -q "https://git-mirror.order-up-ci.svc/demo/workspace.git" HEAD:refs/order-up/verify/ro-probe 2>/dev/null; then
        echo "RO git-mirror unexpectedly allowed push" >&2
        exit 1
    fi

    # 1-file PR edit touching ONLY crates/app/src/lib.rs
    cat >>crates/app/src/lib.rs <<'"'"'EOF'"'"'

pub fn pr_feature_value() -> u64 {
    app_value(42) ^ 0x55AA
}

#[cfg(test)]
mod pr_tests {
    use super::*;

    #[test]
    fn unit_pr_edit_works() {
        assert_eq!(pr_feature_value(), app_value(42) ^ 0x55AA);
    }
}
EOF
    git add crates/app/src/lib.rs
    git commit -qm "feat(app): single-file PR edit for warm target reuse"
    head=$(git rev-parse HEAD)

    t0=$(date +%s%3N)
    git push -q "https://controller:${MIRROR_PUSH_TOKEN}@git-mirror-push.order-up-ci.svc:8443/demo/workspace.git" \
        "${head}:refs/order-up/verify/${head}"
    t1=$(date +%s%3N)
    printf "%s %s %s\n" "$base" "$head" "$((t1 - t0))"
')
echo "controller pushed internal verify ref refs/order-up/verify/${head_sha:0:12} (base=${base_sha:0:12}) in ${push_ms}ms"

git_fetch_cmd=$(cat <<EOF
set -euo pipefail
# Wait for kube-router ipsets to register this fresh pod IP (as in tests/k3d/workers.yaml)
for delay in 0.5 1 2 4; do
    if curl --cacert /etc/git-ca/ca.crt -fsS --max-time 2 "https://git-mirror.order-up-ci.svc/healthz" >/dev/null 2>&1; then
        break
    fi
    sleep "\$delay"
done
mkdir -p /work/bare
git -C /work/bare init --bare --quiet
t0=\$(date +%s%3N)
git -C /work/bare -c credential.helper= -c core.hooksPath=/dev/null \
    -c protocol.allow=never -c protocol.https.allow=always \
    fetch --no-tags --no-recurse-submodules -- \
    "https://git-mirror.order-up-ci.svc/demo/workspace.git" \
    "${head_sha}:refs/heads/candidate" "${base_sha}:refs/heads/base"
t1=\$(date +%s%3N)
git -C /work/bare bundle create /work/candidate.bundle refs/heads/candidate >/dev/null 2>&1
t2=\$(date +%s%3N)
git clone -q --no-local /work/candidate.bundle /work/repo
git -C /work/repo checkout -q --detach "${head_sha}"
t3=\$(date +%s%3N)
python3 /scripts/normalize_mtimes.py /work/repo "${base_sha}" "${head_sha}" >/dev/null
t4=\$(date +%s%3N)
printf '{"pod":"%s","git_fetch_ms":%d,"checkout_ms":%d,"mtime_normalize_ms":%d}' \
    "\$(hostname)" "\$((t1 - t0))" "\$((t3 - t2))" "\$((t4 - t3))" > /dev/termination-log
EOF
)

for idx in 1 2 3; do
    submit_bench_claim "git-bench-${idx}" ci-rust "$git_fetch_cmd"
done

declare -a git_results=()
for idx in 1 2 3; do
    res=$(wait_claim_result "git-bench-${idx}" 90)
    git_results+=("$res")
    echo "  pod git-bench-${idx}: $res"
done

# ---------------------------------------------------------------------------
# SCENARIO 2: Cross-Pod Warm target/ Fingerprint Reuse (Pod A Warmer -> Pod B PR)
#             + Pod A compiles Stage A test binary archive -> artifact-proxy PUT
#             + Pod A warms sccache-rw WebDAV cache
# ---------------------------------------------------------------------------
echo "=== Scenario 2: Cross-Pod Warm target/ Reuse (Pod A Warmer -> Pod B PR Verifier) ==="
artifact_put_url=$(sign_artifact_url PUT stage-a.tar.zst)
artifact_get_url=$(sign_artifact_url GET stage-a.tar.zst)

warmer_cmd=$(cat <<EOF
set -euo pipefail
for delay in 0.5 1 2 4; do
    if curl --cacert /etc/git-ca/ca.crt -fsS --max-time 2 "https://git-mirror.order-up-ci.svc/healthz" >/dev/null 2>&1; then
        break
    fi
    sleep "\$delay"
done
mkdir -p /work/bare /work/target /work/artifacts
git -C /work/bare init --bare --quiet
git -C /work/bare fetch --no-tags --no-recurse-submodules -- \
    "https://git-mirror.order-up-ci.svc/demo/workspace.git" \
    "${base_sha}:refs/heads/base"
git clone -q --no-local /work/bare /work/repo
git -C /work/repo checkout -q --detach "${base_sha}"
python3 /scripts/normalize_mtimes.py /work/repo "${base_sha}" "${base_sha}" >/dev/null

export CARGO_TARGET_DIR=/work/target
export CARGO_INCREMENTAL=0
export RUSTC_WRAPPER=/usr/local/bin/sccache
export SCCACHE_SERVER_UDS=/tmp/sccache-warmer.sock
export SCCACHE_IDLE_TIMEOUT=60
export CARGO_BUILD_JOBS=4

# Cold build + warm sccache-rw WebDAV + build test binaries
t0=\$(date +%s%3N)
cargo test --manifest-path /work/repo/Cargo.toml --offline --no-run --message-format=json > /tmp/build-msgs.json
t1=\$(date +%s%3N)
cold_ms=\$((t1 - t0))

# Also run unit tests on base so dev-test artifacts & fingerprints are warm
cargo test --manifest-path /work/repo/Cargo.toml --offline -- --skip integration_ >/dev/null

sccache_json=\$(sccache --show-stats --stats-format=json)
echo "\$sccache_json" >&2
sccache_writes=\$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(d["stats"]["cache_writes"])' "\$sccache_json")
sccache --stop-server >/dev/null 2>&1 || true

# Publish warm target/ seed keyed by Cargo.lock SHA-256 + latest
lock_sha=\$(sha256sum /work/repo/Cargo.lock | awk '{print \$1}')
seed_dest="/var/lib/ci-nvme/seeds/\${lock_sha}/target"
mkdir -p "\$seed_dest" "/var/lib/ci-nvme/seeds/latest/target"
cp -a --reflink=auto /work/target/. "\$seed_dest/"
cp -a --reflink=auto /work/target/. "/var/lib/ci-nvme/seeds/latest/target/"

# Extract compiled app test binary and archive it (compile-once for Stage B)
app_test_bin=\$(python3 - <<'PY'
import json
with open("/tmp/build-msgs.json") as fh:
    for line in fh:
        try:
            msg = json.loads(line)
        except Exception:
            continue
        if msg.get("reason") == "compiler-artifact" and msg.get("target", {}).get("name") == "app" and msg.get("profile", {}).get("test") and msg.get("executable"):
            print(msg["executable"])
            break
PY
)
test -x "\$app_test_bin"
cp "\$app_test_bin" /work/artifacts/app-tests
tar --zstd -cf /work/artifacts/output.tar.zst -C /work/artifacts app-tests
artifact_sha=\$(sha256sum /work/artifacts/output.tar.zst | awk '{print \$1}')

t2=\$(date +%s%3N)
curl -fsS -X PUT \
    -H "Content-Type: application/zstd" \
    -H "X-Content-SHA256: \${artifact_sha}" \
    --data-binary @/work/artifacts/output.tar.zst \
    "${artifact_put_url}" >/dev/null
t3=\$(date +%s%3N)
put_ms=\$((t3 - t2))

printf '{"cold_compile_ms":%d,"artifact_put_ms":%d,"artifact_sha256":"%s","lock_sha":"%s","sccache_writes":%d}' \
    "\$cold_ms" "\$put_ms" "\$artifact_sha" "\$lock_sha" "\${sccache_writes:-0}" > /dev/termination-log
EOF
)

submit_bench_claim "pod-a-warmer" ci-rust-warmer "$warmer_cmd"
pod_a_res=$(wait_claim_result "pod-a-warmer" 180)
echo "  Pod A (warmer): $pod_a_res"
cold_compile_ms=$(echo "$pod_a_res" | jq -er '.cold_compile_ms')
artifact_put_ms=$(echo "$pod_a_res" | jq -er '.artifact_put_ms')
artifact_sha256=$(echo "$pod_a_res" | jq -er '.artifact_sha256')
sccache_writes=$(echo "$pod_a_res" | jq -er '.sccache_writes')
(( sccache_writes > 0 )) || { echo "expected sccache_writes > 0 on warmer, got $sccache_writes" >&2; exit 1; }

# Completely separate Pod B (fresh container, fresh /work, RO seed mount)
pod_b_cmd=$(cat <<EOF
set -euo pipefail
for delay in 0.5 1 2 4; do
    if curl --cacert /etc/git-ca/ca.crt -fsS --max-time 2 "https://git-mirror.order-up-ci.svc/healthz" >/dev/null 2>&1; then
        break
    fi
    sleep "\$delay"
done
# Prove seed mount is strictly read-only on PR verifier pod
if touch /var/lib/ci-nvme/seeds/write-probe 2>/dev/null; then
    echo "ERROR: seed mount was writable on PR pod!" >&2
    exit 1
fi

mkdir -p /work/bare /work/target
git -C /work/bare init --bare --quiet
t_f0=\$(date +%s%3N)
git -C /work/bare fetch --no-tags --no-recurse-submodules -- \
    "https://git-mirror.order-up-ci.svc/demo/workspace.git" \
    "${head_sha}:refs/heads/candidate" "${base_sha}:refs/heads/base"
t_f1=\$(date +%s%3N)
git clone -q --no-local /work/bare /work/repo
git -C /work/repo checkout -q --detach "${head_sha}"
t_m0=\$(date +%s%3N)
python3 /scripts/normalize_mtimes.py /work/repo "${base_sha}" "${head_sha}" >/dev/null
t_m1=\$(date +%s%3N)

lock_sha=\$(sha256sum /work/repo/Cargo.lock | awk '{print \$1}')
seed_src="/var/lib/ci-nvme/seeds/\${lock_sha}/target"
test -d "\$seed_src"
t_s0=\$(date +%s%3N)
cp -a --reflink=auto "\$seed_src/." /work/target/
t_s1=\$(date +%s%3N)
seed_copy_ms=\$((t_s1 - t_s0))

# IMPORTANT: disable sccache here so we strictly prove Cargo .fingerprint/ reuse
# (zero rustc invocations for heavy-dep, build.rs, and mid-lib!)
export CARGO_TARGET_DIR=/work/target
export CARGO_INCREMENTAL=0
export RUSTC_WRAPPER=""
export CARGO_BUILD_JOBS=4

t_c0=\$(date +%s%3N)
cargo test --manifest-path /work/repo/Cargo.toml --offline --verbose -- --skip integration_ > /tmp/cargo.out 2> /tmp/cargo.err
t_c1=\$(date +%s%3N)
warm_ms=\$((t_c1 - t_c0))

cat /tmp/cargo.err >&2
cat /tmp/cargo.out >&2

# Assert the new PR test from the 1-file edit actually ran and passed!
grep -Fq "pr_tests::unit_pr_edit_works ... ok" /tmp/cargo.out

# Assert ONLY the 1 touched crate (app) was compiled — 0 dependency/build.rs recompilation!
compiled_crates=\$(python3 - <<'PY'
import json, re
with open("/tmp/cargo.err") as fh:
    err = fh.read()
compiled = sorted(set(re.findall(r"^\s*Compiling\s+([A-Za-z0-9_-]+)\s+v", err, re.M)))
build_scripts = re.findall(r"^\s*Running\s+.*build-script-build", err, re.M)
assert compiled == ["app"], f"expected ONLY ['app'] to compile, got {compiled}"
assert len(build_scripts) == 0, f"expected 0 build.rs runs, got {build_scripts}"
print(json.dumps(compiled))
PY
)

printf '{"git_fetch_ms":%d,"mtime_normalize_ms":%d,"seed_copy_ms":%d,"warm_compile_ms":%d,"compiled_crates":%s,"build_rs_runs":0}' \
    "\$((t_f1 - t_f0))" "\$((t_m1 - t_m0))" "\$seed_copy_ms" "\$warm_ms" "\$compiled_crates" > /dev/termination-log
EOF
)

submit_bench_claim "pod-b-pr-warm" ci-rust "$pod_b_cmd"
pod_b_res=$(wait_claim_result "pod-b-pr-warm" 150)
echo "  Pod B (PR warm): $pod_b_res"
seed_copy_ms=$(echo "$pod_b_res" | jq -er '.seed_copy_ms')
warm_compile_ms=$(echo "$pod_b_res" | jq -er '.warm_compile_ms')

# ---------------------------------------------------------------------------
# SCENARIO 3: Cross-Pod Compile-Once -> Zero-Compile Stage B Fan-Out
#             (Pod B1: ci-test-runner; Pod B2: ci-test-services with K8s 1.35
#              native sidecars postgres:17-alpine on tmpfs + redis:7-alpine)
# ---------------------------------------------------------------------------
echo "=== Scenario 3: Cross-Pod Compile-Once -> Zero-Compile Native Sidecar Fan-Out ==="

stage_b_runner_cmd=$(cat <<EOF
set -eu
# Prove ZERO Rust toolchain exists in Stage B runner image
if command -v rustc >/dev/null 2>&1 || command -v cargo >/dev/null 2>&1; then
    echo "ERROR: rustc/cargo unexpectedly present in Stage B runner" >&2
    exit 1
fi
# Prove unsigned artifact GET is rejected (403)
code=\$(curl -s -o /dev/null -w '%{http_code}' "http://artifact-proxy.${ns}.svc:8080/artifacts/stage-a.tar.zst")
test "\$code" = "403"

mkdir -p /work/artifacts /work/bin
t0=\$(date +%s%3N)
curl -fsS "${artifact_get_url}" -o /work/artifacts/input.tar.zst
t1=\$(date +%s%3N)
got_sha=\$(sha256sum /work/artifacts/input.tar.zst | awk '{print \$1}')
test "\$got_sha" = "${artifact_sha256}"
tar --zstd -xf /work/artifacts/input.tar.zst -C /work/bin
chmod +x /work/bin/app-tests

t2=\$(date +%s%3N)
/work/bin/app-tests --skip integration_ > /tmp/runner.out
t3=\$(date +%s%3N)
grep -Fq "tests::unit_app_value_works ... ok" /tmp/runner.out
printf '{"pod":"%s","artifact_get_ms":%d,"test_run_ms":%d,"rustc_invocations":0}' \
    "\$(hostname)" "\$((t1 - t0))" "\$((t3 - t2))" > /dev/termination-log
EOF
)

stage_b_services_cmd=$(cat <<EOF
set -eu
# Prove ZERO Rust toolchain exists in Stage B services image
if command -v rustc >/dev/null 2>&1 || command -v cargo >/dev/null 2>&1; then
    echo "ERROR: rustc/cargo unexpectedly present in Stage B services pod" >&2
    exit 1
fi

mkdir -p /work/artifacts /work/bin
t0=\$(date +%s%3N)
curl -fsS "${artifact_get_url}" -o /work/artifacts/input.tar.zst
t1=\$(date +%s%3N)
got_sha=\$(sha256sum /work/artifacts/input.tar.zst | awk '{print \$1}')
test "\$got_sha" = "${artifact_sha256}"
tar --zstd -xf /work/artifacts/input.tar.zst -C /work/bin
chmod +x /work/bin/app-tests

t2=\$(date +%s%3N)
/work/bin/app-tests integration_ > /tmp/svc.out
t3=\$(date +%s%3N)
cat /tmp/svc.out >&2
grep -Fq "integration_postgres_sidecar_select_42 ... ok" /tmp/svc.out
grep -Fq "integration_redis_sidecar_ping_set_get ... ok" /tmp/svc.out
printf '{"pod":"%s","artifact_get_ms":%d,"test_run_ms":%d,"rustc_invocations":0,"postgres":"ok","redis":"ok"}' \
    "\$(hostname)" "\$((t1 - t0))" "\$((t3 - t2))" > /dev/termination-log
EOF
)

submit_bench_claim "stage-b-runner" ci-test-runner "$stage_b_runner_cmd"
submit_bench_claim "stage-b-services" ci-test-services "$stage_b_services_cmd"

stage_b_runner_res=$(wait_claim_result "stage-b-runner" 120)
stage_b_services_res=$(wait_claim_result "stage-b-services" 150)
echo "  Stage B1 (runner, zero-compile):   $stage_b_runner_res"
echo "  Stage B2 (services, pg17+redis7):  $stage_b_services_res"

# Confirm K8s 1.35 native sidecar pod cleanly reaches Succeeded after main container exits 0.
local_kubectl -n "$ns" wait --for=jsonpath='{.status.phase}=Succeeded' pods -l "$task_label=stage-b-services" --timeout=40s >/dev/null

# ---------------------------------------------------------------------------
# SCENARIO 4: Cross-Pod sccache RO vs RW + Strict NetworkPolicy Enforcement
# ---------------------------------------------------------------------------
echo "=== Scenario 4: Cross-Pod sccache RO Cache HITs & NetworkPolicy Egress Enforcement ==="

sccache_ro_cmd=$(cat <<EOF
set -euo pipefail
for delay in 0.5 1 2 4; do
    if curl --cacert /etc/git-ca/ca.crt -fsS --max-time 2 "https://git-mirror.order-up-ci.svc/healthz" >/dev/null 2>&1; then
        break
    fi
    sleep "\$delay"
done
mkdir -p /work/bare /work/target
git -C /work/bare init --bare --quiet
git -C /work/bare fetch --no-tags --no-recurse-submodules -- \
    "https://git-mirror.order-up-ci.svc/demo/workspace.git" \
    "${base_sha}:refs/heads/base"
git clone -q --no-local /work/bare /work/repo
git -C /work/repo checkout -q --detach "${base_sha}"
python3 /scripts/normalize_mtimes.py /work/repo "${base_sha}" "${base_sha}" >/dev/null

# 1. Direct PUT to sccache-ro MUST return 403 Forbidden
ro_put_code=\$(curl -s -o /dev/null -w '%{http_code}' -X PUT --data 'poison' "http://sccache-ro.${ns}.svc:8080/poison-test")
test "\$ro_put_code" = "403"

# 2. Egress to sccache-rw (:8082) MUST be blocked by NetworkPolicy
if curl -fsS --connect-timeout 3 --max-time 4 "http://sccache-rw.${ns}.svc:8080/healthz" >/dev/null 2>&1; then
    echo "ERROR: PR pod reached sccache-rw despite NetworkPolicy!" >&2
    exit 1
fi

# 3. Egress to git-mirror-push (:8443) MUST be blocked by NetworkPolicy
if curl -ksS --connect-timeout 3 --max-time 4 "https://git-mirror-push.${ns}.svc:8443/healthz" >/dev/null 2>&1; then
    echo "ERROR: PR pod reached git-mirror-push:8443 despite NetworkPolicy!" >&2
    exit 1
fi

# 4. Cold target/ build with sccache-ro WebDAV MUST get cross-pod cache HITs!
export CARGO_TARGET_DIR=/work/target
export CARGO_INCREMENTAL=0
export RUSTC_WRAPPER=/usr/local/bin/sccache
export SCCACHE_SERVER_UDS=/tmp/sccache-ro.sock
export SCCACHE_IDLE_TIMEOUT=60
export CARGO_BUILD_JOBS=4

t0=\$(date +%s%3N)
cargo test --manifest-path /work/repo/Cargo.toml --offline --no-run >/dev/null
t1=\$(date +%s%3N)
ro_compile_ms=\$((t1 - t0))

stats_json=\$(sccache --show-stats --stats-format=json)
echo "\$stats_json" >&2
hits=\$(python3 -c 'import json,sys; d=json.loads(sys.argv[1]); print(sum(d["stats"]["cache_hits"]["counts"].values()))' "\$stats_json")
sccache --stop-server >/dev/null 2>&1 || true
test "\${hits:-0}" -gt 0

# 5. Egress to external internet MUST be blocked by NetworkPolicy
if curl -ksS --connect-timeout 3 --max-time 4 "https://1.1.1.1/" >/dev/null 2>&1; then
    echo "ERROR: PR pod reached external internet despite NetworkPolicy!" >&2
    exit 1
fi

printf '{"sccache_ro_compile_ms":%d,"sccache_hits":%d,"ro_put_code":%s,"rw_blocked":true,"push_blocked":true,"internet_blocked":true}' \
    "\$ro_compile_ms" "\$hits" "\$ro_put_code" > /dev/termination-log
EOF
)

submit_bench_claim "sccache-ro-pr" ci-rust "$sccache_ro_cmd"
sccache_ro_res=$(wait_claim_result "sccache-ro-pr" 150)
echo "  Pod C (sccache-ro PR): $sccache_ro_res"

proxy_stats=$(local_kubectl -n "$ns" exec sccache-proxy -- python3 -c \
    'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8081/__stats").read().decode())')
echo "  sccache-proxy server counters: $proxy_stats"
echo "$proxy_stats" | jq -e '.rw_puts > 0 and .ro_hits > 0 and .ro_put_denied >= 1' >/dev/null

# Cleanly delete all claims and verify drain before cluster teardown
local_kubectl -n "$ns" delete sandboxclaims --all --cascade=foreground --timeout=60s >/dev/null
local_kubectl -n "$ns" wait --for=delete pods -l voltage.cloud/ci-role=verifier --timeout=60s >/dev/null

# ---------------------------------------------------------------------------
# Summary Table
# ---------------------------------------------------------------------------
speedup=$(python3 - "$cold_compile_ms" "$warm_compile_ms" <<'PY'
import sys
c, w = float(sys.argv[1]), max(float(sys.argv[2]), 1.0)
print(f"{c / w:.2f}x")
PY
)

echo ""
echo "================================================================================"
echo "CROSS-POD K3s v1.35.11 FAST RUST CI BENCHMARK SUMMARY"
echo "================================================================================"
printf "%-36s | %s\n" "Scenario / Metric" "Measured Value"
echo "-------------------------------------+------------------------------------------"
printf "%-36s | %sms (refs/order-up/verify/%s)\n" "1. Controller push -> git-mirror:8443" "$push_ms" "${head_sha:0:12}"
for idx in 1 2 3; do
    r="${git_results[$((idx - 1))]}"
    printf "%-36s | fetch=%sms checkout=%sms mtime=%sms\n" \
        "1. Verifier pod #${idx} (concurrent)" \
        "$(echo "$r" | jq -r '.git_fetch_ms')" \
        "$(echo "$r" | jq -r '.checkout_ms')" \
        "$(echo "$r" | jq -r '.mtime_normalize_ms')"
done
printf "%-36s | cold=%sms (heavy-dep+build.rs+mid-lib+app)\n" "2. Pod A warmer (cold compile)" "$cold_compile_ms"
printf "%-36s | seed_copy=%sms warm=%sms (%s speedup; compiled=['app'], build.rs=0)\n" \
    "2. Pod B PR (warm target reuse)" "$seed_copy_ms" "$warm_compile_ms" "$speedup"
printf "%-36s | put=%sms sha256=%s...\n" "3. Pod A compile-once archive PUT" "$artifact_put_ms" "${artifact_sha256:0:16}"
printf "%-36s | get=%sms test=%sms rustc_invocations=0\n" \
    "3. Stage B1 ci-test-runner" \
    "$(echo "$stage_b_runner_res" | jq -r '.artifact_get_ms')" \
    "$(echo "$stage_b_runner_res" | jq -r '.test_run_ms')"
printf "%-36s | get=%sms test=%sms rustc_invocations=0 (pg17+redis7)\n" \
    "3. Stage B2 ci-test-services" \
    "$(echo "$stage_b_services_res" | jq -r '.artifact_get_ms')" \
    "$(echo "$stage_b_services_res" | jq -r '.test_run_ms')"
printf "%-36s | compile=%sms hits=%s rw_puts=%s ro_hits=%s ro_put=403 netpol=ENFORCED\n" \
    "4. Cross-pod sccache RO vs RW" \
    "$(echo "$sccache_ro_res" | jq -r '.sccache_ro_compile_ms')" \
    "$(echo "$sccache_ro_res" | jq -r '.sccache_hits')" \
    "$(echo "$proxy_stats" | jq -r '.rw_puts')" \
    "$(echo "$proxy_stats" | jq -r '.ro_hits')"
echo "================================================================================"
echo "PASS all 4 cross-pod K3s CI benchmarks at ${SECONDS}s"
