#!/usr/bin/env bash
# Build only from an existing local verifier image. Never publish this fixture.
set -euo pipefail
cd "$(dirname "$0")"
base=${1:?Specify a local verifier image}
id=$(docker image inspect --format '{{.Id}}' "$base")
echo "Verifier base $id"
image="order-up-mirror-fixture:$(cat /proc/sys/kernel/random/uuid)"
cleanup() {
    docker image rm "$image" >/dev/null
}
docker build --network=none --pull=false --build-arg "VERIFIER_IMAGE=$base" -t "$image" .
trap cleanup EXIT
# Check the selected base even when a local tag moved during the build.
layers=$(docker image inspect --format '{{json .RootFS.Layers}}' "$id")
docker image inspect "$image" | jq -e --argjson layers "$layers" '
    .[0] | .RootFS.Layers[:($layers|length)] == $layers and
    .Config.Entrypoint == ["/usr/local/bin/order-up-verifier", "sandbox"]
' >/dev/null
for scenario in good bad other; do
    docker run --rm --pull=never --network none --read-only --cap-drop ALL \
        --security-opt no-new-privileges --pids-limit 128 --cpus 1 --memory 4g \
        --tmpfs /tmp:rw,exec,nosuid,nodev,mode=1777,size=3g \
        --entrypoint /usr/bin/timeout "$image" -k 5 180 sh /opt/fixture/check.sh "$scenario"
done
