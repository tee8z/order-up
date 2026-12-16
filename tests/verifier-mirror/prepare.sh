#!/bin/sh
# Generate the entire fixture offline, without importing host Git state.
set -eu
test "$(id -u)" = 10001
export ORDER_UP_DATA_DIR=/tmp/generated/data
mkdir -p "$ORDER_UP_DATA_DIR/types"
cat > "$ORDER_UP_DATA_DIR/projects.toml" <<'TOML'
version = 2
[targets.demo]
name = "Mirror fixture"
project = "DEMO"
repository = "example/demo"
branch = "main"
status_context = "local-gate"
deployment = "Manual."
TOML
cd /tmp/generated
git config --file gitconfig url.file:///opt/fixture/mirror.git.insteadOf https://github.com/example/demo.git
git init -q -b main /tmp/source
cd /tmp/source
git config user.name Fixture
git config user.email fixture@example.invalid
export GIT_AUTHOR_DATE=2025-01-01T00:00:00Z GIT_COMMITTER_DATE=2025-01-01T00:00:00Z
cat > .order-up.toml <<'TOML'
version = 2
[stages.unit]
name = "Check candidate"
trigger = ["verification"]
argv = ["grep", "-qx", "good", "candidate.txt"]
TOML
git add .order-up.toml
git commit -qm base
base=$(git rev-parse HEAD)
order-up-verifier plan --repo /tmp/source --target demo --rev "$base" --json > /tmp/plan.json
for value in good bad; do
    echo "$value" >candidate.txt
    git add candidate.txt
    git commit -qm "$value"
    jq -ce --arg base "$base" --arg head "$(git rev-parse HEAD)" '{
        task_id:("verify-" + $head[0:32]),
        repository_url:"https://github.com/example/demo.git",
        request:{run_id:"00000000-0000-4000-8000-000000000001",attempt:1,
            target_id:"demo",repository:"example/demo",head:$head,base:$base,
            manifest:".order-up.toml",phase:"verification",stage_hash:.stage_hash,
            profile_hash:.profile_hash,expected_stages:.verification_stages}
    }' /tmp/plan.json >"/tmp/generated/$value.json"
done
git clone -q --bare --no-local . /tmp/generated/mirror.git
cd /tmp/generated
jq -c '.request.repository="example/other" | .repository_url="https://github.com/example/other.git"' good.json >other.json
