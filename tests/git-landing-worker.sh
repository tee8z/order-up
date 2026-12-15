#!/usr/bin/env bash
# Local-only exercise of the trusted worker endpoint with an isolated test identity.
set -euo pipefail
worker="$(cd "$(dirname "$0")"/.. && pwd)/examples/git-landing-worker.py"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cd "$scratch"
export LAND_REMOTE="$scratch/origin.git" LAND_TARGET=refs/heads/main LAND_SOURCE_PREFIX=refs/heads/work/
export LAND_SIGNING_KEY="$scratch/key" LAND_SIGNERS="$scratch/signers" LAND_RECEIPTS="$scratch/receipts"
export LAND_VERIFIER="$scratch/verify"
mkdir "$LAND_RECEIPTS"
ssh-keygen -q -t ed25519 -N '' -f "$LAND_SIGNING_KEY"
printf 'test %s\n' "$(cat "$LAND_SIGNING_KEY.pub")" > "$LAND_SIGNERS"
printf '%s\n' '#!/usr/bin/env bash' 'echo "$3"' > "$LAND_VERIFIER"
chmod 700 "$LAND_VERIFIER"
git init -q --bare "$LAND_REMOTE"
git init -q -b main repo
cd repo
git config user.name Test
git config user.email test@example.org
git config gpg.format ssh
git config user.signingKey "$LAND_SIGNING_KEY"
git commit -q -S --allow-empty -m base
base=$(git rev-parse HEAD)
git push -q "$LAND_REMOTE" HEAD:refs/heads/main
echo test > feature
git add feature
git commit -q -S -m source
source_sha=$(git rev-parse HEAD)
ref=refs/heads/work/topic
git bundle create "$scratch/source.bundle" HEAD
python3 "$worker" publish "$LAND_REMOTE" "$source_sha" "$scratch/source.bundle" "$ref"
git commit -q -S --amend -m candidate
candidate=$(git rev-parse HEAD)
git bundle create "$scratch/candidate.bundle" HEAD
args=("$LAND_REMOTE" "$base" "$source_sha" "$candidate" "$scratch/candidate.bundle")
if python3 "$worker" push "${args[@]}" "$LAND_TARGET" "$ref" base 2>/dev/null; then
    echo "Worker accepted a push before verification" >&2
    exit 1
fi
[[ $(python3 "$worker" verify "${args[@]}") == "$candidate" ]]
python3 "$worker" push "${args[@]}" "$LAND_TARGET" "$ref" head
args[2]="$candidate"
python3 "$worker" push "${args[@]}" "$LAND_TARGET" "$ref" base
[[ $(git -C "$LAND_REMOTE" rev-parse main) == "$candidate" ]]
[[ $(git -C "$LAND_REMOTE" rev-parse work/topic) == "$candidate" ]]
