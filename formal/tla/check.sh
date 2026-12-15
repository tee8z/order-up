#!/usr/bin/env bash
# Model-check formal/tla/SpeculativeLanes.tla with TLC (nixpkgs#tlaplus).
# Usage: formal/tla/check.sh [good|broken|all]   (default: all)
#   good   : the faithful model must pass every invariant + liveness.
#   broken : each Broken_*.cfg must FAIL with an invariant violation (TLC exit 12).
set -euo pipefail
root="$(cd "$(dirname "$0")/../.." && pwd)"
mode="${1:-all}"
tlc() { nix shell nixpkgs#tlaplus -c tlc -workers "${TLC_WORKERS:-2}" "$@"; }
meta="$(mktemp -d)"; trap 'rm -rf "$meta"' EXIT
cd "$root/formal/tla"

run_good() {
  echo "== FastForward.cfg (expect pass)"
  tlc -metadir "$meta/fast-forward" -config FastForward.cfg FastForward.tla
  echo "== SpeculativeLanes.cfg (expect pass)"
  tlc -metadir "$meta/good" -config SpeculativeLanes.cfg SpeculativeLanes.tla
}
run_broken() {
  for cfg in Broken_NoTreeCheck Broken_NoPolicyCheck; do
    echo "== $cfg.cfg (expect invariant violation)"
    set +e
    tlc -metadir "$meta/$cfg" -config "$cfg.cfg" SpeculativeLanes.tla >"$meta/$cfg.out" 2>&1
    rc=$?
    set -e
    grep -E "Invariant .* is violated|Error:" "$meta/$cfg.out" | head -3 || true
    if [ "$rc" -ne 12 ] || ! grep -q "Invariant NoUnverifiedMerge is violated" "$meta/$cfg.out"; then
      echo "FAIL: $cfg expected TLC exit 12 with NoUnverifiedMerge violated, got $rc" >&2
      tail -20 "$meta/$cfg.out" >&2
      exit 1
    fi
  done
}
case "$mode" in
  good) run_good ;;
  broken) run_broken ;;
  all) run_good; run_broken ;;
  *) echo "usage: $0 [good|broken|all]" >&2; exit 2 ;;
esac
echo "check-tla: OK ($mode)"
