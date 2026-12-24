#!/usr/bin/env bash
# Run one check from .order-up.toml.
#
# A builder has Nix and enters the dev shell. A cluster runner has no internet
# access. Its image holds the same tools, the plugin's registry settings and the
# locked flake inputs, and names them in the file below.
set -euo pipefail

runner=/usr/local/share/order-up-runner/env
if [[ -f $runner ]]; then
  # shellcheck disable=SC1090
  source "$runner"
fi

case ${1:-} in
  run)
    shift
    if [[ -f $runner ]]; then
      exec "$@"
    fi
    exec nix develop --no-update-lock-file --command "$@"
    ;;
  plugin)
    if [[ ! -f $runner ]]; then
      exec nix build --no-link --no-update-lock-file .#checks.x86_64-linux.plugin
    fi
    cd plugin
    npm ci --ignore-scripts --no-audit --no-fund
    npm run typecheck
    exec node --experimental-strip-types --test tests/*.test.mjs
    ;;
  modules)
    checks=(order-up-stack-modes agent-tools)
    if [[ ! -f $runner ]]; then
      exec nix build --no-link --no-update-lock-file "${checks[@]/#/.#checks.x86_64-linux.}"
    fi
    # Evaluate every module assertion. Only a builder also builds the checks.
    if ! cmp -s flake.lock "$ORDER_UP_RUNNER_FLAKE_LOCK"; then
      echo "This change updates flake.lock. Rebuild the runner image or verify it on a builder." >&2
      exit 1
    fi
    mapfile -t inputs < "$ORDER_UP_RUNNER_FLAKE_INPUTS.paths"
    nix copy --no-check-sigs --from "file://$ORDER_UP_RUNNER_FLAKE_INPUTS" "${inputs[@]}"
    for check in "${checks[@]}"; do
      nix eval --no-update-lock-file --raw ".#checks.x86_64-linux.$check.drvPath"
      echo
    done
    ;;
  *)
    echo "usage: order-up-check.sh run COMMAND... | plugin | modules" >&2
    exit 2
    ;;
esac
