#!/bin/sh
# Synthetic billing launcher. No subprocesses or external credentials.
set -eu
test "$#" = 0
test "$PWD" = /
test -z "${HOME-}${PASEO_AGENT_ID-}${ANTHROPIC_API_KEY-}${GITHUB_TOKEN-}${ORDER_UP_EXIT_AUTHORITY-}"
IFS= read -r request
printf '%s\n' "$request" > "$0.request"
printf '%s\n' "$$" > "$0.pid"
case "$0" in
  *delay) IFS= read -r release < "$0.release" ;;
  *denied) printf 'denied\n'; exit 0 ;;
  *wrong) request="$request " ;;
  *timeout) IFS= read -r ignored; exit 1 ;;
esac
printf 'reserved 10000000-0000-4000-8000-000000000001 %s\n' "$request"
IFS= read -r fork
printf '%s\n' "$fork" > "$0.fork"
if IFS= read -r extra; then exit 1; fi
printf '%s\n' 'FIXTURE_RESPONSE'
