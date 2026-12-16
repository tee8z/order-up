#!/bin/sh
# One fresh container per claim, including each negative control.
set -eu
test "$(id -u):$(id -g)" = 10001:10001
test ! -w /opt/fixture/mirror.git
test ! -w "$ORDER_UP_DATA_DIR/projects.toml"
test ! -e /var/run/secrets/kubernetes.io/serviceaccount/token
if env | grep -Eq '^(GH_|GITHUB_|AWS_|PASEO_|SSH_AUTH_SOCK=|KUBECONFIG=|.*_TOKEN=)'; then
    echo 'unexpected credentials or agent configuration' >&2
    exit 1
fi
cd /opt/fixture
case "$1" in
    good) expected=0 ;;
    bad) expected=20 ;;
    other) expected=reject ;;
    *) exit 2 ;;
esac
ORDER_UP_VERIFY=$(cat "$1.json")
export ORDER_UP_VERIFY
rc=0
order-up-verifier sandbox /tmp/result.json 2>/tmp/verifier.log || rc=$?
if [ "$expected" = reject ]; then
    test "$rc" -ne 0
    test ! -e /tmp/result.json
    grep -q 'sandbox target repository mismatch' /tmp/verifier.log
    echo 'PASS unrelated repository rejected before fetch'
    exit 0
fi
if [ "$rc" -ne "$expected" ]; then
    echo "unexpected verifier exit $rc for $1" >&2
    tail -n 10 /tmp/verifier.log >&2
    exit 1
fi
bytes=$(wc -c </tmp/result.json)
test "$bytes" -le 4096
jq -es --argjson task "$ORDER_UP_VERIFY" --argjson rc "$rc" '
    length == 1 and (.[0] |
        .task_id == $task.task_id and .base == $task.request.base and
        .stage_hash == $task.request.stage_hash and .profile_hash == $task.request.profile_hash and
        .control.head == $task.request.head and .control.phase == "verification" and
        .control.passed == ($rc == 0) and ($rc == 0 or .control.failed_stage == "unit"))
' /tmp/result.json >/dev/null
echo "PASS $1 exit=$rc receipt=$bytes bytes"
