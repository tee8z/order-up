msg_file=${1:-}
[[ -n $msg_file && -r $msg_file ]] || exit 0

# Chain to any repo-local commit-msg hook first.
git_dir=$(git rev-parse --git-dir 2>/dev/null || true)
if [[ -n $git_dir && -x "$git_dir/hooks/commit-msg" ]]; then
  "$git_dir/hooks/commit-msg" "$@"
fi

if [[ ${ORDER_UP_SKIP_GIT_HOOKS:-0} == 1 ]]; then
  exit 0
fi

# Skip scratch/unit-test repos unless explicitly forced (for hook self-tests).
if [[ ${ORDER_UP_FORCE_GIT_HOOKS:-0} != 1 ]]; then
  top=$(git rev-parse --show-toplevel 2>/dev/null || pwd)
  case "$top" in
    /tmp/* | /var/tmp/* | /run/* | /build/*) exit 0 ;;
  esac
  if ! git remote get-url origin >/dev/null 2>&1; then
    exit 0
  fi
fi

# Strip git comment lines and scissor diff block.
clean=$(awk '
  /^# -+ >8 -+/ { exit }
  /^#/ { next }
  { print }
' "$msg_file")

subject=$(printf '%s\n' "$clean" | awk 'NF { print; exit }')
[[ -n $subject ]] || exit 0

# Reject AI/agent attribution trailers and footers.
if [[ ${ORDER_UP_ALLOW_COAUTHOR:-0} != 1 ]] && grep -Eiq '^[[:space:]]*Co-Authored-By:' <<<"$clean"; then
  echo "order-up commit-msg: Co-Authored-By trailers are disallowed (set ORDER_UP_ALLOW_COAUTHOR=1 for human co-authors)." >&2
  exit 1
fi
if grep -Eiq '(^|[[:space:]])(Generated (with|by)|🤖[[:space:]]*Generated)' <<<"$clean"; then
  echo "order-up commit-msg: AI attribution lines ('Generated with/by ...') are disallowed in commit messages." >&2
  exit 1
fi

# Allow standard git-generated subjects (merges, reverts, fixup/squash/amend).
if grep -Eq '^(Merge |Revert "|(fixup|squash|amend)! )' <<<"$subject"; then
  exit 0
fi

# Require a concise `type(scope): subject` or `area: subject` header.
if ! grep -Eq '^[a-z][a-z0-9_-]*(\([A-Za-z0-9._/-]+\))?!?: [^[:space:]]' <<<"$subject"; then
  cat >&2 <<EOF
order-up commit-msg: subject must use Conventional Commit format:
  type(scope): concise imperative subject
Examples:
  feat(auth): validate session expiry
  fix: avoid nil panic on empty payload
Got:
  $subject
(Set ORDER_UP_SKIP_GIT_HOOKS=1 to bypass for a one-off commit.)
EOF
  exit 1
fi
