remote_name=${1:-}
remote_url=${2:-}

# Read stdin once so we can both chain to a repo-local hook and inspect refs.
stdin_data=$(cat)

git_dir=$(git rev-parse --git-dir 2>/dev/null || true)
if [[ -n $git_dir && -x "$git_dir/hooks/pre-push" ]]; then
  printf '%s' "$stdin_data" | "$git_dir/hooks/pre-push" "$remote_name" "$remote_url"
fi

if [[ ${ORDER_UP_SKIP_GIT_HOOKS:-0} == 1 ]]; then
  exit 0
fi

if [[ ${ORDER_UP_FORCE_GIT_HOOKS:-0} != 1 ]]; then
  top=$(git rev-parse --show-toplevel 2>/dev/null || pwd)
  case "$top" in
    /tmp/* | /var/tmp/* | /run/* | /build/*) exit 0 ;;
  esac
fi

parse_repo_slug() {
  local url=$1
  local rest=""
  case "$url" in
    https://*/* | http://*/* | ssh://*/*)
      rest=${url#*://}
      rest=${rest#*/}
      ;;
    *@*:*/*)
      rest=${url#*:}
      ;;
    *)
      return 1
      ;;
  esac
  rest=${rest%/}
  rest=${rest%.git}
  if [[ $rest =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$ ]]; then
    printf '%s\n' "$rest"
    return 0
  fi
  return 1
}

check_land_queue_guard() {
  local branch=$1
  if [[ ${ORDER_UP_FORCE_PUSH_QUEUED:-0} == 1 ]]; then
    return 0
  fi
  local repo_slug
  if ! repo_slug=$(parse_repo_slug "$remote_url"); then
    return 0
  fi
  local api_base=${ORDER_UP_SERVER_API:-http://127.0.0.1:8741}
  api_base=${api_base%/}
  local repo_q branch_q
  repo_q=$(jq -nr --arg v "$repo_slug" '$v | @uri')
  branch_q=$(jq -nr --arg v "$branch" '$v | @uri')
  local resp
  if ! resp=$(curl -fsS --connect-timeout 0.2 --max-time 0.5 \
    "${api_base}/api/v1/land-queue?repo=${repo_q}&branch=${branch_q}&active_only=true" 2>/dev/null); then
    # Fail open if order-up-server is unreachable.
    return 0
  fi
  if printf '%s' "$resp" | jq -e '(.entries // []) | length > 0' >/dev/null 2>&1; then
    local info
    info=$(printf '%s' "$resp" | jq -r '.entries[0] | "#\(.pr_number) (\(.state))"' 2>/dev/null || echo "queued")
    echo "order-up pre-push: branch '$branch' in $repo_slug is actively queued for landing ($info); do not push while queued." >&2
    echo "Cancel first with 'order-up-pr queue cancel --repo $repo_slug' or override with ORDER_UP_FORCE_PUSH_QUEUED=1." >&2
    exit 1
  fi
}

while read -r _local_ref _local_sha remote_ref _remote_sha; do
  [[ -n ${remote_ref:-} ]] || continue
  case "$remote_ref" in
    refs/heads/main | refs/heads/master)
      echo "order-up pre-push: direct pushes to $remote_ref are refused; push a feature branch and open a PR (gh pr create)." >&2
      exit 1
      ;;
    refs/heads/*)
      check_land_queue_guard "${remote_ref#refs/heads/}"
      ;;
  esac
done <<<"$stdin_data"
