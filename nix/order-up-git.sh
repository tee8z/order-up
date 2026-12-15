usage() {
  cat >&2 <<'EOF'
Usage:
  order-up-git check [--base REF] [--allow-merge]
      Verify current branch is not main/master, history is linear above base,
      every commit is signed, subjects follow Conventional Commits, and no
      AI attribution trailers exist.
  order-up-git squash [--base REF] -m SUBJECT [-b BODY]
      Fetch origin, soft-reset to merge-base with origin/<base>, create one
      SSH-signed commit, and run check.
  order-up-git restack [--base REF]
      Fetch origin, rebase current branch onto origin/<base> preserving commit
      signing, and run check.
EOF
  exit 2
}

default_base() {
  local sym
  sym=$(git symbolic-ref -q --short refs/remotes/origin/HEAD 2>/dev/null || true)
  if [[ -n $sym ]]; then
    printf '%s\n' "${sym#origin/}"
    return
  fi
  if git show-ref --verify --quiet refs/remotes/origin/main; then
    printf 'main\n'
  elif git show-ref --verify --quiet refs/remotes/origin/master; then
    printf 'master\n'
  elif git show-ref --verify --quiet refs/heads/main; then
    printf 'main\n'
  else
    printf 'master\n'
  fi
}

resolve_base_ref() {
  local base=$1
  if git rev-parse --verify --quiet "$base^{commit}" >/dev/null; then
    printf '%s\n' "$base"
  elif git rev-parse --verify --quiet "origin/$base^{commit}" >/dev/null; then
    printf 'origin/%s\n' "$base"
  else
    echo "order-up-git: cannot resolve base ref '$base'" >&2
    exit 1
  fi
}

cmd_check() {
  local base="" allow_merge=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --base) [[ $# -ge 2 ]] || usage; base=$2; shift 2 ;;
      --allow-merge) allow_merge=1; shift ;;
      -h | --help) usage ;;
      *) usage ;;
    esac
  done
  [[ -n $base ]] || base=$(default_base)
  local base_ref branch range errs=0 count=0
  base_ref=$(resolve_base_ref "$base")
  branch=$(git symbolic-ref --short HEAD 2>/dev/null || echo "DETACHED")
  if [[ $branch == main || $branch == master ]]; then
    echo "FAIL: currently on default branch '$branch' (use a feature branch)" >&2
    errs=$((errs + 1))
  fi

  range="${base_ref}..HEAD"
  if [[ $allow_merge -eq 0 ]]; then
    local merges
    merges=$(git rev-list --merges "$range")
    if [[ -n $merges ]]; then
      echo "FAIL: non-linear merge commit(s) above $base_ref: $(tr '\n' ' ' <<<"$merges")" >&2
      errs=$((errs + 1))
    fi
  fi

  while read -r sha; do
    [[ -n $sha ]] || continue
    count=$((count + 1))
    local short sig subject body
    short=${sha:0:8}
    sig=$(git log -1 --format='%G?' "$sha")
    subject=$(git log -1 --format='%s' "$sha")
    body=$(git log -1 --format='%B' "$sha")
    if [[ $sig == N ]]; then
      echo "FAIL: $short is unsigned ($subject)" >&2
      errs=$((errs + 1))
    fi
    if ! grep -Eq '^(Merge |Revert "|(fixup|squash|amend)! |[a-z][a-z0-9_-]*(\([A-Za-z0-9._/-]+\))?!?: [^[:space:]])' <<<"$subject"; then
      echo "FAIL: $short non-conventional subject: $subject" >&2
      errs=$((errs + 1))
    fi
    if grep -Eiq '^[[:space:]]*Co-Authored-By:|(^|[[:space:]])(Generated (with|by)|🤖[[:space:]]*Generated)' <<<"$body"; then
      echo "FAIL: $short contains disallowed attribution trailer" >&2
      errs=$((errs + 1))
    fi
  done < <(git rev-list "$range")

  if [[ $errs -gt 0 ]]; then
    exit 1
  fi
  echo "OK: branch=$branch base=$base_ref commits=$count (all signed, linear, policy-clean)"
}

cmd_squash() {
  local base="" subject="" body=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --base) [[ $# -ge 2 ]] || usage; base=$2; shift 2 ;;
      -m | --message) [[ $# -ge 2 ]] || usage; subject=$2; shift 2 ;;
      -b | --body) [[ $# -ge 2 ]] || usage; body=$2; shift 2 ;;
      -h | --help) usage ;;
      *) usage ;;
    esac
  done
  [[ -n $subject ]] || { echo "order-up-git squash: -m SUBJECT is required" >&2; exit 2; }
  [[ -n $base ]] || base=$(default_base)
  local branch
  branch=$(git symbolic-ref --short HEAD 2>/dev/null || true)
  if [[ -z $branch || $branch == main || $branch == master ]]; then
    echo "order-up-git squash: refusing to squash on '$branch'" >&2
    exit 1
  fi
  if [[ -n $(git status --porcelain) ]]; then
    echo "order-up-git squash: working tree is dirty; commit or stash first" >&2
    exit 1
  fi
  git fetch -q origin "$base"
  local mb
  mb=$(git merge-base HEAD "origin/$base")
  git reset --soft "$mb"
  if [[ -n $body ]]; then
    git commit -S -m "$subject" -m "$body"
  else
    git commit -S -m "$subject"
  fi
  cmd_check --base "origin/$base"
}

cmd_restack() {
  local base=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --base) [[ $# -ge 2 ]] || usage; base=$2; shift 2 ;;
      -h | --help) usage ;;
      *) usage ;;
    esac
  done
  [[ -n $base ]] || base=$(default_base)
  local branch
  branch=$(git symbolic-ref --short HEAD 2>/dev/null || true)
  if [[ -z $branch || $branch == main || $branch == master ]]; then
    echo "order-up-git restack: refusing to restack '$branch'" >&2
    exit 1
  fi
  git fetch -q origin "$base"
  git -c commit.gpgsign=true rebase "origin/$base"
  cmd_check --base "origin/$base"
}

sub=${1:-}
[[ -n $sub ]] || usage
shift
case "$sub" in
  check) cmd_check "$@" ;;
  squash) cmd_squash "$@" ;;
  restack) cmd_restack "$@" ;;
  -h | --help) usage ;;
  *) usage ;;
esac
