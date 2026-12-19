usage() {
  cat >&2 <<'EOF'
Usage:
  order-up-pr status [PR] [--repo OWNER/REPO] [--json]
      Single-call PR summary: state, mergeability, signed commit count,
      CI rollup (pass count + failing/pending checks only), unresolved review
      threads (id, file:line, author, excerpt), and diff stat.
  order-up-pr threads [PR] [--repo OWNER/REPO] [--json]
      List only unresolved review threads with thread IDs.
  order-up-pr resolve THREAD_ID
      Resolve a GitHub pull request review thread by GraphQL node ID.
  order-up-pr queue add [PR] [--repo OWNER/REPO] [--after PARENT_PR] [--json]
      Queue an open, non-draft PR into the order up Land Queue (optionally
      blocked after PARENT_PR).
  order-up-pr queue show [PR] [--repo OWNER/REPO] [--json]
      Show the Land Queue entry (and any dequeue failure card) for a PR.
  order-up-pr queue list [--repo OWNER/REPO] [--all] [--json]
      List active (or --all) Land Queue entries.
  order-up-pr queue cancel [PR] [--repo OWNER/REPO] [--reason TEXT] [--json]
      Remove a PR from the active Land Queue.
  order-up-pr verify [PR] [--repo OWNER/REPO] [--json]
      Run Order Up's isolated verifier for an open PR head and record a trusted
      verification receipt that Land Queue promotes directly on exact tree match.
  order-up-pr receipts [PR] [--repo OWNER/REPO] [--tree SHA] [--limit N] [--json]
      List trusted verification receipts and active pr_verify jobs.
  order-up-pr plan [--base REF] [--tier TIER] [--rev REV] [--repo-dir DIR] [--types-dir DIR] [--json]
      Preview native workspace blast-radius scoping (direct/rdep packages,
      virtual scopes, and selected/skipped stages & phases) against a base ref.
  order-up-pr dead-deps [--base REF] [--rev REV] [--mode fail|warn|off] [--full-sweep] [--repo-dir DIR] [--types-dir DIR] [--json]
      Scan workspace dependency crates for `pub` items left with no non-test
      callers by a scoped diff (or across all internal library crates with --full-sweep).
EOF
  exit 2
}

format_status() {
  local mode=$1
  jq -r --arg mode "$mode" '
    .data.repository.pullRequest as $pr |
    ($pr.commits.nodes | map(.commit)) as $commits |
    ($commits | length) as $commit_count |
    ($commits | map(select(.signature.isValid == true)) | length) as $signed_count |
    (($pr.commits.nodes[-1].commit.statusCheckRollup.contexts.nodes) // []) as $ctxs |
    ($ctxs | map(
      if .__typename == "CheckRun" then
        {
          name: .name,
          status: (.conclusion // .status // "PENDING"),
          url: (.detailsUrl // "")
        }
      else
        {
          name: .context,
          status: (.state // "PENDING"),
          url: (.targetUrl // "")
        }
      end
    )) as $checks |
    ($checks | map(select(.status == "SUCCESS" or .status == "NEUTRAL" or .status == "SKIPPED"))) as $passed |
    ($checks | map(select(.status == "FAILURE" or .status == "ERROR" or .status == "TIMED_OUT" or .status == "CANCELLED" or .status == "ACTION_REQUIRED" or .status == "STARTUP_FAILURE"))) as $failed |
    ($checks | map(select(.status == "PENDING" or .status == "QUEUED" or .status == "IN_PROGRESS" or .status == "EXPECTED" or .status == "WAITING" or .status == "REQUESTED"))) as $pending |
    ($pr.reviewThreads.nodes | map(select(.isResolved == false and .isOutdated == false)) | map({
      id: .id,
      path: (.path // "?"),
      line: (.line // .originalLine // 0),
      author: ((.comments.nodes[-1].author.login) // "unknown"),
      body: (((.comments.nodes[-1].body) // "") | gsub("[\r\n]+"; " ") | .[0:220])
    })) as $threads |
    {
      number: $pr.number,
      title: $pr.title,
      url: $pr.url,
      state: $pr.state,
      isDraft: $pr.isDraft,
      mergeable: $pr.mergeable,
      mergeStateStatus: $pr.mergeStateStatus,
      reviewDecision: ($pr.reviewDecision // "NONE"),
      headRefName: $pr.headRefName,
      baseRefName: $pr.baseRefName,
      headSha: ($pr.headRefOid[0:8]),
      commits: $commit_count,
      signedCommits: $signed_count,
      changedFiles: $pr.changedFiles,
      additions: $pr.additions,
      deletions: $pr.deletions,
      checks: { pass: ($passed | length), fail: ($failed | length), pending: ($pending | length), failing: $failed, inProgress: $pending },
      unresolvedThreads: $threads
    } |
    if $mode == "json" then
      tojson
    elif $mode == "threads-json" then
      (.unresolvedThreads | tojson)
    elif $mode == "threads" then
      if (.unresolvedThreads | length) == 0 then
        "unresolved threads: 0"
      else
        (.unresolvedThreads | map("[\(.id)] \(.path):\(.line) (@\(.author)): \(.body)") | join("\n"))
      end
    else
      [
        "PR #\(.number) [\(.state)\(if .isDraft then " DRAFT" else "" end) | mergeable=\(.mergeable) | mergeState=\(.mergeStateStatus) | review=\(.reviewDecision)] \(.headRefName) -> \(.baseRefName) (\(.headSha))",
        "title: \(.title)",
        "diff: \(.changedFiles) files, +\(.additions)/-\(.deletions) | commits: \(.commits) (\(.signedCommits) signed)",
        "checks: \(.checks.pass) pass, \(.checks.fail) fail, \(.checks.pending) pending"
      ]
      + (.checks.failing | map("  FAIL: \(.name) (\(.status)) \(.url)"))
      + (.checks.inProgress | map("  PEND: \(.name) (\(.status))"))
      + (
          if (.unresolvedThreads | length) == 0 then
            ["unresolved threads: 0"]
          else
            ["unresolved threads: \(.unresolvedThreads | length)"]
            + (.unresolvedThreads | map("  [\(.id)] \(.path):\(.line) (@\(.author)): \(.body)"))
          end
        )
      | join("\n")
    end
  '
}

fetch_pr_json() {
  local pr_arg=$1 repo_arg=$2
  local repo=$repo_arg pr_num=$pr_arg
  if [[ -z $repo ]]; then
    repo=$(gh repo view --json nameWithOwner --jq .nameWithOwner)
  fi
  if [[ -z $pr_num ]]; then
    pr_num=$(gh pr view --repo "$repo" --json number --jq .number)
  fi
  local owner=${repo%%/*}
  local name=${repo#*/}
  # shellcheck disable=SC2016
  local query='
    query($owner: String!, $name: String!, $number: Int!) {
      repository(owner: $owner, name: $name) {
        pullRequest(number: $number) {
          number title url state isDraft mergeable mergeStateStatus reviewDecision
          headRefName baseRefName headRefOid changedFiles additions deletions
          commits(last: 100) {
            nodes {
              commit {
                signature { isValid }
                statusCheckRollup {
                  contexts(first: 100) {
                    nodes {
                      __typename
                      ... on CheckRun { name status conclusion detailsUrl }
                      ... on StatusContext { context state targetUrl }
                    }
                  }
                }
              }
            }
          }
          reviewThreads(first: 100) {
            nodes {
              id isResolved isOutdated path line originalLine
              comments(last: 1) {
                nodes { author { login } body }
              }
            }
          }
        }
      }
    }
  '
  gh api graphql -f query="$query" -f owner="$owner" -f name="$name" -F number="$pr_num"
}

cmd_query() {
  local kind=$1; shift
  local pr_arg="" repo_arg="" json_out=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --repo | -R) [[ $# -ge 2 ]] || usage; repo_arg=$2; shift 2 ;;
      --json) json_out=1; shift ;;
      -h | --help) usage ;;
      -*) usage ;;
      *) [[ -z $pr_arg ]] || usage; pr_arg=$1; shift ;;
    esac
  done
  local mode=$kind
  if [[ $json_out -eq 1 ]]; then
    mode=$([[ $kind == threads ]] && echo "threads-json" || echo "json")
  fi
  fetch_pr_json "$pr_arg" "$repo_arg" | format_status "$mode"
}

cmd_resolve() {
  local tid=${1:-}
  [[ -n $tid && $tid != -* ]] || usage
  # shellcheck disable=SC2016
  local mutation='mutation($id: ID!) { resolveReviewThread(input: {threadId: $id}) { thread { id isResolved } } }'
  gh api graphql -f query="$mutation" -f id="$tid" --jq '"resolved: \(.data.resolveReviewThread.thread.id) (\(.data.resolveReviewThread.thread.isResolved))"'
}

urlencode() {
  jq -nr --arg v "$1" '$v | @uri'
}

resolve_repo_and_pr() {
  local repo_in=$1 pr_in=$2
  RESOLVED_REPO=$repo_in
  RESOLVED_PR=$pr_in
  if [[ -z $RESOLVED_REPO ]]; then
    RESOLVED_REPO=$(gh repo view --json nameWithOwner --jq .nameWithOwner)
  fi
  if [[ -z $RESOLVED_PR ]]; then
    RESOLVED_PR=$(gh pr view --repo "$RESOLVED_REPO" --json number --jq .number)
  fi
  if ! [[ $RESOLVED_PR =~ ^[1-9][0-9]*$ ]]; then
    echo "order-up-pr: PR number must be a positive integer (got '$RESOLVED_PR')" >&2
    exit 2
  fi
}

call_server_json() {
  local method=$1 url=$2 body=${3:-}
  local tmp_out http_code
  tmp_out=$(mktemp)
  local curl_args=(-sS --connect-timeout 2 --max-time 15 -o "$tmp_out" -w '%{http_code}' -X "$method")
  local send_token=0
  if [[ $method == POST ]]; then
    curl_args+=(-H 'content-type: application/json' -H 'x-order-up-local: 1' --data "$body")
    if [[ -n ${ORDER_UP_API_TOKEN:-} ]]; then
      if [[ $ORDER_UP_API_TOKEN == *$'\n'* || $ORDER_UP_API_TOKEN == *$'\r'* ]]; then
        rm -f "$tmp_out"
        echo "order-up-pr: ORDER_UP_API_TOKEN must not contain CR or LF" >&2
        exit 2
      fi
      curl_args+=(-H @-)
      send_token=1
    fi
  fi
  if [[ $send_token -eq 1 ]]; then
    if ! http_code=$(printf 'x-order-up-token: %s\n' "$ORDER_UP_API_TOKEN" | curl "${curl_args[@]}" "$url"); then
      rm -f "$tmp_out"
      echo "order-up-pr: unable to reach order-up-server at ${url}" >&2
      exit 1
    fi
  elif ! http_code=$(curl "${curl_args[@]}" "$url"); then
    rm -f "$tmp_out"
    echo "order-up-pr: unable to reach order-up-server at ${url}" >&2
    exit 1
  fi
  local resp
  resp=$(cat "$tmp_out")
  rm -f "$tmp_out"
  if [[ ! $http_code =~ ^2[0-9][0-9]$ ]]; then
    local err_msg
    err_msg=$(printf '%s' "$resp" | jq -r '.error // empty' 2>/dev/null || true)
    if [[ -n $err_msg ]]; then
      echo "order-up-pr: $err_msg (HTTP $http_code)" >&2
    else
      echo "order-up-pr: server returned HTTP $http_code: $resp" >&2
    fi
    exit 1
  fi
  printf '%s\n' "$resp"
}

cmd_queue() {
  local op=${1:-}
  [[ -n $op ]] || usage
  shift
  local api_base=${ORDER_UP_SERVER_API:-http://127.0.0.1:8741}
  api_base=${api_base%/}

  local pr_arg="" repo_arg="" reason_arg="" after_arg="" after_set=0 json_out=0 all_entries=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --repo | -R) [[ $# -ge 2 ]] || usage; repo_arg=$2; shift 2 ;;
      --reason) [[ $# -ge 2 ]] || usage; reason_arg=$2; shift 2 ;;
      --after) [[ $# -ge 2 ]] || usage; after_arg=$2; after_set=1; shift 2 ;;
      --after=*) after_arg=${1#--after=}; after_set=1; shift ;;
      --all) all_entries=1; shift ;;
      --json) json_out=1; shift ;;
      -h | --help) usage ;;
      -*) usage ;;
      *) [[ -z $pr_arg ]] || usage; pr_arg=$1; shift ;;
    esac
  done

  if [[ $after_set -eq 1 && $op != add ]]; then
    usage
  fi

  case "$op" in
    add)
      if [[ $after_set -eq 1 ]] && ! [[ $after_arg =~ ^[1-9][0-9]*$ ]]; then
        echo "order-up-pr: --after PR number must be a positive integer (got '$after_arg')" >&2
        exit 2
      fi
      resolve_repo_and_pr "$repo_arg" "$pr_arg"
      local payload resp
      if [[ $after_set -eq 1 ]]; then
        payload=$(jq -nc --arg repo "$RESOLVED_REPO" --argjson pr "$RESOLVED_PR" --argjson after_pr "$after_arg" \
          '{action: "land_queue_add", repository: $repo, pr_number: $pr, after_pr: $after_pr}')
      else
        payload=$(jq -nc --arg repo "$RESOLVED_REPO" --argjson pr "$RESOLVED_PR" \
          '{action: "land_queue_add", repository: $repo, pr_number: $pr}')
      fi
      resp=$(call_server_json POST "${api_base}/api/v1/rpc" "$payload")
      if [[ $json_out -eq 1 ]]; then
        printf '%s\n' "$resp"
      else
        printf '%s\n' "$resp" | jq -r '.message // "\(.status): \(.entry.repository)#\(.entry.pr_number)"'
      fi
      ;;
    cancel | remove)
      resolve_repo_and_pr "$repo_arg" "$pr_arg"
      local payload resp
      if [[ -n $reason_arg ]]; then
        payload=$(jq -nc --arg repo "$RESOLVED_REPO" --argjson pr "$RESOLVED_PR" --arg reason "$reason_arg" \
          '{action: "land_queue_remove", repository: $repo, pr_number: $pr, reason: $reason}')
      else
        payload=$(jq -nc --arg repo "$RESOLVED_REPO" --argjson pr "$RESOLVED_PR" \
          '{action: "land_queue_remove", repository: $repo, pr_number: $pr}')
      fi
      resp=$(call_server_json POST "${api_base}/api/v1/rpc" "$payload")
      if [[ $json_out -eq 1 ]]; then
        printf '%s\n' "$resp"
      else
        printf '%s\n' "$resp" | jq -r '.message // "cancelled=\(.cancelled)"'
      fi
      ;;
    show)
      resolve_repo_and_pr "$repo_arg" "$pr_arg"
      local repo_q resp
      repo_q=$(urlencode "$RESOLVED_REPO")
      resp=$(call_server_json GET "${api_base}/api/v1/land-queue?repo=${repo_q}&pr=${RESOLVED_PR}")
      if [[ $json_out -eq 1 ]]; then
        printf '%s\n' "$resp"
      else
        printf '%s\n' "$resp" | jq -r --arg repo "$RESOLVED_REPO" --arg pr "$RESOLVED_PR" '
          if (.entries | length) == 0 then
            "PR #\($pr) (\($repo)): not in land queue"
          else
            .entries[0] |
            [
              "[\(.state)] \(.repository)#\(.pr_number) \(.branch) -> \(.base_branch)\(if .depends_on_pr != null then " (after #\(.depends_on_pr))" else "" end)",
              "head: queued=\(.queued_head[0:8])\(if .rebased_head then " rebased=" + .rebased_head[0:8] else "" end)\(if (.stack_base // "") != "" then " stack_base=" + .stack_base[0:8] else "" end)",
              (if .depends_on_pr != null then "\(if .state == "blocked" then "blocked on" else "after" end): PR #\(.depends_on_pr)" else empty end),
              (if (.reason // "") != "" then "reason: \(.reason)" else empty end),
              (if (.failing_checks // [] | length) > 0 then "failing checks: \(.failing_checks | join(", "))" else empty end),
              (if .failure_card != null then
                .failure_card as $c |
                (($c.tail // "") | sub("\n+$"; "")) as $tail |
                [
                  "failure card:",
                  (if ($c.kind // "") != "" then "  kind: \($c.kind)" else empty end),
                  (if ($c.stage // "") != "" then "  stage: \($c.stage)" else empty end),
                  (if ($c.summary // "") != "" then "  summary: \($c.summary)" else empty end),
                  (if ($c.failed_tests // [] | length) > 0 then "  failed tests: \($c.failed_tests | join(", "))" else empty end),
                  (if (($c.retries // 0) > 0) then "  retries: \($c.retries)" else empty end),
                  (if (($c.base // "") != "" or ($c.head // "") != "") then
                    "  " + ([
                      (if ($c.base // "") != "" then "base: \($c.base)" else empty end),
                      (if ($c.head // "") != "" then "head: \($c.head)" else empty end)
                    ] | join(" "))
                  else empty end),
                  (if ($c.log_path // "") != "" then "  log: \($c.log_path)" else empty end),
                  (if ($c.retry_command // "") != "" then "  retry: \($c.retry_command)" else empty end),
                  (if ($c.requeue_command // "") != "" then "  requeue: \($c.requeue_command)" else empty end),
                  (if ($c.notes // "") != "" then "  notes: \($c.notes)" else empty end),
                  (if $tail != "" then
                    "  tail:\n" + ($tail | split("\n") | map("    " + .) | join("\n"))
                  else empty end)
                ] | join("\n")
              else empty end)
            ] | join("\n")
          end
        '
      fi
      ;;
    list)
      local qs="active_only=true"
      if [[ $all_entries -eq 1 ]]; then
        qs="active_only=false"
      fi
      if [[ -n $repo_arg ]]; then
        local repo_q
        repo_q=$(urlencode "$repo_arg")
        qs="${qs}&repo=${repo_q}"
      fi
      local resp
      resp=$(call_server_json GET "${api_base}/api/v1/land-queue?${qs}")
      if [[ $json_out -eq 1 ]]; then
        printf '%s\n' "$resp"
      else
        printf '%s\n' "$resp" | jq -r '
          if (.entries | length) == 0 then
            "land queue: empty"
          else
            (
              .entries | map(
                "[\(.state)] \(.repository)#\(.pr_number) \(.branch) -> \(.base_branch)"
                + (if .depends_on_pr != null then " (after #\(.depends_on_pr))" else "" end)
                + (if (.reason // "") != "" then " | \(.reason)" else "" end)
              )
            )
            + (
              ((.speculative_lanes // []) | map(select(.state == "verifying" or .state == "passed"))) as $active_lanes |
              if ($active_lanes | length) == 0 then
                []
              else
                ["speculative lanes:"]
                + ($active_lanes | map("  lane #\(.lane_index) [\(.state)] \(.repository)#\(.pr_number) tree=\((.speculative_tree // "")[0:8])"))
              end
            )
            | join("\n")
          end
        '
      fi
      ;;
    *)
      usage
      ;;
  esac
}

cmd_verify() {
  local api_base=${ORDER_UP_SERVER_API:-http://127.0.0.1:8741}
  api_base=${api_base%/}
  local pr_arg="" repo_arg="" json_out=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --repo | -R) [[ $# -ge 2 ]] || usage; repo_arg=$2; shift 2 ;;
      --json) json_out=1; shift ;;
      -h | --help) usage ;;
      -*) usage ;;
      *) [[ -z $pr_arg ]] || usage; pr_arg=$1; shift ;;
    esac
  done
  resolve_repo_and_pr "$repo_arg" "$pr_arg"
  local payload resp
  payload=$(jq -nc --arg repo "$RESOLVED_REPO" --argjson pr "$RESOLVED_PR" \
    '{action: "pr_verify", repository: $repo, pr_number: $pr}')
  resp=$(call_server_json POST "${api_base}/api/v1/rpc" "$payload")
  if [[ $json_out -eq 1 ]]; then
    printf '%s\n' "$resp"
  else
    printf '%s\n' "$resp" | jq -r '.message // "\(.status): \(.repository)#\(.pr_number) (\(.head[0:8]))"'
  fi
}

cmd_receipts() {
  local api_base=${ORDER_UP_SERVER_API:-http://127.0.0.1:8741}
  api_base=${api_base%/}
  local pr_arg="" repo_arg="" tree_arg="" limit_arg="" json_out=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --repo | -R) [[ $# -ge 2 ]] || usage; repo_arg=$2; shift 2 ;;
      --tree) [[ $# -ge 2 ]] || usage; tree_arg=$2; shift 2 ;;
      --limit) [[ $# -ge 2 ]] || usage; limit_arg=$2; shift 2 ;;
      --json) json_out=1; shift ;;
      -h | --help) usage ;;
      -*) usage ;;
      *) [[ -z $pr_arg ]] || usage; pr_arg=$1; shift ;;
    esac
  done
  local qs=""
  if [[ -n $repo_arg ]]; then
    qs+="repo=$(urlencode "$repo_arg")&"
  fi
  if [[ -n $pr_arg ]]; then
    if ! [[ $pr_arg =~ ^[1-9][0-9]*$ ]]; then
      echo "order-up-pr: PR number must be a positive integer (got '$pr_arg')" >&2
      exit 2
    fi
    qs+="pr=${pr_arg}&"
  fi
  if [[ -n $tree_arg ]]; then
    qs+="tree=$(urlencode "$tree_arg")&"
  fi
  if [[ -n $limit_arg ]]; then
    if ! [[ $limit_arg =~ ^[1-9][0-9]*$ ]]; then
      echo "order-up-pr: --limit must be a positive integer (got '$limit_arg')" >&2
      exit 2
    fi
    qs+="limit=${limit_arg}&"
  fi
  qs=${qs%&}
  local url="${api_base}/api/v1/verification-receipts"
  if [[ -n $qs ]]; then
    url="${url}?${qs}"
  fi
  local resp
  resp=$(call_server_json GET "$url")
  if [[ $json_out -eq 1 ]]; then
    printf '%s\n' "$resp"
  else
    printf '%s\n' "$resp" | jq -r '
      (
        if (.in_flight | length) == 0 then
          []
        else
          ["in-flight verifications:"]
          + (.in_flight | map("  [running] \(.repository)#\(.pr_number) \(.branch) head=\((.head // "")[0:8]) log=\(.log_path)"))
        end
      )
      + (
        if (.receipts | length) == 0 then
          ["verification receipts: none"]
        else
          (.receipts | map(
            "#\(.id) [\(.tier)/\(.source)] \(.repository)\(if .pr_number then "#" + (.pr_number | tostring) else "" end) base=\(.base_sha[0:8]) tree=\(.tree_sha[0:8]) stages=\((.passed_stages // []) | join(",")) at=\(.verified_at)"
          ))
        end
      )
      | join("\n")
    '
  fi
}

cmd_plan() {
  local base_arg="" tier_arg="" rev_arg="" repo_dir="" types_dir="" json_out=0
  local has_base=0 has_tier=0 has_rev=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --base) [[ $# -ge 2 ]] || usage; base_arg=$2; has_base=1; shift 2 ;;
      --base=*) base_arg=${1#--base=}; has_base=1; shift ;;
      --tier) [[ $# -ge 2 ]] || usage; tier_arg=$2; has_tier=1; shift 2 ;;
      --tier=*) tier_arg=${1#--tier=}; has_tier=1; shift ;;
      --rev) [[ $# -ge 2 ]] || usage; rev_arg=$2; has_rev=1; shift 2 ;;
      --rev=*) rev_arg=${1#--rev=}; has_rev=1; shift ;;
      --repo-dir | --dir) [[ $# -ge 2 ]] || usage; repo_dir=$2; shift 2 ;;
      --types-dir) [[ $# -ge 2 ]] || usage; types_dir=$2; shift 2 ;;
      --json) json_out=1; shift ;;
      -h | --help) usage ;;
      *) usage ;;
    esac
  done
  if [[ $has_base -eq 1 && ( -z $base_arg || $base_arg == -* ) ]]; then
    echo "order-up-pr plan: invalid --base value '${base_arg}' (must be non-empty and must not start with '-')" >&2
    exit 2
  fi
  if [[ $has_rev -eq 1 && ( -z $rev_arg || $rev_arg == -* ) ]]; then
    echo "order-up-pr plan: invalid --rev value '${rev_arg}' (must be non-empty and must not start with '-')" >&2
    exit 2
  fi
  local verifier_bin=${ORDER_UP_VERIFIER_BIN:-order-up-verifier}
  if [[ -z $types_dir && -n ${ORDER_UP_DEFAULT_TYPES_DIR:-} && -d ${ORDER_UP_DEFAULT_TYPES_DIR:-} ]]; then
    types_dir=$ORDER_UP_DEFAULT_TYPES_DIR
  fi
  local args=(plan)
  if [[ -n $repo_dir ]]; then
    args+=(--repo "$repo_dir")
  fi
  if [[ -n $types_dir ]]; then
    args+=(--types-dir "$types_dir")
  fi
  if [[ $has_base -eq 1 ]]; then
    args+=(--base "$base_arg")
  fi
  if [[ $has_tier -eq 1 ]]; then
    args+=(--tier "$tier_arg")
  fi
  if [[ $has_rev -eq 1 ]]; then
    args+=(--rev "$rev_arg")
  fi
  if [[ $json_out -eq 1 ]]; then
    args+=(--json)
  fi
  exec "$verifier_bin" "${args[@]}"
}

cmd_dead_deps() {
  local base_arg="" rev_arg="" mode_arg="" repo_dir="" types_dir="" full_sweep=0 json_out=0
  local has_base=0 has_rev=0 has_mode=0
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --base) [[ $# -ge 2 ]] || usage; base_arg=$2; has_base=1; shift 2 ;;
      --base=*) base_arg=${1#--base=}; has_base=1; shift ;;
      --rev) [[ $# -ge 2 ]] || usage; rev_arg=$2; has_rev=1; shift 2 ;;
      --rev=*) rev_arg=${1#--rev=}; has_rev=1; shift ;;
      --mode) [[ $# -ge 2 ]] || usage; mode_arg=$2; has_mode=1; shift 2 ;;
      --mode=*) mode_arg=${1#--mode=}; has_mode=1; shift ;;
      --full-sweep) full_sweep=1; shift ;;
      --repo-dir | --dir) [[ $# -ge 2 ]] || usage; repo_dir=$2; shift 2 ;;
      --types-dir) [[ $# -ge 2 ]] || usage; types_dir=$2; shift 2 ;;
      --json) json_out=1; shift ;;
      -h | --help) usage ;;
      *) usage ;;
    esac
  done
  if [[ $has_base -eq 1 && ( -z $base_arg || $base_arg == -* ) ]]; then
    echo "order-up-pr dead-deps: invalid --base value '${base_arg}' (must be non-empty and must not start with '-')" >&2
    exit 2
  fi
  if [[ $has_rev -eq 1 && ( -z $rev_arg || $rev_arg == -* ) ]]; then
    echo "order-up-pr dead-deps: invalid --rev value '${rev_arg}' (must be non-empty and must not start with '-')" >&2
    exit 2
  fi
  if [[ $has_mode -eq 1 && $mode_arg != "off" && $mode_arg != "warn" && $mode_arg != "fail" ]]; then
    echo "order-up-pr dead-deps: invalid --mode value '${mode_arg}' (allowed: off, warn, fail)" >&2
    exit 2
  fi
  local verifier_bin=${ORDER_UP_VERIFIER_BIN:-order-up-verifier}
  if [[ -z $types_dir && -n ${ORDER_UP_DEFAULT_TYPES_DIR:-} && -d ${ORDER_UP_DEFAULT_TYPES_DIR:-} ]]; then
    types_dir=$ORDER_UP_DEFAULT_TYPES_DIR
  fi
  local args=(dead-deps)
  if [[ -n $repo_dir ]]; then
    args+=(--repo "$repo_dir")
  fi
  if [[ -n $types_dir ]]; then
    args+=(--types-dir "$types_dir")
  fi
  if [[ $has_base -eq 1 ]]; then
    args+=(--base "$base_arg")
  fi
  if [[ $has_rev -eq 1 ]]; then
    args+=(--rev "$rev_arg")
  fi
  if [[ $has_mode -eq 1 ]]; then
    args+=(--mode "$mode_arg")
  fi
  if [[ $full_sweep -eq 1 ]]; then
    args+=(--full-sweep)
  fi
  if [[ $json_out -eq 1 ]]; then
    args+=(--json)
  fi
  exec "$verifier_bin" "${args[@]}"
}

sub=${1:-}
[[ -n $sub ]] || usage
shift
case "$sub" in
  status) cmd_query status "$@" ;;
  threads) cmd_query threads "$@" ;;
  resolve) cmd_resolve "$@" ;;
  queue) cmd_queue "$@" ;;
  verify) cmd_verify "$@" ;;
  receipts) cmd_receipts "$@" ;;
  plan) cmd_plan "$@" ;;
  dead-deps) cmd_dead_deps "$@" ;;
  _format) format_status "${1:-status}" ;;
  -h | --help) usage ;;
  *) usage ;;
esac
