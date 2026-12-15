usage() {
  cat >&2 <<'EOF'
Usage:
  order-up-tests show TEST_OR_GLOB [--repo OWNER/REPO] [--days N] [--json]
      Check health_status (healthy | flaky | broken | unknown) for an exact
      test name or wildcard glob (* / ?). Exits 0 on valid queries so agents
      can inspect health_status reliably before changing code.
  order-up-tests list [--flaky | --broken | --status STATUS] [--repo OWNER/REPO] [--days N] [--json]
      List tracked test health entries for a repository (or all repositories).
EOF
  exit 2
}

detect_repo() {
  local remote
  remote=$(git remote get-url origin 2>/dev/null || true)
  if [[ -z $remote ]]; then
    return 0
  fi
  remote=${remote%.git}
  if [[ $remote =~ github\.com[:/]([^/]+/[^/]+)$ ]]; then
    printf '%s\n' "${BASH_REMATCH[1]}"
  fi
}

urlencode() {
  jq -rn --arg v "$1" '$v | @uri'
}

fallback_local_history() {
  local repo=$1 query=$2 status_filter=$3 days=$4
  local hist_dir="${HOME}/.local/state/lab-build/history"
  if [[ ! -d $hist_dir ]]; then
    jq -n --arg repo "$repo" --arg query "$query" --argjson days "$days" '
      {
        window_days: $days,
        repository: (if $repo == "" then null else $repo end),
        query: (if $query == "" then null else $query end),
        counts: { healthy: 0, flaky: 0, broken: 0, unknown: 0 },
        tests: []
      }
    '
    return 0
  fi

  local files=()
  while IFS= read -r f; do
    [[ -n $f ]] && files+=("$f")
  done < <(find "$hist_dir" -maxdepth 1 -type f -name '*.jsonl' 2>/dev/null | sort | tail -n "$days")

  if [[ ${#files[@]} -eq 0 ]]; then
    jq -n --arg repo "$repo" --arg query "$query" --argjson days "$days" '
      {
        window_days: $days,
        repository: (if $repo == "" then null else $repo end),
        query: (if $query == "" then null else $query end),
        counts: { healthy: 0, flaky: 0, broken: 0, unknown: 0 },
        tests: []
      }
    '
    return 0
  fi

  jq -s -n \
    --arg repo "$repo" \
    --arg query "$query" \
    --arg status "$status_filter" \
    --argjson days "$days" \
    --slurpfile lines <(cat "${files[@]}" 2>/dev/null | jq -R -c 'fromjson? | select(type == "object")' 2>/dev/null || true) '
    def glob_re($pat):
      "^" + (
        $pat | split("") | map(
          if . == "*" then ".*"
          elif . == "?" then "."
          elif (. | test("[\\\\.^$+()|\\[\\]{}]")) then "\\" + .
          else . end
        ) | join("")
      ) + "$";
    def match_q($pat; $name):
      if $pat == "" then true
      elif ($pat | contains("*") or contains("?")) then ($name | test(glob_re($pat)))
      else $name == $pat end;

    (now - ($days * 86400)) as $cutoff |
    ($lines | map(select(.owner != null and (.project != null or .branch != null)))
      | reduce .[] as $e ({};
          .[$e.owner] = {
            project: ($e.project // .[$e.owner].project),
            branch: ($e.branch // .[$e.owner].branch)
          }
        )) as $meta |
    [ $lines[]
      | select(.event == "finished")
      | select((.at | type) == "number" and .at >= $cutoff)
      | (.project // $meta[.owner].project // "") as $p
      | (.branch // $meta[.owner].branch // "") as $b
      | .at as $at
      | select($p != "")
      | select($repo == "" or ($p | ascii_downcase) == ($repo | ascii_downcase))
      | (
          ((.hung_tests // []) | map({ repository: $p, test_name: ., outcome: "hung", branch: $b, at: $at }))
          + (if (.exit // 1) != 0 then ((.failed_tests // []) | map({ repository: $p, test_name: ., outcome: "fail", branch: $b, at: $at })) else [] end)
        )[]
      | select(match_q($query; .test_name))
    ]
    | group_by([(.repository | ascii_downcase), .test_name])
    | map(
        (map(select(.outcome == "fail")) | length) as $fails |
        (map(select(.outcome == "hung")) | length) as $hungs |
        (map(.branch | select(. != "")) | unique | length) as $branches |
        (if (($fails + $hungs) >= 2 and $branches >= 2) or (($fails + $hungs) >= 3) then "broken" else "unknown" end) as $hs |
        (max_by(.at)) as $last |
        {
          repository: $last.repository,
          test_name: $last.test_name,
          health_status: $hs,
          pass_count: 0,
          fail_count: $fails,
          flake_count: 0,
          hung_count: $hungs,
          distinct_heads_failed: $branches,
          last_outcome: $last.outcome,
          last_observed: ($last.at | floor | todateiso8601),
          last_head: null,
          last_url: null,
          open_flake_issue: null
        }
      )
    | map(select($status == "" or .health_status == $status))
    | {
        window_days: $days,
        repository: (if $repo == "" then null else $repo end),
        query: (if $query == "" then null else $query end),
        counts: {
          healthy: (map(select(.health_status == "healthy")) | length),
          flaky: (map(select(.health_status == "flaky")) | length),
          broken: (map(select(.health_status == "broken")) | length),
          unknown: (map(select(.health_status == "unknown")) | length)
        },
        tests: .
      }
  '
}

fetch_report() {
  local repo=$1 query=$2 status_filter=$3 days=$4
  local api_base="${ORDER_UP_SERVER_API:-http://127.0.0.1:8741}"
  local qs
  qs="days=$(urlencode "$days")"
  if [[ -n $repo ]]; then
    qs="${qs}&repo=$(urlencode "$repo")"
  fi
  if [[ -n $query ]]; then
    qs="${qs}&test=$(urlencode "$query")"
  fi
  if [[ -n $status_filter ]]; then
    qs="${qs}&status=$(urlencode "$status_filter")"
  fi

  local raw="" http_code="" body=""
  if raw=$(curl -sS --max-time 2 -w '\n%{http_code}' "${api_base%/}/api/v1/tests?${qs}" 2>/dev/null); then
    http_code=${raw##*$'\n'}
    body=${raw%$'\n'*}
    if [[ $http_code =~ ^2[0-9][0-9]$ ]]; then
      printf '%s\n' "$body"
      return 0
    fi
    echo "order-up-tests: server returned HTTP ${http_code}: ${body}" >&2
    exit 1
  fi
  fallback_local_history "$repo" "$query" "$status_filter" "$days"
}

render_report() {
  local mode=$1 json_out=$2 query=$3
  if [[ $json_out -eq 1 ]]; then
    if [[ $mode == show ]]; then
      jq --arg q "$query" '
        if (.tests | length) == 0 then
          . + { match: { test_name: $q, health_status: "unknown", pass_count: 0, fail_count: 0, flake_count: 0, hung_count: 0 } }
        elif (.tests | length) == 1 then
          . + { match: .tests[0] }
        else
          .
        end
      '
    else
      jq '.'
    fi
    return 0
  fi

  jq -r --arg mode "$mode" --arg q "$query" '
    if (.tests | length) == 0 then
      if $mode == "show" then
        "unknown: \($q) (no recorded failures or flakes in last \(.window_days)d)"
      else
        "no tracked test health records in last \(.window_days)d"
      end
    else
      ["tests (\(.window_days)d): \(.counts.flaky) flaky, \(.counts.broken) broken, \(.counts.healthy) healthy, \(.counts.unknown) unknown"]
      + (.tests | map(
          "  [\(.health_status | ascii_upcase)] \(.repository) :: \(.test_name) (flake=\(.flake_count) fail=\(.fail_count) hung=\(.hung_count) pass=\(.pass_count)"
          + (if .open_flake_issue != null then " issue=\(.open_flake_issue)" else "" end)
          + ")"
        ))
      | join("\n")
    end
  '
}

sub=${1:-}
[[ -n $sub ]] || usage
shift

repo=""
query=""
status_filter=""
days=14
json_out=0

case "$sub" in
  show)
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --repo | -R) [[ $# -ge 2 ]] || usage; repo=$2; shift 2 ;;
        --days) [[ $# -ge 2 ]] || usage; days=$2; shift 2 ;;
        --json) json_out=1; shift ;;
        -h | --help) usage ;;
        -*) usage ;;
        *) [[ -z $query ]] || usage; query=$1; shift ;;
      esac
    done
    [[ -n $query ]] || usage
    if [[ -z $repo ]]; then
      repo=$(detect_repo)
    fi
    ;;
  list)
    while [[ $# -gt 0 ]]; do
      case "$1" in
        --repo | -R) [[ $# -ge 2 ]] || usage; repo=$2; shift 2 ;;
        --days) [[ $# -ge 2 ]] || usage; days=$2; shift 2 ;;
        --flaky) status_filter="flaky"; shift ;;
        --broken) status_filter="broken"; shift ;;
        --status) [[ $# -ge 2 ]] || usage; status_filter=$2; shift 2 ;;
        --json) json_out=1; shift ;;
        -h | --help) usage ;;
        *) usage ;;
      esac
    done
    ;;
  -h | --help) usage ;;
  *) usage ;;
esac

if ! [[ $days =~ ^[1-9][0-9]*$ ]] || [[ $days -lt 1 || $days -gt 90 ]]; then
  echo "order-up-tests: --days must be a positive integer between 1 and 90 (no leading zeros)" >&2
  exit 2
fi
if [[ -n $status_filter ]]; then
  case "$status_filter" in
    healthy | flaky | broken | unknown) ;;
    *)
      echo "order-up-tests: --status must be one of healthy, flaky, broken, or unknown" >&2
      exit 2
      ;;
  esac
fi

fetch_report "$repo" "$query" "$status_filter" "$days" | render_report "$sub" "$json_out" "$query"
