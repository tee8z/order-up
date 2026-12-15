usage() {
  cat >&2 <<'EOF'
Usage: order-up-audit-scan [DIR]
  Fast, deterministic security pre-scan for a repository before loading deep
  audit docs. Prints a compact report covering:
    - Potential hardcoded secrets / private keys / tokens (ripgrep)
    - Rust unsafe / unwrap hotspots + cargo-audit / cargo-deny (when present)
    - Cargo workspace omnibus crate concentration advisory (>40% LOC or >50% #[test])
    - NixOS service exposure indicators (0.0.0.0, NOPASSWD, /nix/store secrets)
    - Relevant security-audit focus areas based on detected stack
EOF
  exit 2
}

dir="."
if [[ ${1:-} == -h || ${1:-} == --help ]]; then
  usage
elif [[ $# -ge 1 ]]; then
  dir=$1
fi
if [[ ! -d $dir ]]; then
  echo "order-up-audit-scan: directory not found: $dir" >&2
  exit 2
fi
cd "$dir" || exit 1

echo "=== ORDER-UP AUDIT SCAN: $(pwd) ==="

# 1. Secret / key patterns (bounded to 20 hits; excludes common fixture/lock paths).
secret_pat='(-----BEGIN (RSA |EC |OPENSSH |PGP )?PRIVATE KEY-----|ghp_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{40,}|AKIA[0-9A-Z]{16}|sk-(proj-|live-)?[A-Za-z0-9_-]{24,})'
secret_hits=$(rg -n --no-heading --max-count 3 \
  --glob '!**/target/**' --glob '!**/node_modules/**' --glob '!**/.git/**' \
  --glob '!**/Cargo.lock' --glob '!**/flake.lock' --glob '!**/package-lock.json' \
  --glob '!**/*test*' --glob '!**/tests/**' --glob '!**/fixtures/**' \
  -e "$secret_pat" . 2>/dev/null | head -n 20 || true)
if [[ -z $secret_hits ]]; then
  echo "secrets: 0 hits"
else
  cnt=$(printf '%s\n' "$secret_hits" | wc -l)
  echo "secrets: $cnt hit(s) (capped at 20):"
  printf '%s\n' "$secret_hits" | sed 's/^/  /'
fi

# 2. Rust stack scan.
if [[ -f Cargo.toml ]]; then
  unsafe_cnt=$( (rg -c --glob 'src/**/*.rs' --glob 'crates/*/src/**/*.rs' --glob '!**/tests/**' '\bunsafe[[:space:]]*(\{|fn\b|impl\b)' . 2>/dev/null || true) | awk -F: '{s+=$2} END{print s+0}' )
  unwrap_cnt=$( (rg -c --glob 'src/**/*.rs' --glob 'crates/*/src/**/*.rs' --glob '!**/tests/**' '\.unwrap\(\)' . 2>/dev/null || true) | awk -F: '{s+=$2} END{print s+0}' )
  echo "rust: unsafe_hits=$unsafe_cnt unwrap_hits=$unwrap_cnt"
  if command -v cargo-audit >/dev/null 2>&1 && [[ -f Cargo.lock ]]; then
    if audit_out=$(cargo audit -q --no-fetch 2>&1); then
      echo "cargo-audit: ok (local db)"
    else
      echo "cargo-audit: issues or stale db:"
      printf '%s\n' "$audit_out" | head -n 15 | sed 's/^/  /'
    fi
  fi
  if command -v cargo-deny >/dev/null 2>&1 && [[ -f deny.toml ]]; then
    if deny_out=$(cargo deny --offline check advisories licenses sources 2>&1); then
      echo "cargo-deny: ok"
    else
      echo "cargo-deny: issues:"
      printf '%s\n' "$deny_out" | head -n 15 | sed 's/^/  /'
    fi
  fi

  # 2b. Advisory Cargo workspace omnibus crate concentration check (non-blocking).
  # Supports hybrid root [package]+[workspace], respects [workspace].members and
  # [workspace].exclude, and assigns each .rs file to its deepest Cargo.toml dir
  # so nested/excluded crates are never double-counted.
  if rg -q '^[[:space:]]*\[workspace\]([[:space:]]*(#.*)?)?$' Cargo.toml 2>/dev/null; then
    manifest_records=""
    while IFS= read -r manifest; do
      [[ -z $manifest ]] && continue
      norm_m=${manifest#./}
      if [[ $norm_m == "Cargo.toml" ]]; then
        mdir="."
      else
        mdir=${norm_m%/Cargo.toml}
      fi
      has_pkg=0
      has_ws=0
      if rg -q '^[[:space:]]*\[package\]([[:space:]]*(#.*)?)?$' "$manifest" 2>/dev/null; then
        has_pkg=1
      fi
      if rg -q '^[[:space:]]*\[workspace\]([[:space:]]*(#.*)?)?$' "$manifest" 2>/dev/null; then
        has_ws=1
      fi
      cname=""
      if (( has_pkg == 1 )); then
        cname=$(awk '
          BEGIN { sq = sprintf("%c", 39) }
          /^[[:space:]]*\[/ { in_pkg = ($0 ~ /^[[:space:]]*\[package\][[:space:]]*(#.*)?$/) }
          in_pkg && /^[[:space:]]*name[[:space:]]*=/ {
            line = $0
            sub(/^[^=]*=[[:space:]]*/, "", line)
            q = substr(line, 1, 1)
            if (q == "\"" || q == sq) {
              line = substr(line, 2)
              idx = index(line, q)
              if (idx > 1) {
                print substr(line, 1, idx - 1)
                exit
              }
            }
          }
        ' "$manifest")
      fi
      [[ -z $cname ]] && cname=${mdir##*/}
      manifest_records+="${mdir}"$'\t'"${has_pkg}"$'\t'"${has_ws}"$'\t'"${cname}"$'\n'
    done < <( (rg --files --glob '**/Cargo.toml' --glob 'Cargo.toml' \
      --glob '!**/target/**' --glob '!**/.git/**' --glob '!**/.worktrees/**' \
      --glob '!**/node_modules/**' --glob '!**/fixtures/**' . 2>/dev/null || true) | sort -u )

    loc_lines=$(rg --with-filename -c '' --glob '*.rs' \
      --glob '!**/target/**' --glob '!**/.git/**' --glob '!**/.worktrees/**' \
      --glob '!**/node_modules/**' --glob '!**/fixtures/**' . 2>/dev/null || true)
    test_lines=$(rg --with-filename -c '#[[:space:]]*\[[[:space:]]*([A-Za-z0-9_]+::)*test\b' --glob '*.rs' \
      --glob '!**/target/**' --glob '!**/.git/**' --glob '!**/.worktrees/**' \
      --glob '!**/node_modules/**' --glob '!**/fixtures/**' . 2>/dev/null || true)

    crate_names=()
    crate_paths=()
    crate_locs=()
    crate_tests=()
    ws_total_loc=0
    ws_total_tests=0

    while IFS=$'\t' read -r cpath cname cloc ctests; do
      [[ -z $cpath ]] && continue
      crate_paths+=("$cpath")
      crate_names+=("$cname")
      crate_locs+=("$cloc")
      crate_tests+=("$ctests")
      ws_total_loc=$((ws_total_loc + cloc))
      ws_total_tests=$((ws_total_tests + ctests))
    done < <(awk '
      function strip_comment(s,    i, ch, in_dq, in_sq, out) {
        in_dq = 0; in_sq = 0; out = ""
        for (i = 1; i <= length(s); i++) {
          ch = substr(s, i, 1)
          if (ch == "\"" && !in_sq) in_dq = !in_dq
          else if (ch == sq && !in_dq) in_sq = !in_sq
          else if (ch == "#" && !in_dq && !in_sq) break
          out = out ch
        }
        return out
      }
      function norm_pat(p) {
        while (substr(p, 1, 2) == "./") p = substr(p, 3)
        while (length(p) > 1 && substr(p, length(p), 1) == "/") p = substr(p, 1, length(p) - 1)
        if (p == "" || p == ".") return "."
        return p
      }
      function glob_to_re(pat,    i, n, ch, nxt, out) {
        pat = norm_pat(pat)
        n = length(pat)
        out = ""
        for (i = 1; i <= n; i++) {
          ch = substr(pat, i, 1)
          if (ch == "*") {
            if (i < n && substr(pat, i + 1, 1) == "*") {
              if (i + 2 <= n && substr(pat, i + 2, 1) == "/") {
                out = out "(.*/)?"
                i += 2
              } else {
                out = out ".*"
                i += 1
              }
            } else {
              out = out "[^/]*"
            }
          } else if (ch == "?") {
            out = out "[^/]"
          } else if (index(".+^$()|[]{}\\", ch) > 0) {
            out = out "\\" ch
          } else {
            out = out ch
          }
        }
        return out
      }
      function parse_quoted_items(seg, arr, count_key,    i, n, ch, q, buf) {
        n = length(seg)
        i = 1
        while (i <= n) {
          ch = substr(seg, i, 1)
          if (ch == "\"" || ch == sq) {
            q = ch
            i++
            buf = ""
            while (i <= n && substr(seg, i, 1) != q) {
              buf = buf substr(seg, i, 1)
              i++
            }
            if (buf != "") {
              arr[++counts[count_key]] = norm_pat(buf)
            }
          }
          i++
        }
      }
      function is_excluded(path,    i, re) {
        path = norm_pat(path)
        for (i = 1; i <= counts["exclude"]; i++) {
          re = exclude_re[i]
          if (path ~ ("^" re "$") || path ~ ("^" re "/")) return 1
        }
        return 0
      }
      function matches_members(dir,    i, re) {
        dir = norm_pat(dir)
        for (i = 1; i <= counts["members"]; i++) {
          re = member_re[i]
          if (dir ~ ("^" re "$")) return 1
        }
        return 0
      }
      function owner_dir(file_path,    d, pos) {
        file_path = norm_pat(file_path)
        if (is_excluded(file_path)) return ""
        d = file_path
        if (match(d, /\/[^\/]+$/)) {
          d = substr(d, 1, RSTART - 1)
        } else {
          d = "."
        }
        while (1) {
          if (d in all_manifests) return d
          if (d == ".") return ""
          if (match(d, /\/[^\/]+$/)) {
            d = substr(d, 1, RSTART - 1)
          } else {
            d = "."
          }
        }
      }
      BEGIN {
        sq = sprintf("%c", 39)
        section = 0
        in_ws = 0
        col_key = ""
        counts["members"] = 0
        counts["exclude"] = 0
      }
      $0 == "===SECTION_MANIFESTS===" {
        for (i = 1; i <= counts["members"]; i++) member_re[i] = glob_to_re(members[i])
        for (i = 1; i <= counts["exclude"]; i++) exclude_re[i] = glob_to_re(excludes[i])
        section = 1
        next
      }
      $0 == "===SECTION_LOC===" { section = 2; next }
      $0 == "===SECTION_TESTS===" { section = 3; next }
      section == 0 {
        if ($0 ~ /^[[:space:]]*\[/) {
          in_ws = ($0 ~ /^[[:space:]]*\[workspace\][[:space:]]*(#.*)?$/)
          col_key = ""
          next
        }
        if (!in_ws) next
        clean = strip_comment($0)
        if (col_key == "") {
          if (clean ~ /^[[:space:]]*members[[:space:]]*=[[:space:]]*\[/) {
            col_key = "members"
            sub(/^[^[]*\[/, "", clean)
          } else if (clean ~ /^[[:space:]]*exclude[[:space:]]*=[[:space:]]*\[/) {
            col_key = "exclude"
            sub(/^[^[]*\[/, "", clean)
          } else {
            next
          }
        }
        if (col_key != "") {
          done = 0
          end_idx = index(clean, "]")
          if (end_idx > 0) {
            seg = substr(clean, 1, end_idx - 1)
            done = 1
          } else {
            seg = clean
          }
          if (col_key == "members") parse_quoted_items(seg, members, "members")
          else parse_quoted_items(seg, excludes, "exclude")
          if (done) col_key = ""
        }
        next
      }
      section == 1 {
        if ($0 == "") next
        split($0, f, "\t")
        mdir = norm_pat(f[1])
        has_pkg = f[2] + 0
        has_ws = f[3] + 0
        cname = f[4]
        all_manifests[mdir] = 1
        if (has_pkg != 1) next
        if (mdir == ".") {
          if (!is_excluded(".")) {
            is_member["."] = 1
            member_name["."] = cname
            member_order[++n_members] = "."
          }
        } else {
          if (has_ws == 1) next
          if (is_excluded(mdir)) next
          if (counts["members"] > 0 && !matches_members(mdir)) next
          is_member[mdir] = 1
          member_name[mdir] = cname
          member_order[++n_members] = mdir
        }
        next
      }
      section == 2 || section == 3 {
        if ($0 == "") next
        if (!match($0, /:([0-9]+)$/)) next
        cnt = substr($0, RSTART + 1) + 0
        fpath = substr($0, 1, RSTART - 1)
        own = owner_dir(fpath)
        if (own != "" && (own in is_member)) {
          if (section == 2) loc_sum[own] += cnt
          else test_sum[own] += cnt
        }
        next
      }
      END {
        for (i = 1; i <= n_members; i++) {
          d = member_order[i]
          printf "%s\t%s\t%d\t%d\n", d, member_name[d], loc_sum[d] + 0, test_sum[d] + 0
        }
      }
    ' Cargo.toml - <<EOF
===SECTION_MANIFESTS===
${manifest_records}===SECTION_LOC===
${loc_lines}
===SECTION_TESTS===
${test_lines}
EOF
    )

    if (( ${#crate_names[@]} >= 2 )) && (( ws_total_loc > 0 )); then
      omnibus_warnings=()
      max_loc_crate=0
      max_tests_crate=0
      for i in "${!crate_names[@]}"; do
        cloc=${crate_locs[$i]}
        ctests=${crate_tests[$i]}
        (( cloc > max_loc_crate )) && max_loc_crate=$cloc
        (( ctests > max_tests_crate )) && max_tests_crate=$ctests

        reasons=()
        if (( cloc * 100 > ws_total_loc * 40 )); then
          reasons+=(">40% LOC")
        fi
        if (( ws_total_tests > 0 && ctests * 100 > ws_total_tests * 50 )); then
          reasons+=(">50% #[test]")
        fi
        if (( ${#reasons[@]} > 0 )); then
          loc_pct=$(awk -v c="$cloc" -v t="$ws_total_loc" 'BEGIN { printf "%.1f", (c * 100.0) / t }')
          if (( ws_total_tests > 0 )); then
            test_pct=$(awk -v c="$ctests" -v t="$ws_total_tests" 'BEGIN { printf "%.1f", (c * 100.0) / t }')
          else
            test_pct="0.0"
          fi
          reason_str=$(IFS=", "; printf '%s' "${reasons[*]}")
          omnibus_warnings+=("WARNING: ${crate_names[$i]} (${crate_paths[$i]}): ${cloc} LOC (${loc_pct}% of ${ws_total_loc}), ${ctests} #[test] (${test_pct}% of ${ws_total_tests}) [${reason_str}]")
        fi
      done

      if (( ${#omnibus_warnings[@]} == 0 )); then
        max_loc_pct=$(awk -v c="$max_loc_crate" -v t="$ws_total_loc" 'BEGIN { printf "%.1f", (c * 100.0) / t }')
        if (( ws_total_tests > 0 )); then
          max_test_pct=$(awk -v c="$max_tests_crate" -v t="$ws_total_tests" 'BEGIN { printf "%.1f", (c * 100.0) / t }')
        else
          max_test_pct="0.0"
        fi
        echo "omnibus-crates: ok (${#crate_names[@]} workspace crates; max LOC ${max_loc_pct}%, max #[test] ${max_test_pct}%)"
      else
        echo "omnibus-crates: ADVISORY ${#omnibus_warnings[@]} crate(s) exceed concentration thresholds (>40% LOC or >50% #[test]):"
        for w in "${omnibus_warnings[@]}"; do
          echo "  $w"
        done
        echo "  HINT: Split independent domains into focused workspace crates or add [scope.virtual.<name>] entries in .order-up.toml so PR verification stays scoped."
      fi
    fi
  fi
fi

# 3. NixOS exposure indicators.
shopt -s nullglob
nix_top=(*.nix)
shopt -u nullglob
if (( ${#nix_top[@]} > 0 )) || [[ -d nix ]]; then
  nix_hits=$(rg -n --no-heading --max-count 3 \
    --glob '*.nix' --glob '!**/tests/**' \
    -e '(0\.0\.0\.0|NOPASSWD|allowedTCPPorts)' . 2>/dev/null | head -n 20 || true)
  if [[ -z $nix_hits ]]; then
    echo "nix-exposure: 0 hits"
  else
    cnt=$(printf '%s\n' "$nix_hits" | wc -l)
    echo "nix-exposure: $cnt line(s) (review):"
    printf '%s\n' "$nix_hits" | sed 's/^/  /'
  fi
fi

# 4. Suggest focused audit guides instead of loading the whole 313 KB corpus.
guides=()
if rg -q --glob '!**/target/**' --glob '!**/node_modules/**' --glob '!**/.git/**' --glob '!**/.worktrees/**' -e 'axum|actix|rocket|hyper|Authorization|Bearer|Cookie|oauth|jwt' . 2>/dev/null; then
  guides+=("WEB-PROTOCOL-AND-AUTH.md")
fi
if [[ -f Cargo.toml ]] && [[ ${unsafe_cnt:-0} -gt 0 ]]; then
  guides+=("MEMORY-SAFETY-AND-BINARY.md")
fi
if rg -q --glob '!**/target/**' --glob '!**/node_modules/**' --glob '!**/.git/**' --glob '!**/.worktrees/**' -e 'prompt|llm|openai|anthropic|mcp|tool_call' . 2>/dev/null; then
  guides+=("AI-AND-LLM.md")
fi
if [[ ${#guides[@]} -eq 0 ]]; then
  echo "suggested-guides: HUNTING.md (targeted only)"
else
  echo "suggested-guides: ${guides[*]}"
fi
