usage() {
  cat >&2 <<'EOF'
Usage: order-up-doc-check [--max-words N] [FILE...]
  Checks Markdown files for mechanical documentation issues without loading a
  full documentation skill:
    - Unlabeled or unclosed fenced code blocks
    - Broken relative local file links (`[text](path)` -> target exists)
    - Unsupported Mermaid diagram declarations
    - Prose sentences exceeding --max-words (default: 30; set 25 for strict STE)
  With no FILE arguments, checks tracked *.md files in the current git repo.
EOF
  exit 2
}

max_words=30
files=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --max-words) [[ $# -ge 2 ]] || usage; max_words=$2; shift 2 ;;
    -h | --help) usage ;;
    -*) usage ;;
    *) files+=("$1"); shift ;;
  esac
done

if [[ ${#files[@]} -eq 0 ]]; then
  while IFS= read -r f; do
    [[ -n $f ]] && files+=("$f")
  done < <(git ls-files '*.md' 2>/dev/null || find . -maxdepth 3 -name '*.md' -not -path '*/.git/*')
fi

if [[ ${#files[@]} -eq 0 ]]; then
  echo "OK: 0 markdown files"
  exit 0
fi

issues=0
checked=0

for f in "${files[@]}"; do
  if [[ ! -r $f ]]; then
    echo "$f:1: unreadable file"
    issues=$((issues + 1))
    continue
  fi
  checked=$((checked + 1))
  dir=$(dirname "$f")

  # 1. Fence labeling, balanced fences, Mermaid diagram type, and long prose sentences.
  out=$(awk -v file="$f" -v maxw="$max_words" '
    BEGIN { in_fence = 0; fence_char = ""; fence_len = 0; fence_line = 0; in_mermaid = 0; mermaid_seen = 0; bad = 0 }
    {
      line = $0
      sub(/\r$/, "", line)
      if (!in_fence && match(line, /^[[:space:]]*(`{3,}|~{3,})/)) {
        m = substr(line, RSTART, RLENGTH)
        gsub(/^[[:space:]]+/, "", m)
        fence_char = substr(m, 1, 1)
        fence_len = length(m)
        info = substr(line, RSTART + RLENGTH)
        gsub(/^[[:space:]]+|[[:space:]]+$/, "", info)
        in_fence = 1
        fence_line = NR
        if (info == "") {
          printf "%s:%d: unlabeled code fence (add language tag such as text/sh/rust)\n", file, NR
          bad++
        }
        if (info == "mermaid") {
          in_mermaid = 1
          mermaid_seen = 0
        }
        next
      }
      if (in_fence) {
        if (match(line, /^[[:space:]]*(`{3,}|~{3,})[[:space:]]*$/)) {
          m = substr(line, RSTART, RLENGTH)
          gsub(/[[:space:]]/, "", m)
          if (substr(m, 1, 1) == fence_char && length(m) >= fence_len) {
            in_fence = 0
            in_mermaid = 0
            next
          }
        }
        if (in_mermaid && !mermaid_seen && line ~ /[^[:space:]]/ && line !~ /^[[:space:]]*%%/) {
          mermaid_seen = 1
          if (line !~ /^[[:space:]]*(flowchart|graph|sequenceDiagram|stateDiagram(-v2)?|classDiagram|erDiagram|xychart-beta)([[:space:]]|$)/) {
            printf "%s:%d: unsupported Mermaid diagram type: %s\n", file, NR, line
            bad++
          }
        }
        next
      }
      # Skip headings, tables, blockquotes, lists, HTML, blank lines, YAML frontmatter markers.
      if (line ~ /^[[:space:]]*($|#|[-*+][[:space:]]|[0-9]+\.[[:space:]]|\||>|<|---)/) next
      # Split rough sentences by ". " / "? " / "! " after stripping inline links/code.
      prose = line
      gsub(/`[^`]*`/, "CODE", prose)
      gsub(/\[[^\]]*\]\([^)]*\)/, "LINK", prose)
      n = split(prose, sents, /[.!?][[:space:]]+/)
      for (i = 1; i <= n; i++) {
        w = split(sents[i], words, /[[:space:]]+/)
        if (w > maxw) {
          printf "%s:%d: sentence has %d words (limit %d)\n", file, NR, w, maxw
          bad++
        }
      }
    }
    END {
      if (in_fence) {
        printf "%s:%d: unclosed code fence\n", file, fence_line
        bad++
      }
      exit (bad > 0 ? 1 : 0)
    }
  ' "$f") || {
    printf '%s\n' "$out"
    issues=$((issues + 1))
  }

  # 2. Broken relative local links outside fenced code blocks.
  links=$(awk '
    /^[[:space:]]*(`{3,}|~{3,})/ { in_fence = !in_fence; next }
    in_fence { next }
    {
      s = $0
      gsub(/`[^`]*`/, "", s)
      while (match(s, /\]\([^)[:space:]]+\)/)) {
        raw = substr(s, RSTART + 2, RLENGTH - 3)
        print NR "\t" raw
        s = substr(s, RSTART + RLENGTH)
      }
    }
  ' "$f")
  while IFS=$'\t' read -r lno target; do
    [[ -n ${target:-} ]] || continue
    case "$target" in
      http://* | https://* | mailto:* | file://* | conversation://* | \#* | data:*) continue ;;
    esac
    path_only=${target%%#*}
    path_only=${path_only%%\?*}
    [[ -n $path_only ]] || continue
    if [[ $path_only == /* ]]; then
      resolved=$path_only
    else
      resolved="$dir/$path_only"
    fi
    if [[ ! -e $resolved ]]; then
      echo "$f:$lno: broken relative link -> $target"
      issues=$((issues + 1))
    fi
  done <<<"$links"
done

if [[ $issues -gt 0 ]]; then
  exit 1
fi
echo "OK: $checked markdown file(s) clean (max_words=$max_words)"
