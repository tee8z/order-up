#!/usr/bin/env bash
# Sign order up's isolated coding account (order-up-cook) in to any configured
# provider, through the same launcher, sandbox and model proxy that sessions use.
#
#   order-up-cook-login <provider>   # sign in or store a key for <provider>
#   order-up-cook-login status       # one model turn per configured provider
#
# Run it on the builder as the operator, in an interactive terminal.
# Credentials never go into Git, Nix, Lific or command arguments.
set -euo pipefail

# `manifest` is injected by order-up-cook-login.nix.
: "${manifest:?manifest path must be set by order-up-cook-login.nix}"
coder_home=/var/lib/order-up-cook/home
probe="Reply with exactly the word OK and nothing else."

die() { printf '\norder-up-cook-login: %s\n' "$*" >&2; exit 1; }
say() { printf '\n== %s\n' "$*"; }

# The launcher refuses a session checkout outside the kitchen's work tree, so
# never inherit one from a Paseo terminal.
launch() { local provider=$1; shift; env -u PASEO_AGENT_CWD "order-up-cook-$provider" "$@"; }

provider_names() { jq -r 'keys[]' "$manifest"; }
provider_has() { jq -e --arg p "$1" 'has($p)' "$manifest" >/dev/null; }
provider_field() { jq -r --arg p "$1" --arg f "$2" '.[$p][$f] // ""' "$manifest"; }

usage() {
  local names
  names=$(provider_names | paste -sd'|' -)
  echo "Usage: order-up-cook-login ${names}|status" >&2
  exit 2
}

preflight() {
  [ "$(id -un)" != root ] || die "run as the operator account, not root"
  getent passwd order-up-cook >/dev/null || die "no order-up-cook account here; apply the builder generation first"
  local name
  while IFS= read -r name; do
    if ! command -v "order-up-cook-$name" >/dev/null; then
      die "launcher order-up-cook-$name is missing; apply the builder generation first"
    fi
  done < <(provider_names)
  systemctl is-active --quiet squid || die "the model proxy is down: systemctl status squid"
}

need_terminal() { [ -t 0 ] && [ -t 1 ] || die "needs an interactive terminal; use ssh -t"; }

# A model turn through the real path: launcher, sandbox, proxy, stored credentials.
model_turn() {
  local provider=$1 adapter probe_model answer errors status=0
  adapter=$(provider_field "$provider" adapter)
  probe_model=$(provider_field "$provider" probeModel)
  errors=$(mktemp)
  case $adapter in
    codex)
      answer=$(timeout 180 env -u PASEO_AGENT_CWD "order-up-cook-$provider" exec --skip-git-repo-check "$probe" 2>"$errors" </dev/null) || status=$?
      ;;
    claude)
      answer=$(timeout 180 env -u PASEO_AGENT_CWD "order-up-cook-$provider" -p "$probe" 2>"$errors" </dev/null) || status=$?
      ;;
    antigravity)
      answer=$(timeout 180 env -u PASEO_AGENT_CWD "order-up-cook-$provider" -p "$probe" 2>"$errors" </dev/null) || status=$?
      ;;
    opencode)
      local client_bin
      client_bin=$(provider_field "$provider" clientBin)
      [ -n "$client_bin" ] || client_bin=opencode
      # Run the helper server under a PTY via Rust order-up-verifier so closing the
      # master / sending Ctrl-C relays SIGINT through setuid sudo cleanly.
      answer=$(order-up-verifier opencode-probe "$provider" "$client_bin" "$probe_model" "$probe" 2>"$errors") || status=$?
      ;;
    gemini)
      answer=$(timeout 180 env -u PASEO_AGENT_CWD "order-up-cook-$provider" -p "$probe" 2>"$errors" </dev/null) || status=$?
      ;;
    grok)
      answer=$(timeout 180 env -u PASEO_AGENT_CWD "order-up-cook-$provider" -p "$probe" --output-format plain 2>"$errors" </dev/null) || status=$?
      ;;
    *)
      rm -f "$errors"
      die "unsupported adapter '$adapter' for provider '$provider'"
      ;;
  esac
  local compact=${answer//[$'\t\r\n ']/}
  if [ "$status" = 0 ] && [[ ${compact%.} == OK ]]; then
    rm -f "$errors"
    echo "$provider: a model turn through the proxy answered OK."
    return 0
  fi
  answer=$(tr '\n' ' ' <<<"$answer" | cut -c1-200)
  echo "$provider: the model turn failed (exit $status). Answer: ${answer:-<none>}"
  [ -s "$errors" ] && { echo "  Last errors:"; tail -n 8 "$errors" | sed 's/^/    /'; }
  rm -f "$errors"
  return 1
}

# `codex login status` exits 1 when signed out; never let that end the script.
codex_status() { local p=$1 s; s=$(launch "$p" login status 2>&1) || true; tail -n 1 <<<"$s"; }
codex_signed_in() {
  local p=$1 s
  s=$(launch "$p" login status 2>&1) || return 1
  [[ $s != *"Not logged in"* ]]
}

login_codex() {
  local provider=$1
  need_terminal
  if codex_signed_in "$provider"; then
    say "$provider is already signed in: $(codex_status "$provider")"
    read -rp "Sign in again with a different account? [y/N] " again
    [[ $again =~ ^[Yy] ]] || { model_turn "$provider"; return; }
    launch "$provider" logout >/dev/null 2>&1 || true
  fi
  say "$provider device sign-in"
  cat <<'EOF'
Open the link below on any device and sign in with the ChatGPT account order up
should code with, then enter the code. If the page says device code sign-in is off,
turn it on in ChatGPT > Settings > Security and run this again.
EOF
  launch "$provider" login --device-auth \
    || die "$provider sign-in did not finish (cancelled, the code expired, or the proxy refused it)."
  codex_signed_in "$provider" || die "$provider reported success, but login status still says not logged in."
  say "$provider: $(codex_status "$provider")"
  model_turn "$provider" || die "$provider is signed in but could not complete a turn; see the output above."
}

# Pull one setup token out of whatever was pasted: surrounding text, a token
# wrapped across lines, or the token pasted twice.
extract_claude_token() {
  awk '
    token == "" {
      line = $0; sub(/[ \t\r]+$/, "", line)
      i = index(line, "sk-ant-oat01-")
      if (i) { token = substr(line, i); sub(/[^A-Za-z0-9_-].*$/, "", token); open = (token == substr(line, i)) }
      next
    }
    open {
      line = $0; gsub(/^[ \t\r]+|[ \t\r]+$/, "", line)
      if (line ~ /^[A-Za-z0-9_-]+$/) token = token line; else open = 0
    }
    END {
      again = index(substr(token, 2), "sk-ant-")
      if (again) token = substr(token, 1, again)
      print token
    }'
}

save_credential() {
  local target_file=$1 value=$2
  local dir mktemp_bin mv_bin rm_bin cat_bin
  dir=$(dirname -- "$target_file")
  mktemp_bin=$(command -v mktemp)
  mv_bin=$(command -v mv)
  rm_bin=$(command -v rm)
  cat_bin=$(command -v cat)
  echo "Saving it for order-up-cook (sudo asks for your password once)."
  sudo -v || die "sudo did not authorize; nothing was saved."
  # Drop privileges to order-up-cook before touching its home directory and
  # atomically replace the destination without following symlinks-to-dirs.
  printf '%s\n' "$value" | sudo -n -u order-up-cook -g order-up-cook sh -eu -c '
    dir=$1 target=$2 mktemp_bin=$3 mv_bin=$4 rm_bin=$5 cat_bin=$6
    umask 077
    tmp=$("$mktemp_bin" "${dir}/.order-up-cred.XXXXXX")
    trap '\''"$rm_bin" -f -- "$tmp"'\'' EXIT INT TERM
    "$cat_bin" > "$tmp"
    "$mv_bin" -fT -- "$tmp" "$target"
    trap - EXIT INT TERM
  ' sh "$dir" "$target_file" "$mktemp_bin" "$mv_bin" "$rm_bin" "$cat_bin" \
    || die "could not write $target_file"
}

login_claude() {
  local provider=$1 cred_name token_file pasted="" line token
  cred_name=$(provider_field "$provider" credentialFile)
  [ -n "$cred_name" ] || die "$provider has no credentialFile configured"
  token_file="$coder_home/$cred_name"
  need_terminal
  say "$provider setup token"
  cat <<'EOF'
On a machine with a browser, sign in as the Claude account order up should
code with and run:

    claude setup-token

Copy the token it prints (it starts with sk-ant-oat01-). Copying extra lines or a
token that wrapped across lines is fine; this script picks the token out.
EOF
  printf '\nPaste it here, then press Enter on an empty line (input is hidden):\n'
  while IFS= read -rs line; do
    if [ -z "$line" ]; then
      if [ -n "$pasted" ]; then break; fi
      continue
    fi
    pasted+="$line"$'\n'
  done
  token=$(printf '%s' "$pasted" | extract_claude_token)
  pasted=""
  [[ $token =~ ^sk-ant-oat01-[A-Za-z0-9_-]{40,}$ ]] \
    || die "no complete setup token in what was pasted (expected sk-ant-oat01-...). Nothing was saved."
  printf 'Found a %d-character token: %s...%s\n' "${#token}" "${token:0:16}" "${token: -4}"
  save_credential "$token_file" "$token"
  token=""
  say "Checking $provider through the launcher"
  model_turn "$provider" || die "the token is saved but $provider could not complete a turn; see the output above. Rerun to replace it."
}

login_antigravity() {
  local provider=$1
  need_terminal
  say "$provider Google sign-in"
  cat <<'EOF'
Open the sign-in link in a browser and sign in with the dedicated Google account
order up should code with, then paste the authorization code if prompted.
EOF
  launch "$provider" acp --login \
    || die "$provider sign-in did not finish (cancelled or refused by the proxy)."
  say "Checking $provider through the launcher"
  model_turn "$provider" || die "$provider is signed in but could not complete a turn; see the output above."
}

login_grok() {
  local provider=$1 cred_name
  cred_name=$(provider_field "$provider" credentialFile)
  if [ -n "$cred_name" ]; then
    login_api_key "$provider"
    return
  fi
  need_terminal
  say "$provider device sign-in"
  cat <<'EOF'
Open the link below on any device and sign in with the Grok account order up
should code with, then enter the code printed below.
EOF
  launch "$provider" login --device-auth \
    || die "$provider sign-in did not finish (cancelled or refused by the proxy)."
  say "Checking $provider through the launcher"
  model_turn "$provider" || die "$provider is signed in but could not complete a turn; see the output above."
}

login_api_key() {
  local provider=$1 cred_name key_file key=""
  cred_name=$(provider_field "$provider" credentialFile)
  [ -n "$cred_name" ] || die "$provider has no credentialFile configured"
  key_file="$coder_home/$cred_name"
  need_terminal
  say "$provider API key"
  cat <<EOF
Enter a dedicated API key for order up's '$provider' provider (never reuse an
interactive key without a separate credit limit). Input is hidden.
EOF
  printf '\nPaste the API key and press Enter: '
  IFS= read -rs key
  printf '\n'
  key=$(printf '%s' "$key" | tr -d '[:space:]')
  [[ -n "$key" && "$key" =~ ^[!-~]{8,}$ ]] \
    || die "expected a non-empty ASCII API key (at least 8 characters). Nothing was saved."
  printf 'Found a %d-character key: %s...%s\n' "${#key}" "${key:0:8}" "${key: -4}"
  save_credential "$key_file" "$key"
  key=""
  if [ "$(provider_field "$provider" adapter)" = grok ]; then
    # Grok prefers a cached ~/.grok/auth.json over XAI_API_KEY, so clear any
    # previous subscription login only after the replacement key is saved.
    launch "$provider" logout >/dev/null 2>&1 || true
  fi
  say "Checking $provider through the launcher"
  model_turn "$provider" || die "the key is saved but $provider could not complete a turn; see the output above. Rerun to replace it."
}

status() {
  local name adapter
  while IFS= read -r name; do
    adapter=$(provider_field "$name" adapter)
    say "$name ($adapter)"
    if [ "$adapter" = codex ]; then
      if codex_signed_in "$name"; then
        codex_status "$name"
        model_turn "$name" || true
      else
        echo "not signed in"
      fi
    else
      model_turn "$name" || true
    fi
  done < <(provider_names)
}

preflight
cmd=${1:-}
if [ "$cmd" = status ]; then
  status
elif [ -n "$cmd" ] && provider_has "$cmd"; then
  adapter=$(provider_field "$cmd" adapter)
  case $adapter in
    codex) login_codex "$cmd" ;;
    claude) login_claude "$cmd" ;;
    antigravity) login_antigravity "$cmd" ;;
    grok) login_grok "$cmd" ;;
    opencode|gemini) login_api_key "$cmd" ;;
    *) die "unsupported adapter '$adapter' for provider '$cmd'" ;;
  esac
else
  usage
fi
say "Done. Enroll signed-in providers in services.order-up.providers in your host configuration, then rebuild it."
