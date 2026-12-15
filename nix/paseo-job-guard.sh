input=$(cat)
client=""
command=""
tool_name=$(jq -r '.tool_name // empty' <<<"$input")
ag_tool=$(jq -r '.toolCall.name // empty' <<<"$input")

allow_cmd() {
  if [[ $client == antigravity ]]; then
    printf '{"decision":"allow"}\n'
  fi
  exit 0
}

deny_cmd() {
  local msg=$1
  if [[ $client == antigravity ]]; then
    jq -nc --arg reason "$msg" '{decision:"deny",reason:$reason}'
    exit 0
  fi
  printf '%s\n' "$msg" >&2
  exit 2
}

if [[ $tool_name == Read ]]; then
  client="claude"
  agent_id=$(jq -r '.agent_id // empty' <<<"$input")
  file_path=$(jq -r '.tool_input.file_path // empty' <<<"$input")
  if [[ -z $agent_id ]] && grep -Eiq '\.(png|jpe?g|webp|gif)$' <<<"$file_path"; then
    deny_cmd "builder: do not Read raster image files directly in the main thread (base64 image blocks persist across every later turn). Inspect images in a disposable subagent (Agent tool) that returns a short text verdict; subagents may Read images directly."
  fi
  allow_cmd
elif [[ $tool_name == Monitor ]]; then
  client="claude"
  command=$(jq -r '.tool_input.command // empty' <<<"$input")
  if grep -Eiq 'lab-job|lab-gate|systemctl[[:space:]]+--user|journalctl[[:space:]]+--user|[[:alnum:]_.-]+-(local-gate|mutation)' <<<"$command"; then
    deny_cmd "builder: do not use Monitor to watch lab-job, lab-gate, or user systemd units (each event wakes the session and replays the full conversation context). lab-job automatically notifies your Paseo session on exit: start the job and end your turn instead. For short (<4m) synchronous checks, use lab-job-wait NAME."
  fi
  allow_cmd
elif [[ $tool_name == Bash || $tool_name == exec_command || $tool_name == shell ]]; then
  client="claude"
  command=$(jq -r '.tool_input.command // .tool_input.cmd // empty' <<<"$input")
elif [[ $ag_tool == schedule ]]; then
  client="antigravity"
  duration=$(jq -r '.toolCall.args.DurationSeconds // empty' <<<"$input")
  prompt=$(jq -r '.toolCall.args.Prompt // empty' <<<"$input")
  if [[ -n $duration ]] && grep -Eiq 'lab-job|lab-gate|[[:alnum:]_.-]+-(local-gate|mutation)' <<<"$prompt"; then
    deny_cmd "builder: do not use schedule timers to poll lab-job or lab-gate (each timer wakeup replays the full conversation context). lab-job automatically notifies your Paseo session on exit: start the job and end your turn instead. For short (<4m) synchronous checks, use lab-job-wait NAME."
  fi
  allow_cmd
elif [[ $ag_tool == run_command ]]; then
  client="antigravity"
  command=$(jq -r '.toolCall.args.CommandLine // empty' <<<"$input")
elif [[ -n $ag_tool ]]; then
  client="antigravity"
  allow_cmd
else
  exit 0
fi

# A command word: at the start, or after a separator or a keyword.
at='(^|[;&|({]|\b(then|do|else|exec|time))[[:space:]]*'

block_slice() {
  local msg
  IFS= read -r -d '' msg <<'EOF' || true
builder: this shell runs in a bounded paseo-agents.slice unit (systemd-oomd kills units under high memory pressure), so detached work, mutation campaigns, and bare `nix build` / `nix flake check` commands belong outside the agent slice:
  lab-job NAME -- lab-gate --project OWNER/REPOSITORY --exclusive -- COMMAND [ARG...]
lab-job automatically notifies your Paseo session on completion (end your turn instead of polling); inspect status with ~/.local/state/lab-job/NAME.json or journalctl --user -u lab-job-NAME -f.
EOF
  deny_cmd "$msg"
}

block_sleep_poll() {
  local msg
  IFS= read -r -d '' msg <<'EOF' || true
builder: do not sleep-poll lab-job or lab-gate in a shell loop (waiting >5m expires prompt caches and burns cache-write tokens per poll). lab-job automatically notifies your Paseo session on exit: start the job and end your turn (subagents should hand back the unit name instead of waiting). For short (<4m) synchronous checks, use `lab-job-wait NAME`.
EOF
  deny_cmd "$msg"
}

# Launching a job with `lab-job ... -- CMD` is always allowed (even if CMD itself sleeps).
if grep -Eq "${at}lab-job[[:space:]]+[^;&|]*[[:space:]]--" <<<"$command" \
  && ! grep -Eq '\b(while|until)\b.*lab-job' <<<"$command"; then
  allow_cmd
fi

# Block sleep-polling loops waiting on lab-job / lab-gate / repository gates/mutations.
if grep -Eq '\b(while|until)\b' <<<"$command" \
  && grep -Eq '\bsleep[[:space:]]+[0-9]+' <<<"$command" \
  && grep -Eq 'lab-job|lab-gate|[[:alnum:]_.-]+-(local-gate|mutation)' <<<"$command"; then
  block_sleep_poll
fi
if grep -Eq '\bsleep[[:space:]]+(--[[:space:]]+)?(0*[6-9][0-9]s?|0*[1-9][0-9]{2,}s?|[0-9]+[mhd])\b' <<<"$command" \
  && grep -Eq 'lab-job|lab-gate|[[:alnum:]_.-]+-(local-gate|mutation)' <<<"$command"; then
  block_sleep_poll
fi
if grep -Eq 'SECONDS\+[2-9][0-9]{2}|SECONDS\+[1-9][0-9]{3}|\bsleep[[:space:]]+([3-9][0-9]{2}|[1-9][0-9]{3})' <<<"$command" \
  && grep -Eq 'lab-job|lab-gate|journalctl|systemctl|[[:alnum:]_.-]+-(local-gate|mutation)' <<<"$command"; then
  block_sleep_poll
fi

# Commands wrapped in lab-job / lab-gate / systemd-run run outside paseo-agents.slice.
if grep -Eq "${at}(lab-job|lab-gate|systemd-run)\b" <<<"$command"; then
  allow_cmd
fi

if grep -Eq "${at}(nohup|setsid|disown)\b|mutants\.py\b.*\b(run|all|verify)\b|cargo[ -]mutants\b" <<<"$command" \
  && ! grep -Eq 'cargo[ -]mutants\b.*(--list|--version|--help)\b' <<<"$command"; then
  block_slice
fi
if grep -Eq "${at}nix([[:space:]]+--?[A-Za-z0-9_-]+(=[^[:space:]]+)?)*[[:space:]]+(build|flake[[:space:]]+check)\b" <<<"$command" \
  && ! grep -Eq '(^|[[:space:]])(--help|-h|--version)([[:space:]]|$)' <<<"$command"; then
  block_slice
fi
allow_cmd
