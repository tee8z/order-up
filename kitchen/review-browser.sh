# Run from the assigned review checkout: bash .git/order-up-browser.sh '{"op":"check","criterion":"save"}'
set -eu
export LC_ALL=C
if [[ $# -ne 1 || ${#1} -gt 3000 || $1 == *$'\n'* ]]; then
    echo 'Supply one JSON command up to 3000 characters.' >&2
    exit 2
fi
channel=.git/order-up-browser
id=$(cat /proc/sys/kernel/random/uuid)
response=$channel/$id.json
deadline=$((SECONDS + 150))
# Subscribe before sending so even an immediate rename is buffered. The
# controller publishes a complete JSON file by moving it into the channel.
coproc replies { exec inotifywait -m -e moved_to,create --format '%f' "$channel" 2>&1; }
# Bash assigns replies_PID when starting the named coprocess.
# shellcheck disable=SC2154
watch_pid=$replies_PID
watch_fd=${replies[0]}
trap 'kill "$watch_pid" 2>/dev/null || :; wait "$watch_pid" 2>/dev/null || :' EXIT
while IFS= read -r -t 5 -u "$watch_fd" event; do
    if [[ $event == 'Watches established.' ]]; then
        break
    fi
done
if [[ ${event-} != 'Watches established.' ]]; then
    echo 'Could not watch the private browser channel.' >&2
    exit 1
fi
while (( SECONDS < deadline )); do
    if [[ -f $response ]]; then
        cat "$response"
        exit 0
    fi
    if [[ -p $channel/requests ]]; then
        # Retry the same id if the controller restarts or the FIFO has no reader.
        # Expand the positional parameters in the bounded child shell.
        # shellcheck disable=SC2016
        timeout 2 bash -c 'printf "%s\t%s\n" "$1" "$2" > "$3"' bash "$id" "$1" "$channel/requests" || :
    fi
    retry=$((SECONDS + 5))
    if (( retry > deadline )); then retry=$deadline; fi
    while (( SECONDS < retry )); do
        if IFS= read -r -t "$((retry - SECONDS))" -u "$watch_fd" event; then
            if [[ $event == "$id.json" && -f $response ]]; then cat "$response"; exit 0; fi
            if [[ $event == requests ]]; then break; fi
        elif (( $? > 128 )); then
            break
        else
            echo 'The private browser watch closed.' >&2
            exit 1
        fi
    done
done
echo 'The private browser did not answer within 150 seconds.' >&2
exit 1
