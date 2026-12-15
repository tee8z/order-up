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
while (( SECONDS < deadline )); do
    if [[ -p $channel/requests ]]; then
        # The controller can restart between checking the FIFO and opening it.
        timeout 2 bash -c 'printf "%s\t%s\n" "$1" "$2" > "$3"' bash "$id" "$1" "$channel/requests" || :
    fi
    for ((i=0; i<10 && SECONDS<deadline; i++)); do
        if [[ -f $response ]]; then
            cat "$response"
            exit 0
        fi
        sleep .5
    done
done
echo 'The private browser did not answer within 150 seconds.' >&2
exit 1
