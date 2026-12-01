#!/bin/bash
#
# Power cycles the DAQ hardware through the network relay boards:
#   1. TCB : off -> confirm OFF -> wait -> on -> confirm ON
#   2. ADCs: off -> confirm OFF -> wait -> on -> confirm ON (all ADCs together)
# ADCs are cycled only after the TCB is confirmed back on.
# A device that fails is still switched back on before the script exits.
#
# Exit code: 0 = all devices back ON, 1 = failure
#
set -euo pipefail

PORT=6722
ADC_DEVICES=(fadc iadc1 iadc2)
OFF_TIME=5         # seconds a device stays off
TCB_SETTLE=5        # seconds after the TCB is back on, before the ADCs are cycled
ADC_SETTLE=5        # seconds after the ADCs are back on, before the script ends
SWITCH_TIMEOUT=3    # seconds allowed for on/off to show up in the relay status
NC_TIMEOUT=5        # seconds allowed for one relay request

log() {
    echo "[$(date '+%H:%M:%S')] $*"
}

# lookup_device <device>: sets IP/CH
lookup_device() {
    case "$1" in
        tcb)   IP="172.16.2.90"; CH=2 ;;
        fadc)  IP="172.16.2.90"; CH=1 ;;
        iadc1) IP="172.16.2.91"; CH=1 ;;
        iadc2) IP="172.16.2.92"; CH=1 ;;
        *)     echo "Error: Unknown device '$1'"; exit 1 ;;
    esac
}

# relay_request <ip> <command>: prints the board reply.
# ncat -w is only a connect timeout, so the whole request is bounded by
# timeout(1); the reply read so far is kept even if timeout ends nc.
relay_request() {
    printf '%s' "$2" | timeout "$NC_TIMEOUT" nc -w 3 "$1" "$PORT" 2>/dev/null || true
}

# switch <device> <on|off>: sends the command; the result is checked by wait_state
switch() {
    lookup_device "$1"
    if [[ "$2" == "on" ]]; then
        relay_request "$IP" "1${CH}" > /dev/null
    else
        relay_request "$IP" "2${CH}" > /dev/null
    fi
}

# relay_state <device>: prints 0/1 for the device's channel (board replies e.g. "11000000")
relay_state() {
    local resp
    lookup_device "$1"
    resp=$(relay_request "$IP" "00")
    resp="${resp//[^01]/}"
    [[ ${#resp} -ge $CH ]] || return 1
    echo "${resp:$((CH - 1)):1}"
}

# wait_state <device> <0|1>: polls every 1 s until the channel matches
wait_state() {
    local dev="$1" want="$2" state t
    for (( t = 0; t <= SWITCH_TIMEOUT; t++ )); do
        state=$(relay_state "$dev") || state="?"
        [[ "$state" == "$want" ]] && return 0
        (( t < SWITCH_TIMEOUT )) && sleep 1
    done
    return 1
}

# cycle <device>...: switches the devices off, then back on, and confirms both
cycle() {
    local dev failed=()

    for dev in "$@"; do
        log "$dev: switching OFF"
        switch "$dev" off
    done
    for dev in "$@"; do
        if wait_state "$dev" 0; then
            log "$dev: OFF"
        else
            log "Error: $dev did not turn off"
            failed+=("$dev")
        fi
    done

    log "Waiting ${OFF_TIME}s..."
    sleep "$OFF_TIME"

    for dev in "$@"; do
        log "$dev: switching ON"
        switch "$dev" on
    done
    for dev in "$@"; do
        if wait_state "$dev" 1; then
            log "$dev: ON"
        else
            log "Error: $dev did not turn back on"
            [[ " ${failed[*]} " == *" $dev "* ]] || failed+=("$dev")
        fi
    done

    if (( ${#failed[@]} > 0 )); then
        log "Error: power cycle failed for: ${failed[*]}"
        return 1
    fi
}

cycle tcb || exit 1

log "Waiting ${TCB_SETTLE}s for TCB to settle..."
sleep "$TCB_SETTLE"

cycle "${ADC_DEVICES[@]}" || exit 1

log "Waiting ${ADC_SETTLE}s for ADCs to settle..."
sleep "$ADC_SETTLE"

log "Result: all devices power cycled and back ON"
