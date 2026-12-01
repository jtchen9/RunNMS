#!/bin/sh
# Run as root on a WNC prplOS AP. Requires BusyBox tools, iw, ubus, uci.
# Only diagnostic tpc_stats_type is written (left at SU=0); radio settings unchanged.
set -eu
umask 077
export LC_ALL=C
ap=${1:-}
role=${2:-}
case "$ap" in AP[1-6]) ;; *) echo 'Usage: sh export_ap_txpower.sh AP1 controller [output.json]' >&2; exit 2;; esac
case "$role" in controller|agent) ;; *) echo 'Role must be controller or agent' >&2; exit 2;; esac
out=${3:-/tmp/${ap}_txpower.json}
for cmd in awk cat cmp date dmesg iw mktemp mv sleep ubus uci; do
    command -v "$cmd" >/dev/null || { echo "Missing command: $cmd" >&2; exit 1; }
done
# Lock only cooperating exports. Do not run another TPC diagnostic concurrently.
lock=/tmp/ap_txpower_export.lock
mkdir "$lock" 2>/dev/null || { echo 'Another export is active; lock exists' >&2; exit 1; }
work=
pending=
cleanup() { [ -z "$pending" ] || rm -f "$pending"; [ -z "$work" ] || rm -rf "$work"; rmdir "$lock"; }
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
work=$(mktemp -d /tmp/ap_txpower.XXXXXX)
pending=$(mktemp "${out}.XXXXXX")
fail() { echo "Export failed: $*; previous output retained" >&2; exit 1; }
# BusyBox builds need not include the timeout applet. Bound each direct command
# using only shell job control and sleep; never signal unrelated processes.
run_bounded() (
    seconds=$1
    shift
    child=
    stop_child() {
        if [ -n "$child" ]; then
            kill -KILL "$child" 2>/dev/null || :
            wait "$child" 2>/dev/null || :
        fi
    }
    trap stop_child EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    "$@" < /dev/null &
    child=$!
    elapsed=0
    while kill -0 "$child" 2>/dev/null; do
        if [ "$elapsed" -ge "$seconds" ]; then
            echo "Timed out after ${seconds}s: $*" >&2
            exit 124
        fi
        sleep 1
        elapsed=$((elapsed + 1))
    done
    status=0
    wait "$child" || status=$?
    child=
    exit "$status"
)

topology() {
    # Exclude live queue counters and the unexplained iw txpower value.
    awk '/^[[:space:]]*(phy#|Interface |addr |ssid |type |wiphy |Power mode:|link [0-9]+:|channel )/ {print}' "$1"
}
snapshot() {
    run_bounded 15 iw dev > "$work/iw_$1.txt"
    topology "$work/iw_$1.txt" > "$work/topology_$1.txt"
    run_bounded 15 iw reg get > "$work/reg_$1.txt"
    run_bounded 15 uci show wireless > "$work/uci_$1.txt"
    awk '/\.txpower=/' "$work/uci_$1.txt" > "$work/limits_$1.txt"
}
snapshot before
run_bounded 15 ubus call system board > "$work/board.txt"
cat /proc/sys/kernel/hostname > "$work/hostname.txt"
run_bounded 15 dmesg > "$work/dmesg.txt"
awk '/ath12k/ && /firmware|fw_version|board/ {print}' "$work/dmesg.txt" > "$work/firmware.txt"
: > "$work/antennas.txt"
count=0
for file in /sys/kernel/debug/ieee80211/phy*/ath12k*/tpc_stats; do
    [ -f "$file" ] || continue
    radio=${file%/tpc_stats}
    hw=${radio##*/}
    parent=${radio%/*}
    phy=${parent##*/}
    key=${phy}_${hw}
    printf '0\n' > "$radio/tpc_stats_type"
    run_bounded 20 cat "$file" > "$work/$key.tpc" || fail "cannot read $file"
    # Check format here; Python validation on NMS performs the detailed checks.
    awk '
      /powers are in 0.25 dBm steps/ {unit=1}
      /\*+ SU \*+/ {su=1}
      /^[[:space:]]*[0-9]+[[:space:]]+[A-Za-z0-9]+[[:space:]]+0x[0-9a-fA-F]+/ {rows++}
      END {exit !(unit && su && rows)}' "$work/$key.tpc" || fail "empty or unexpected SU table: $key"
    printf '%s\n' "$file" > "$work/$key.path"
    printf '%s\n' "$phy" >> "$work/antennas.txt"
    run_bounded 15 iw phy "$phy" info > "$work/phy.txt"
    awk '/[Aa]ntenna/ {print}' "$work/phy.txt" >> "$work/antennas.txt"
    count=$((count + 1))
done
[ "$count" -eq 3 ] || fail "expected three radio tables, found $count"
snapshot after
for item in topology reg limits; do
    cmp -s "$work/${item}_before.txt" "$work/${item}_after.txt" || fail "$item changed during capture; retry"
done
# Portable JSON escaping; no Python or jq required on AP. Reject other control bytes.
json_string() {
    awk 'BEGIN {printf "\""}
    {for(i=1;i<=length($0);i++) {
       c=substr($0,i,1)
       if(c=="\\") printf "\\\\"
       else if(c=="\"") printf "\\\""
       else if(c=="\t") printf "\\t"
       else if(c=="\r") printf "\\r"
       else if(c ~ /[[:cntrl:]]/) exit 1
       else printf "%s",c
     } printf "\\n"}
    END {printf "\""}' "$1"
}
field() { printf '"%s":' "$1"; json_string "$2"; }
{
    printf '{"schema_version":1,"ap_id":"%s","role":"%s",' "$ap" "$role"
    printf '"captured_at_utc":"%s",' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    printf '"table_type":"SU","unit_dbm":0.25,"assumed_beacon_tx_chains":4,'
    printf '"power_semantics":"firmware_target_per_chain_inferred","user_limit_in_table":false,'
    printf '"metadata":{'
    field hostname "$work/hostname.txt"; printf ','
    field system_board "$work/board.txt"; printf ','
    field firmware "$work/firmware.txt"; printf ','
    field iw_dev "$work/iw_before.txt"; printf ','
    field iw_reg "$work/reg_before.txt"; printf ','
    field antenna_config "$work/antennas.txt"; printf ','
    field configured_uci_txpower "$work/limits_before.txt"
    printf '},"radios":['
    sep=
    for table in "$work"/*.tpc; do
        printf '%s{' "$sep"; sep=,
        field debugfs_path "${table%.tpc}.path"; printf ','
        field raw_tpc "$table"
        printf '}'
    done
    printf ']}\n'
} > "$pending"
mv -f "$pending" "$out"
pending=
echo "Exported $count SU tables to $out"
echo 'Diagnostic table selector left at SU (0); no radio configuration changed.'
