#!/bin/bash
# Benchmarks one running server with redis-benchmark, as the issue asks:
# SET and GET at 1, 50 and 1000 connections, with p50 and p99 latency, then
# resident memory idle, per idle connection, and at peak under load.
#
#   scripts/bench.sh LABEL PORT PID [extra redis-benchmark args]
#
# PID is the server's process id, for its memory. Prints one row per test:
#   label clients test rps p50_ms p99_ms
# then the memory rows. Run it on a quiet machine: check `uptime` first.
set -u
label=$1
port=$2
pid=$3
shift 3
extra=("$@")

rss_kb() { ps -o rss= -p "$pid" | tr -d ' '; }

peak=$(rss_kb)
watch_peak() {
  while kill -0 "$pid" 2>/dev/null; do
    now=$(rss_kb)
    [ -n "$now" ] && [ "$now" -gt "$peak" ] && peak=$now && echo "$peak" > "${TMPDIR:-/tmp}/bench-peak.$$"
    sleep 0.1
  done
}
echo "$peak" > "${TMPDIR:-/tmp}/bench-peak.$$"
watch_peak &
watcher=$!

idle=$(rss_kb)
# 1000 idle connections, held for two seconds.
python3 -I -c '
import socket, sys, time
port = int(sys.argv[1])
socks = [socket.create_connection(("127.0.0.1", port)) for _ in range(1000)]
time.sleep(2)
print("held", len(socks), file=sys.stderr)
' "$port" 2>/dev/null &
holder=$!
sleep 1.5
held=$(rss_kb)
wait "$holder"

for cfg in "1 20000" "50 100000" "1000 100000"; do
  set -- $cfg
  timeout 180 redis-benchmark -p "$port" ${extra[@]+"${extra[@]}"} -t set,get -n "$2" -c "$1" --csv 2>/dev/null |
    tail -n +2 | tr -d '"' |
    awk -F, -v l="$label" -v c="$1" '{printf "%s %s %s %s %s %s\n", l, c, $1, $2, $5, $7}'
done

kill "$watcher" 2>/dev/null
wait "$watcher" 2>/dev/null
peak=$(cat "${TMPDIR:-/tmp}/bench-peak.$$")
rm -f "${TMPDIR:-/tmp}/bench-peak.$$"
echo "$label memory idle_kb=$idle per_idle_conn_bytes=$(( (held - idle) * 1024 / 1000 )) peak_kb=$peak"
