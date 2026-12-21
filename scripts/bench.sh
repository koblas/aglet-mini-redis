#!/bin/bash
# Benchmarks one running server with redis-benchmark, as the issue asks:
# SET and GET at 1, 50 and 1000 connections, with p50 and p99 latency, then
# resident memory idle, per idle connection (of 200), and at peak under load.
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
# 200 idle connections, each answering one PING so it is known to be
# accepted, held for three seconds. 200 stays under tokio-rs/mini-redis's
# 250-connection cap and under AGL's 1024-task limit.
answered_file="${TMPDIR:-/tmp}/bench-answered.$$"
python3 -I -c '
import socket, sys, time
socks = [socket.create_connection(("127.0.0.1", int(sys.argv[1]))) for _ in range(200)]
for s in socks: s.sendall(b"*1\r\n$4\r\nPING\r\n")
print(sum(1 for s in socks if s.recv(16).startswith(b"+PONG")), flush=True)
time.sleep(3)
' "$port" > "$answered_file" 2>/dev/null &
holder=$!
sleep 2
held=$(rss_kb)
wait "$holder"
answered=$(cat "$answered_file")
rm -f "$answered_file"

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
echo "$label memory idle_kb=$idle per_idle_conn_bytes=$(( (held - idle) * 1024 / 200 )) answered=$answered/200 peak_kb=$peak"
