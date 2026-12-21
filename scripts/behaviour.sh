#!/bin/bash
# Runs the shared command subset against a server with redis-cli and
# prints each command and its reply. Diff the output of two servers:
#
#   scripts/behaviour.sh 6379 > redis.out
#   scripts/behaviour.sh 6390 > mini.out
#   diff redis.out mini.out
#
# With `core` as the second argument it runs only what tokio-rs/mini-redis
# implements (PING, GET, SET with EX/PX, PUBLISH, SUBSCRIBE), on keys of its
# own, so all four servers can be diffed:
#
#   scripts/behaviour.sh 6379 core > redis-core.out
set -u
port=${1:-6379}
mode=${2:-full}
r() { echo "> $*"; redis-cli -p "$port" "$@" 2>&1; }

subscriber() {
  # One subscriber, then a publish it sees and one it does not.
  redis-cli -p "$port" subscribe news > "${TMPDIR:-/tmp}/behaviour-sub.$$" 2>&1 &
  sub=$!
  sleep 0.3
  r publish news hello
  r publish other hello
  sleep 0.3
  kill "$sub" 2>/dev/null
  wait "$sub" 2>/dev/null
  echo "> (subscriber saw)"
  cat "${TMPDIR:-/tmp}/behaviour-sub.$$"
  rm -f "${TMPDIR:-/tmp}/behaviour-sub.$$"
}

if [ "$mode" = core ]; then
  r ping
  r ping hello
  r set core:a 1
  r get core:a
  r get core:missing
  r set core:a 2
  r get core:a
  r set core:b v ex 100
  r get core:b
  r set core:c v px 200
  sleep 0.4
  r get core:c
  r nope
  r publish nobody hi
  subscriber
  exit 0
fi

r del a b c n
r ping
r ping hello
r set a 1
r get a
r get missing
r set a 2
r get a
r exists a b a
r del a b
r exists a
r set b v ex 100
r ttl b
r set c v px 200
sleep 0.4
r get c
r ttl c
r ttl missing
r set n v
r ttl n
r set n v ex 0
r set n v px -5
r set n v ex x
r set n v ex
r get
r nope
r publish nobody hi

subscriber
r del b n
