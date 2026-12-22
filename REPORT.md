# mini-redis in AGL: stages 1–6 report

The program is a Redis subset in AGL. It covers PING, GET, SET with EX/PX, DEL, EXISTS, TTL,
PTTL, PUBLISH, SUBSCRIBE and UNSUBSCRIBE, with a key limit and LRU eviction. All six stages
are done. `agl test` runs 44 tests, and `agl test --explore 300` passes them under 300
schedules. The server listens on a real socket and serves redis-cli and redis-benchmark,
under `agl run` and built with `agl build`.
`scripts/behaviour.sh` gives the same 71 lines of output against both as against
`redis-server`. A Go twin in `go/` gives the same 71 lines. tokio-rs/mini-redis implements
fewer commands; on the `core` subset of the script all four servers (Redis, AGL, Go, Rust)
give the same 38 lines.

Toolchain: `aglet` at `b01a1f6c`, release build of `agl`. Stages 1–3, 5 and 6 were first built
on `0c571a9e`, which had no real `Net`. Real TCP landed upstream in #878 and `Listener.port`
in #886, so stage 4 needed no interpreter work. Every gate row and defect below was checked
again at `b01a1f6c`. The compiled build and its benchmark are at `72f2d281`.

## Gate check

| Gate item | Finding |
| --- | --- |
| G1 conformance | Met (given) |
| `stream.Reader` `read_exact`, `read_until`, `read_line` | Built. A probe over a simulated connection read a RESP frame with all three. `read_until` keeps the delimiter, and `read_line` strips CR LF. At `0c571a9e`, `stream.agli` still said "Nothing here runs yet (#175)"; that stale comment is gone at `b01a1f6c` |
| `Bytes` as a `Map` key | Works: `Map<Bytes, Int>` checks and runs |
| Listener and connect in one simulated world | Works. `t.io.net.listen` and `connect` on a made-up host such as `redis.test` carry raw bytes between tasks (see `conformance/test/0034-sim-net`). The DOC-SPEC worry ("a scripted host answers HTTP only") is about `testing.host`, not about listeners |
| D-81: `Poisoned` gone, `Trap.raise` added | Half done. `Trap.raise` checks, but `task.Poisoned` is still in `Locked.with` and `read` |
| `Clock.after` and `select` | Built |
| D-86 `std.collections` (`Heap`, `Lru`) | Absent. Worked around: see stages 3 and 6 |
| `Ord` on tuples | Absent (`type-bound-not-satisfied`) |
| Real `Net` under `agl run` | Not built at `0c571a9e` (`Net.listen` exited 2, decision AR-6). Built at `b01a1f6c` (#878) |
| Stopping on a signal | Absent from the std listing |
| `collections.Lru` | Absent |
| Compiled backend | Absent at `0c571a9e`. At `b01a1f6c`, `agl build` stopped at a string pattern in `match`, `Int.parse` and `bytes.concat`. Fixed upstream since: `.of` on a refinement (#904), a guard-let payload (#906), and `bytes.concat`, list-length `.of` and `for` over a `Map` or `Set` (#910). String patterns (#891) and `Int.parse` (#890) came last, in #912. Since `f619765b` this package builds unmodified and passes `behaviour.sh`; checked again at `b4bb46ff` |

## Layout

| File | What it holds | Pure? |
| --- | --- | --- |
| `src/resp.agl` | `Frame`, `parse_at`, `request_at` (RESP or inline), `encode` | All pure |
| `src/command.agl` | `Command` (one closed sum), `command_of`, `frame_of` | All pure |
| `src/store.agl` | `Db`, `apply`, `purge`, LRU bookkeeping | All pure (`apply` takes `db: mut Db`) |
| `src/pubsub.agl` | The hub task and SUBSCRIBE/UNSUBSCRIBE/PUBLISH | 6 of 8 take `Io` |
| `src/server.agl` | `serve`, one session per connection, the expiry task | 9 of 12 take `Io` |
| `src/main.agl` | Arguments, then `serve_limited` on 127.0.0.1 | `main` only |

Of 62 functions, 46 are pure by their signature. The other 16 take `Io`, and `io.net` is a
field of `Io`, so by signature all 16 can touch the network. Reading their bodies, only five
do (`serve`, `serve_limited`, `session`, `converse` and `main`). The rest need `Io` only
because `send`, `recv`, `Locked.with`, `Locked.read` and `clock.after` all take the whole `Io`.
So a function that only uses channels and a lock cannot say in its signature that it opens no
sockets. Proposal below.

## Stage 1: protocol

**Worked.** The RESP parser is incremental: `parse_at(buf, from)` gives `Ok(None)` when the
buffer ends mid-frame. Every short prefix of a frame is tested. `t.forall<Frame>` generates the
recursive sum with no help, and so do `t.forall<(Frame, Frame)>` and `t.forall<Command>`. The
round-trip properties found a real hole on their first run: `Del([])` could be built but not
parsed back. The fix is a refinement, `type Keys = List<Bytes> len 1..`, so an empty key list
can no longer be built.

**Missing.**
- No way to build `Bytes` from bytes: `Bytes` has no `push`, and there is no `Bytes.from(List<Byte>)`. The encoder builds text and calls `to_bytes`, and joins parts with `bytes.concat`. That is fine for RESP. A binary protocol would need hex strings.

## Stage 2: store and connections

**Worked.** `net.serve` gives each connection a task. The keyspace is a `task.Locked<Db>`.
`apply` is pure, so most store tests run with no `Io`. Server tests run a server and clients
in one simulated world: pipelined commands, a command split at every byte, error replies, a
protocol error, two clients sharing keys, and 8 clients at once through `task.each`. No test
sleeps or mocks a clock.

**Rules fought.**
- No type aliases. `task.Locked<Map<Bytes, Bytes>>` had to be spelled out at every use until a record (`Shared`) took its place.
- The order of `close` and `finish` decides what the peer sees. The server closed its reader, then finished its writer. If the client finished its own side after the server closed the reader, the client got `Reset`, as real TCP would. `--explore` showed this. Now the server finishes its writer before it closes its reader, and the test client accepts a reset on its own finish.

## Stage 3: expiry

**Worked.** `SET … EX|PX`, `TTL` and `PTTL` follow Redis's rounding and its −1 and −2 replies.
An expired key is invisible at once, and an expiry task removes it from memory. That task
sleeps in a `select` on `clock.after(next deadline)` and on a wake channel. A SET with an
expiry wakes it, so an earlier deadline is not missed. The tests run in virtual time: the
server test checks that `t.io.elapsed()` is exactly 300 ms, and
`test_the_reaper_removes_keys_from_memory` reads the keyspace itself, not through GET.

**Bug found late.** The first expiry tests checked only GET, TTL and EXISTS. Those hide an
expired key whether or not anything removed it, so the reaper went untested. The wake was a
`select` between `send` and `clock.after(time.ns(0))`, meant as "send unless a wake is already
queued". But `select` picks at random when several arms are ready, so a wake could be lost,
and a short-lived key could stay in memory until a much later deadline. The new direct test
fails on that version under `--explore 100`. The wake is now a plain `send` on a 64-slot
channel: a full channel makes the sender wait for the expiry task, and that task never waits
on a session.

**Missing.**
- No `Heap` and no `Ord` on tuples, so `(deadline, key)` cannot be ordered. Workaround: `Map<Int, List<Bytes>>` from deadline to keys. `Map` keeps keys in order, so its first entry is the earliest. Stale entries are checked against the keyspace when they are purged.
- No `try_send`. The natural `select`-with-a-zero-timer idiom for it is wrong (above). A plain `send` on a bigger channel is correct, but it trades a lost wake for waiting.
- `Map.seq().first()` is the only way to get the smallest key. Its cost was not measured.

**Pitfall.** `option.or(todo)` evaluates `todo` before the call, so it always traps. I made this
mistake twice. `agl` could flag `todo` passed as an argument.

## Stage 4: real sockets

**Worked.** `agl run -- --port 6390 [--maxkeys N]` listens on 127.0.0.1. redis-cli runs every
command, SUBSCRIBE included, and `--maxkeys 2` evicts the least recently used key over real
sockets. No socket code changed for real sockets: the code the simulated tests drive is the
code that serves redis-cli. The changes below are protocol fixes the real clients found.

`scripts/behaviour.sh PORT` runs 29 commands and one subscriber through redis-cli. Against
`redis-server` 8 and against this server, the output is the same, all 71 lines. The script uses DEL, EXISTS and TTL, which tokio-rs/mini-redis
lacks, so the later Rust and Go comparison needs a subset of it. It found two gaps, both
fixed:
- redis-benchmark's `PING_INLINE` sends the old inline form, `PING\r\n`. The parser took `P` as
  an unknown type byte and closed the connection, which stopped the whole benchmark.
  `request_at` now reads a line that does not start with `*` as words split on spaces, and
  skips blank lines, as Redis does.
- `SET k v EX x` replied "invalid expire time". Redis says "value is not an integer or out of
  range" when the number does not parse.

**Throughput.** `redis-benchmark -t ping,set,get --csv`, on one laptop with the client on the
same machine, one run each. Redis 8.12.2 ran on port 6379 against `--dbnum 15`. AGL ran under
`agl run` at aglet `a184b373`. Requests per second, with p95 latency in brackets:

| Load | Command | Redis 8.12.2 | AGL | AGL / Redis |
| --- | --- | --- | --- | --- |
| 1 client | PING (inline) | 10,274 (0.18 ms) | 2,119 (1.71 ms) | 21% |
| 1 client | PING | 20,000 (0.08 ms) | 7,874 (0.17 ms) | 39% |
| 1 client | SET | 15,544 (0.11 ms) | 7,160 (0.18 ms) | 46% |
| 1 client | GET | 9,585 (0.22 ms) | 6,977 (0.19 ms) | 73% |
| 50 clients | PING (inline) | 80,645 (0.9 ms) | 822 (128 ms) | 1.0% |
| 50 clients | PING | 14,859 (14.8 ms) | 857 (119 ms) | 5.8% |
| 50 clients | SET | 21,930 (6.5 ms) | 654 (164 ms) | 3.0% |
| 50 clients | GET | 78,740 (0.8 ms) | 699 (165 ms) | 0.9% |
| 50 clients, pipeline 16 | PING (inline) | 934,579 (1.6 ms) | 12,932 (124 ms) | 1.4% |
| 50 clients, pipeline 16 | PING | 1,369,863 (0.7 ms) | 12,216 (128 ms) | 0.9% |
| 50 clients, pipeline 16 | SET | 1,204,819 (0.9 ms) | 9,575 (165 ms) | 0.8% |
| 50 clients, pipeline 16 | GET | 1,754,386 (0.6 ms) | 10,144 (154 ms) | 0.6% |

PING is `PING_MBULK`; PING (inline) is `PING_INLINE`. Requests used 3,000, 10,000 and 100,000
per test for the three loads.

- One client is bound by round trips, so AGL gets within 2–3× of Redis.
- Under load AGL tops out near 700 requests per second unpipelined and 10,000 pipelined, and
  p95 climbs to 120–165 ms. The interpreter runs each task on its own OS thread and passes one
  turn between them: one loaded run of 31 s wall took 7.6 s user, 124.8 s system and 9.8 million
  context switches.
- Memory: AGL about 21 MB resident, Redis 8.7 MB.
- Treat the Redis figures as rough. Its 50-client PING (14,859) and SET (21,930) are well
  below its GET (78,740) in the same run.
- An earlier run at aglet `b01a1f6c` gave AGL 1,104–1,289 with one client, about 6× less than
  above. The cause was not looked into.

**Compiled throughput, before the #922 fix.** At aglet `72f2d281`, the same benchmark against the `agl build` binary
(string patterns and `Int.parse` worked around, nothing else changed). Requests per second, with
p95 latency in brackets:

| Load | Command | Redis 8.12.2 | AGL built | AGL / Redis | Built / interpreted |
| --- | --- | --- | --- | --- | --- |
| 1 client | PING (inline) | 29,126 (0.06 ms) | 12,821 (0.09 ms) | 44% | 6.1× |
| 1 client | PING | 33,333 (0.03 ms) | 12,500 (0.10 ms) | 38% | 1.6× |
| 1 client | SET | 31,915 (0.03 ms) | 12,000 (0.10 ms) | 38% | 1.7× |
| 1 client | GET | 33,708 (0.03 ms) | 12,448 (0.10 ms) | 37% | 1.8× |
| 50 clients | PING (inline) | 99,010 (0.96 ms) | 12,315 (7.8 ms) | 12% | 15× |
| 50 clients | PING | 109,890 (0.57 ms) | 12,077 (8.0 ms) | 11% | 14× |
| 50 clients | SET | 112,360 (0.55 ms) | 11,710 (8.3 ms) | 10% | 18× |
| 50 clients | GET | 121,951 (0.46 ms) | 11,933 (8.2 ms) | 9.8% | 17× |
| 50 clients, pipeline 16 | PING (inline) | 1,000,000 (1.8 ms) | 155,521 (9.9 ms) | 16% | 12× |
| 50 clients, pipeline 16 | PING | 1,562,500 (0.7 ms) | 149,477 (10.4 ms) | 9.6% | 12× |
| 50 clients, pipeline 16 | SET | 1,219,512 (0.9 ms) | 129,534 (11.9 ms) | 11% | 14× |
| 50 clients, pipeline 16 | GET | 1,428,571 (0.8 ms) | 132,979 (11.6 ms) | 9.3% | 13× |

- The built server is 12–18× the interpreter under load, and uses about 4.5 MB resident
  against 21 MB.
- It stays near 12,000 requests per second from 1 client to 50, and pipelining 16 gives about
  16 times that. So the limit is reads handled per second. The process uses about 30% of one
  core, and `sample` puts most of its one runtime thread in `kevent`. A 30-line server that
  only answers `+PONG` shows the same ceiling (12,618 with 1 client, 12,563 with 50), so the
  limit is in the aglet runtime, not in mini-redis. Filed as
  [koblas/aglet#911](https://github.com/koblas/aglet/issues/911) and fixed in #922; the
  four-way benchmark below has the figures since.
- Redis ran faster in this run than in the interpreted one above, 1.7–3.5× with one client.
  The machine was less loaded, so the built / interpreted column, which spans the two runs,
  is rough. The AGL / Redis columns are each from one run.

**Missing.**
- No signal handling, so the server stops only when killed. Its sockets close with the process.
- At `b01a1f6c`, `net.Port.of(n)` checked clean but stopped under `agl run`: "not built yet
  in the bootstrap interpreter: `.of`, a member the checker leaves untyped". `main` proved
  the port's range with an `if` and a `let` instead. Fixed at `a184b373` (#904); `port_of` is
  back to `net.Port.of(n).ok_or(…)`. See the defects section.
- redis-benchmark warns that it could not fetch `CONFIG`. CONFIG is out of scope.

## Stage 5: publish and subscribe

**Design.** The hub is a task that owns `Map<Bytes, Map<Int, Sender<Delivery>>>`. Sessions
send it `Join`, `Part`, `Leave` and `Send` on a channel. A `Locked` cell could not hold the
senders, but a hub-local `Map` of `Sender`s is allowed, and so is a record that holds a
`Sender` and a `Locked`. Each session waits on its socket and its inbox at once: `g.chunks`
turns the reader into a channel, then one `select` has two arms.

**Selector over channels built at run time:** not needed. The design avoids it. Each session
selects over exactly two channels, and the hub reads one. Fan-out is a loop of sends in the
hub.

**Races `--explore` found (both fixed):**
1. A message the hub counted could reach the client *after* its UNSUBSCRIBE confirmation, because the inbox is a queue. Fix: the hub puts a `Parted(channel)` marker into the subscriber's inbox when it handles `Part`. UNSUBSCRIBE passes on every message ahead of that marker before it confirms. The order now matches Redis exactly.
2. A test assumed a disconnected subscriber would be dropped before a later PUBLISH. In Redis that is a race too. The test now drives the hub directly, in order.

**Missing.**
- A `Receiver` cannot be closed, and dropping one does not close its channel. So the hub cannot tell that a subscriber is gone until `Leave` arrives. If that subscriber's inbox fills first, the hub blocks for good. Workaround: each delivery is a `select` with a 1 s timer, and a late delivery is skipped (Redis disconnects slow subscribers instead). Proposal: `Receiver.close`, or make send fail once every `Receiver` is gone.
- RESP3 push types and pattern subscriptions are out of scope.

## Stage 6: memory limit

**Worked.** `serve_limited(…; max_keys:)` and `--maxkeys N`. A new key past the limit evicts
the least recently used one. GET and SET count as use; EXISTS and TTL do not, as in Redis. A
`t.forall<List<(Bool, UInt8)>>` model test checks the keyspace against a plain list kept in
order of use.

**Missing.** No `collections.Lru`. Workaround: `Map<Int, Bytes>` from use tick to key, plus a
`used` tick on each entry. Like the expiry index, this works only because `Map` is ordered.

## Go twin and Rust reference

**Go twin** (`go/`, Go 1.27, standard library only). Written to the same command list and the
same replies as the AGL version, including the key limit, inline commands, the subscribed-mode
error, and the one-second skip of a slow subscriber. It is idiomatic Go rather than a
transliteration:
- One `sync.Mutex` around the keyspace instead of a `Locked` cell. Subscriptions live in a
  mutex-guarded map, not in a hub task, because a Go map can hold a channel.
- `container/heap` for deadlines and `container/list` for LRU order: the two structures AGL
  lacks (stages 3 and 6) and stands in for with ordered `Map`s.
- Each connection has a reader goroutine and a writer goroutine sharing one outbox channel.
  Replies and published messages go through it, so the ordering before an UNSUBSCRIBE
  confirmation holds as in the AGL version.
- It stops on SIGINT or SIGTERM, which AGL cannot yet do.

16 tests pass under `go test -race`. The keyspace takes time as a parameter, so expiry tests
need no clock, as in AGL. Server tests use real loopback sockets; one test (the expiry
goroutine) sleeps 100 ms of real time.

**Rust reference** (tokio-rs/mini-redis at `3d93b42`, not vendored; build it with `cargo build
--release` and run `mini-redis-server --port N`). It implements PING, GET, SET with EX/PX,
PUBLISH, SUBSCRIBE and UNSUBSCRIBE. It has no DEL, EXISTS, TTL, PTTL or key limit, and it caps
connections at 250. Against the full script it differs from Redis in three ways:
- DEL, EXISTS and TTL reply "ERR unknown command".
- `SET n v EX 0` replies OK where Redis rejects the expiry.
- A SET with a bad option, or GET with no key, closes the connection instead of replying with
  an error.

`scripts/behaviour.sh PORT core` runs only what all three implement (PING, GET, SET with
EX/PX, an unknown command, PUBLISH and one subscriber) on keys of its own. Redis, AGL built at
`8d1c1594`, Go and Rust give the same 38 lines.

**Four-way benchmark.** `scripts/bench.sh`: redis-benchmark SET and GET, 20,000 requests at 1
connection and 100,000 at 50 and 1,000, client on the same laptop (10 cores). Redis 8.12.2 ran
as a fresh `redis-server`; AGL is the `agl build` binary at aglet `8d1c1594`; Go is built with
Go 1.27.4; Rust is tokio-rs/mini-redis `--release`. Each figure is the median of three rounds,
the four servers taking turns. **The machine was not quiet:** the 1-minute load average moved
between 8 and 33, from other work, and Redis's own rows varied by up to 46% between rounds, so
small gaps mean little. An earlier set of three rounds was thrown out: other work slowed some
rows to a tenth. Requests per second, with p50 / p99 latency in ms:

| Connections | Command | Redis 8.12.2 | AGL built | Go | Rust |
| --- | --- | --- | --- | --- | --- |
| 1 | SET | 32,051 (0.03 / 0.08) | 30,166 (0.03 / 0.08) | 27,816 (0.03 / 0.08) | 32,573 (0.02 / 0.08) |
| 1 | GET | 33,956 (0.02 / 0.05) | 31,299 (0.03 / 0.06) | 28,050 (0.03 / 0.06) | 32,949 (0.02 / 0.06) |
| 50 | SET | 87,796 (0.38 / 0.71) | 86,430 (0.50 / 1.45) | 77,340 (0.38 / 0.64) | 79,491 (0.37 / 0.63) |
| 50 | GET | 109,409 (0.22 / 0.69) | 87,336 (0.49 / 1.44) | 77,399 (0.38 / 0.62) | 79,114 (0.37 / 0.64) |
| 1,000 | SET | 103,199 (5.3 / 16.7) | 59,737 (15.2 / 42.5) | 75,019 (6.9 / 18.0) | Fails: 250 cap |
| 1,000 | GET | 100,806 (5.3 / 16.6) | 61,843 (14.6 / 41.5) | 75,301 (6.9 / 17.6) | Fails: 250 cap |

| Memory (resident) | Redis 8.12.2 | AGL built | Go | Rust |
| --- | --- | --- | --- | --- |
| Idle | 7.0 MB | 2.1 MB | 5.5 MB | 3.3 MB |
| Per idle connection (200 held) | 20 KB | 79 KB | 31 KB | 15 KB |
| Peak during the benchmark | 25.0 MB | 79.8 MB | 50.1 MB | 6.9 MB (to 50 connections) |

What the runtime fixes changed. aglet #922 stopped polling the host at every task switch
([koblas/aglet#911](https://github.com/koblas/aglet/issues/911)).
[koblas/aglet#929](https://github.com/koblas/aglet/pull/929) then stopped looking at every live
task at each scheduling step ([koblas/aglet#926](https://github.com/koblas/aglet/issues/926)).
This program's source did not change. Requests per second at each step; the `f619765b` column is
one round, the others medians of three:

| Connections | Command | `f619765b` | `b4bb46ff` (#922) | `8d1c1594` (#929) | Gain overall |
| --- | --- | --- | --- | --- | --- |
| 1 | SET | 12,165 | 27,701 | 30,166 | 2.5× |
| 1 | GET | 12,203 | 29,412 | 31,299 | 2.6× |
| 50 | SET | 11,770 | 43,215 | 86,430 | 7.3× |
| 50 | GET | 11,943 | 43,840 | 87,336 | 7.3× |

How GET holds up as connections are added, just before and after #929 (two runs each, taking
turns with Go; "before" is the [koblas/aglet#925](https://github.com/koblas/aglet/pull/925)
branch, which has no 1,024-task limit):

| Connections | AGL before #929 | AGL at `8d1c1594` | Go |
| --- | --- | --- | --- |
| 50 | 44,643 and 41,265 | 83,333 and 87,464 | 75,000 and 73,892 |
| 200 | 18,951 and 18,462 | 74,813 and 85,960 | 79,156 and 74,813 |
| 400 | 10,017 and 9,868 | 75,949 and 68,650 | 75,567 and 72,816 |
| 1,000 | "Broken pipe" both times | 66,964 and 63,425 | 80,214 and 75,949 |
| 50, with 400 more idle | 5,554 and 5,763 | 75,949 and 87,977 | 73,171 and 76,336 |

- With one connection AGL runs at 92–94% of Redis. At 50 it is ahead of Go and Rust, by
  9–13%, with a p99 latency over twice theirs.
- At 1,000 connections AGL reaches about 60% of Redis and 80% of Go, with a p99 of 42 ms against
  Go's 18 ms.
- The 1,024-task limit, which stopped this server at about 512 connections, is gone since #925.
  The server at `8d1c1594` answered 2,500 connections opened one by one. Tasks are now charged
  against the heap limit, so a limit remains, further out. Whether `net.serve` should hold back
  or refuse a connection it has no room for is a separate question:
  [koblas/aglet#914](https://github.com/koblas/aglet/issues/914).
- A burst of 1,000 clients connecting at once is still partly refused: AGL answered 696 and 664,
  against 163 and 164 before #929; Go answered all 1,000 both times. The rest got `ECONNRESET`.
  macOS queues at most 128 connections waiting to be accepted. In two of the three thrown-out
  rounds the 1,000-connection GET run gave no result, probably for this reason; 12 repeats
  later all finished. Filed as [koblas/aglet#931](https://github.com/koblas/aglet/issues/931).
- tokio-rs/mini-redis waits for a free slot before it accepts a 251st connection.
  redis-benchmark gets "Broken pipe" and stops. Go has no limit.
- AGL's memory per idle connection is the largest, 79 KB against Go's 31 KB, while its
  idle server is the smallest.

## Diagnostics that cost a round

The model here was Claude, writing from this issue with `agl guide` read first. About 30 checker
runs led to the green build. Diagnostics fixed by `agl fix` or `agl fmt` cost no round and are
left out.

| Stage | Diagnostic | Cause |
| --- | --- | --- |
| 1 | `syntax-token-unexpected` | Unlabelled variant fields: `Simple(String)` |
| 1 | `type-tag-field-forbidden` | A variant field named `tag` |
| 1 | `call-positional-type-duplicate` | `line(kind: String, text: String)` |
| 1 | `match-guard-pattern-invalid` | `guard let Array(items) = …` (only `Some` and `Ok`) |
| 2 | `syntax-type-alias-forbidden` | Aliases for `Map<Bytes, Bytes>` and for an error union |
| 2 | `resource-value-not-finished` | Writer finished on one path only |
| 2 | `syntax-token-unexpected` | An assignment as a match arm needs braces |
| 2 | `closure-resource-capture-forbidden` | `.and_then(fn(u) { writer.flush() })` |
| 2 | `type-value-mismatch` | `return Err(e)` with a narrower error union than the function's. Not minimised |
| 2 | Trap `Todo` at run time | `.or(todo)` is eager |
| 3 | `call-positional-type-duplicate` | `expiry_of(unit: Bytes, amount: Bytes)`, test helpers `ex` and `px` |
| 3 | `name-item-duplicate` | `put` in two files of one module. A module is one namespace across its files |
| 3 | `call-discard-forbidden` | `let _ = client(…)` on a `Result` |
| 3 | Trap `Todo` at run time | `.or(todo)` again |
| 4 | Stop at run time, exit 2 | `net.Port.of(n)`: a defect; see below |
| 4 | `call-positional-type-duplicate` | `words_of(buf, from: Natural, to: Natural)` |
| 5 | `syntax-rest-pattern-misplaced` | `Put(..)` needs a field before `..` |
| 5 | `syntax-token-unexpected` | A list pattern `Ok([x])`: there are none |
| 5 | `call-positional-type-duplicate` | A test helper with two `Bytes` and two `Natural` parameters, now a record |
| 5 | `type-annotation-missing` | Misread a `Result` nested in a `Result` |
| 6 | `call-arguments-overlapping` | `db.recency.insert(db.tick, key)` |
| 6 | `contract-refinement-not-proved` | A defect; see below |
| 6 | `type-union-member-invalid` | `String` in an error union |
| 6 | `name-item-duplicate` | A test helper `get` beside `command.agl`'s `get` |

`call-positional-type-duplicate` cost the most: five rounds over four stages.

## Defects for aglet

1. **Assigning to a `var` of a std refinement loses the refinement through `and_then`, `ok_or` and `?`.** This is rejected with `contract-refinement-not-proved` ("known: any Int"):
   ```agl
   var p: net.Port = 1
   p = Int.parse(text).and_then(fn(n) { net.Port.of(n) }).ok_or(Why(text))?
   ```
   Two near variants check clean in the same package: the same `var` assignment with a package refinement (`type Small = Int in 0..=9`), and `let p = <same expression>` with `net.Port`. A caller of the failing function then gets a second error, `type-annotation-missing`, for one root cause.
   Still reproduces at `b01a1f6c`.
2. **`net.Port.of` passes the checker but cannot run.** At `b01a1f6c`, both forms check clean,
   then `agl run` stops with exit 2.
   ```agl
   net.Port.of(n).ok_or(Bad)
   ```
   stops with "not built yet in the bootstrap interpreter: `.ok_or`, a member the checker
   leaves untyped".
   ```agl
   match net.Port.of(n) { Some(p) => Ok(p), None => Err(Bad) }
   ```
   stops with the same text naming `.of`. Together they point at `of` itself. The same code
   with `Positive.of(n)` runs.

Both defects have one cause, confirmed at `b01a1f6c`: the checker leaves `of` untyped on a
refinement named through a std module (`net.Port`, `http.Status`). `fn f() -> String {
net.Port.of(80) }` checks clean. Filed as one issue:
[koblas/aglet#903](https://github.com/koblas/aglet/issues/903). Fixed at `a184b373` (#904):
both repros above now check clean and run, and `net.Port.of(80)` returned as a `String` is
rejected with `type-value-mismatch`.

(The stale `stream.agli` comment reported at `0c571a9e` is fixed at `b01a1f6c`.)

## Proposals for the handoff notes

- `Receiver.close`, or a send that fails once every `Receiver` is gone (stage 5).
- `try_send` and `try_recv`, or a documented poll idiom (stages 3 and 5).
- `Bytes` built from `List<Byte>`, and a `Bytes` builder (stage 1).
- `Ord` on tuples, or D-86's keyed `Heap` and `Lru` (stages 3 and 6). Ordered `Map` covers both today, at unknown cost.
- A first-entry accessor on `Map` (`Map.first`), so the ordered-`Map` idiom does not need `seq()`.
- Signal handling, so a server can close its listener and finish its sessions (stage 4).
- Narrower capabilities for channels and locks, so that `send`, `recv` and `Locked.with` need no whole `Io`. Then a signature could say "no network" (the measures section).

## Measures

| | Code | Tests |
| --- | --- | --- |
| Lines (no blanks or comments) | 929 | 706 |
| Tokens (`agl lex`, no newlines) | 7,884 | 8,967 |
| Tests | | 44, five of them `t.forall` properties |
| Run time | | 0.26 s wall; about 36 s wall for `--explore 300` |
| Sleeps or mocked clocks | | Virtual sleeps only: no real waiting and no mock |

Across the three implementations, with one tokenizer for all (identifiers, numbers, string
literals and single punctuation characters, comments and blank lines dropped):

| | AGL | Go twin | Rust reference |
| --- | --- | --- | --- |
| Commands | 10, plus key limit | 10, plus key limit | 6 |
| Code lines | 925 | 710 | 1,222 |
| Code tokens | 7,732 | 5,201 | 9,508 |
| Test lines | 706 | 379 | 408 |
| Test tokens | 8,280 | 3,888 | 3,483 |
| Tests | 44 | 16 | 15 |
| Clock in tests | Virtual, by the runtime | Time as a parameter; one real 100 ms sleep | `tokio::time::pause` |
| Can touch the network, by signature | 16 of 62 functions (those taking `Io`) | Any function | Any function |

The Rust count is the server side only: `server.rs`, `connection.rs`, `frame.rs`, `parse.rs`,
`db.rs`, `shutdown.rs`, `lib.rs`, `cmd/` and `bin/server.rs`. Its client library and CLI are
left out. Its tests include client tests.

Go is the shortest: `container/heap`, `container/list` and a map that can hold a channel
remove the hub task and the ordered-`Map` stand-ins. AGL's tests are longer because they
include five generated-input properties and a simulated network.

## Run it

```sh
agl check
agl test
agl test --explore 300
agl run -- --port 6390 --maxkeys 1000
scripts/behaviour.sh 6390 > mini.out   # and again against redis-server, then diff
scripts/behaviour.sh 6390 core         # the subset tokio-rs/mini-redis implements
scripts/bench.sh agl 6390 PID          # throughput, p50/p99 and memory; best on a quiet machine
(cd go && go test -race ./... && go run ./cmd/miniredis --port 6393)
```
