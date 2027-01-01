# Benchmarks

All numbers below are measurements of `speedywebsockets` 0.1.0 against
[`ws`](https://www.npmjs.com/package/ws) 8.23.4 on one machine, produced by
`npm run bench`. They are reproducible with the commands shown at the end;
the raw result files of the two runs summarised here are committed under
[`bench/results/`](../bench/results/), and the tables were generated from
them with `node scripts/bench-table.js <files>` so that no figure was
transcribed by hand.

**SWS is faster than `ws` for most workloads measured here, but not for all,
and it is markedly slower per message.** It moves large messages four to five
times faster, accepts bursts of connections about twice as fast and handles
small and medium messages 1.2–1.7 times faster, while broadcasting is on par
with `ws` and every round trip takes about four times longer. The reasons are
explained below.

## Environment

| | |
|---|---|
| CPU | Intel Xeon, 2 vCPUs, 1 thread per core |
| Memory | 8 GiB |
| Operating system | Linux x64 (glibc 2.41, kernel 5.10) |
| Node.js | 24.24.0 |
| `ws` | 8.23.4 |
| SWS | 0.1.0, release build of the `linux-x64-gnu` addon (Rust 1.101.0) |
| Network | loopback (`127.0.0.1`) |

Both libraries run the same workload code in the same Node.js process, one
after the other, with a warm-up before each measurement. The server and the
client share the process, as they would in a test, so the JavaScript thread
handles both ends for `ws` while SWS moves protocol work to its own runtime
threads. The machine was otherwise idle.

## Results

Two complete runs on the final build; where they differ by more than 5 % the
table gives the range, otherwise the median.

| Workload | `ws` 8.23.4 | SWS 0.1.0 | SWS vs `ws` |
|---|---:|---:|---:|
| Throughput, 16 B messages | 700,820–796,875 msg/s (11–13 MB/s) | 1,270,689–1,342,135 msg/s (20–21 MB/s) | 1.74x |
| Throughput, 1 KiB messages | 189,677–211,300 msg/s (194–216 MB/s) | 246,956 msg/s (253 MB/s) | 1.23x |
| Throughput, 64 KiB messages | 3,906 msg/s (256 MB/s) | 15,095–17,038 msg/s (989–1,117 MB/s) | 4.11x |
| Throughput, 1 MiB messages | 247 msg/s (259 MB/s) | 1,257 msg/s (1,318 MB/s) | 5.08x |
| Round-trip latency, p50 / p99 | 12 / 25 µs | 53–58 / 77–166 µs | 4.47x the p50 latency |
| Broadcast to 200 clients, 256 B messages | 286,246 msg/s | 275,179–300,715 msg/s | 1.01x |
| Connect, handshake, close (sequential) | 3,446 conn/s | 3,772–4,073 conn/s | 1.14x |
| Connect, handshake, close (500 in parallel) | 3,675–3,928 conn/s | 7,406–9,283 conn/s | 2.20x |

Throughput is measured client to server; the server acknowledges blocks of
messages so that the measurement ends only when every message was received.
Latency is a ping-pong: the client waits for the echo of each message before
sending the next (10,000 rounds). The latency p99 of SWS varied between the
two runs (77 µs and 166 µs); the p50 was stable.

### CPU time and memory

CPU time is for the whole process during the workload; SWS spreads it over
the JavaScript thread and its runtime threads, `ws` uses the JavaScript
thread only. The figures are from the second run.

| Workload | `ws` CPU (user + system) | SWS CPU (user + system) | `ws` RSS change | SWS RSS change |
|---|---:|---:|---:|---:|
| Throughput, 16 B (200,000 messages, 3 MiB) | 0.22 s + 0.09 s (0.3 s) | 0.22 s + 0.01 s (0.2 s) | +13.5 MiB | +2.8 MiB |
| Throughput, 1 KiB (200,000 messages, 195 MiB) | 0.93 s + 0.06 s (1.0 s) | 0.91 s + 0.47 s (1.4 s) | +6.2 MiB | +6.7 MiB |
| Throughput, 64 KiB (200,000 messages, 12.2 GiB) | 52.31 s + 3.64 s (55.9 s) | 8.68 s + 8.59 s (17.3 s) | −21.2 MiB | +110.5 MiB |
| Throughput, 1 MiB (20,480 messages, 20.0 GiB) | 83.99 s + 6.11 s (90.1 s) | 13.61 s + 10.50 s (24.1 s) | +7.3 MiB | −1.1 MiB |
| Round-trip latency (10,000 rounds) | 0.12 s + 0.05 s (0.2 s) | 0.45 s + 0.24 s (0.7 s) | +34.8 MiB | +3.1 MiB |
| Broadcast (20,000 messages) | 0.12 s + 0.06 s (0.2 s) | 0.09 s + 0.10 s (0.2 s) | +32.7 MiB | −5.4 MiB |

- For large payloads SWS needs about a third of the CPU time `ws` needs for
  the same bytes (masking, frame parsing and buffer handling happen in Rust),
  which is where its throughput advantage comes from.
- For 16-byte messages SWS needs slightly less CPU time than `ws` because it
  writes frames in batches: the probe below counted 0.007 write system calls
  per message for SWS against 0.35 for `ws`.
- For 1 KiB messages SWS is faster in wall-clock time but uses about 40 %
  more CPU time than `ws`: the work is spread over three threads instead of
  one, and the thread hand-outs cost more than they save at this size.
- The memory figures are the change in resident memory during the workload.
  The 64 KiB run of SWS grew by 110 MiB in one run and by 6 MiB in the other;
  this is memory held by the Rust allocator for the messages in flight (up to
  32 MiB per the benchmark's window) and released lazily, not a per-message
  leak: the sustained-traffic test in `tests/reliability.test.js` sends 1.2
  million messages and 300 MiB through five connections and bounds the heap
  and resident memory of the process.

## What changed since the first 0.1.0 measurement

The first build of 0.1.0 was slower than `ws` for small messages (0.26x for
16-byte messages, 0.70x for 1 KiB), needed 88 µs for a round trip and
broadcast at 0.34x of `ws`. The release audit investigated and changed the
architecture; the ratios of the same workloads on the same kind of machine
are:

| Workload | First 0.1.0 build | Final 0.1.0 build |
|---|---:|---:|
| Throughput, 16 B messages | 0.26x | 1.74x |
| Throughput, 1 KiB messages | 0.70x | 1.23x |
| Throughput, 64 KiB messages | 3.61x | 4.11x |
| Throughput, 1 MiB messages | 3.22x | 5.08x |
| Round-trip latency, p50 | 88 µs (0.14x) | 53–58 µs (4.5x the latency of `ws`) |
| Broadcast to 200 clients | 0.34x | 1.01x |
| Connect, handshake, close (sequential) | 1.14x | 1.14x |
| Connect, handshake, close (500 in parallel) | 0.46x | 2.20x |

### How the cause was found

`node bench/probe.js` attributes the cost of a workload by reading the
kernel's accounting for the process (`/proc/self/io` and the context
switches of the threads) before and after it. On the first build every
message crossed between the JavaScript thread and a Rust thread in both
directions and became a separate native buffer object on the way. On this
machine one thread wake-up costs about 9 µs of CPU time, against which the
protocol work itself is negligible: `cargo run --release -p sws-core
--example engine_cost -- 16 200000` measures the complete engine (framing,
masking, validation, delivery) at **0.35 µs of CPU per 16-byte message** and
0.60 µs per 1 KiB message. The small-message cost was therefore almost
entirely hand-offs and allocations, not protocol work.

With the final build the probe shows for the 16-byte workload 0.012 thread
wake-ups and 0.007 write system calls per message (`ws`: 0.001 wake-ups but
0.35 write system calls), and for the latency workload exactly 4.0 wake-ups
per round trip against 0.03 for `ws`, which explains the remaining latency
gap.

### What was changed

- **Writes from the calling thread.** Small uncompressed frames (up to 64 KiB
  per batch) are written to the socket by the JavaScript thread at the end of
  the JavaScript turn, under a try-lock on the socket, instead of being handed
  to the engine first. Ordering, the closing state, the write-buffer limit and
  frames the engine still holds are respected: when any of them applies, the
  frames take the engine path as before. A partially written frame is
  completed by the engine.
- **One buffer per delivery.** Incoming messages are delivered in batches of
  up to 256 messages copied into one `Buffer` with an offsets array, instead of
  one napi buffer object per message.
- **Credits instead of blocking.** The engine hands a batch to JavaScript
  without waiting for the call and may have at most 8 batches in flight per
  connection; JavaScript reports what it consumed. Queues stay bounded.
- **Non-blocking engine writes.** Large or compressed writes are written in
  steps driven by socket writability while the engine keeps reading. This also
  removes a deadlock between two peers that send large volumes to each other
  at the same time.
- **One runtime.** Server-side engines used to run on the napi-rs runtime and
  their bridges on the SWS runtime, so every event crossed two schedulers; all
  engines now run on the SWS runtime.
- **Listen backlog.** The listener was created with the Rust standard
  library's fixed backlog of 128 and ignored the `backlog` option, so a burst
  of 500 connection attempts overflowed the accept queue: the kernel dropped
  the excess SYNs (`ListenOverflows` and `TCPSynRetrans` in `/proc/net/netstat`
  grew by about 800 and 660 during the run) and the affected clients retried a
  second later. With the configured backlog of 1024 applied, the same burst
  completes without a single drop; a regression test in
  `tests/reliability.test.js` bounds the time of the slowest handshake.

## Where SWS is still slower

- **Round-trip latency: 53–58 µs against 12 µs.** A round trip between two
  JavaScript handlers crosses between the threads four times (write, delivery,
  write, delivery); each crossing wakes a thread, and four wake-ups are about
  40–50 µs on this machine. `ws` runs the protocol on the JavaScript thread
  itself and needs no crossing. Applications that send one message and wait
  for its reply before sending the next get about four times the latency with
  SWS; applications with many messages or many connections in flight do not
  pay per message.
- **Broadcasting: on par with `ws`.** The fan-out itself is one native call,
  but each of the 200 clients still receives its messages as JavaScript
  events, which is the same work `ws` does. SWS is neither clearly faster nor
  slower here (0.96x and 1.05x in the two runs).
- **CPU time for medium messages.** At 1 KiB, SWS uses about 40 % more CPU
  time than `ws` for the same messages, spread over three threads.

## Choosing between them

- Move large payloads (tens of kilobytes or more) or many bytes per second:
  SWS is four to five times faster and leaves the JavaScript thread mostly
  free.
- Accept bursts of connections: SWS handles twice as many per second.
- Send one message and wait for its reply, repeatedly, with strict
  per-message latency requirements: `ws` answers about four times faster.
- Broadcast to many clients: expect no difference.

The machine has two CPUs, which lets SWS's runtime threads run in parallel
with JavaScript; on a single-core machine the advantage for large messages
can be expected to shrink. No other platform, Node.js version or `ws` version
was measured.

## Reproducing

```sh
npm install                 # installs ws for the comparison
npm run build:release       # builds the native addon
npm run bench               # about four minutes; prints the table above
npm run bench -- --quick    # smaller workload, about ten seconds
npm run bench -- --ws-first # runs ws first to check for order effects
npm run bench -- --only=connections   # one workload: throughput, latency, broadcast, connections
node bench/probe.js         # cost attribution: system calls, wake-ups, CPU per message
node bench/probe.js --latency
cargo run --release -p sws-core --example engine_cost -- 16 200000   # engine alone
node scripts/bench-table.js bench/results/<run>.json [more runs]      # the tables above
```

The raw results of every run are written to `bench/results/<timestamp>.json`
with the parameters, the CPU model and per-workload CPU and memory figures.
Run on an otherwise idle machine. The two final runs agreed to within a few
percent for most workloads, but not for all: the SWS 64 KiB throughput
differed by 13 %, the latency p99 by a factor of two and the parallel
connection rate by 25 %, and the broadcast ratio ranged from 0.89x to 1.09x
over the runs of the audit, so differences of that size are not significant.
`ws` itself varied between 700,820 and 796,875 msg/s for 16-byte messages
between the two final runs.
