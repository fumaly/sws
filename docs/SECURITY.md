# Security considerations

## Defaults that protect you

- **Certificate validation** is always on for `wss://` unless you pass
  `rejectUnauthorized: false`. The bundled Mozilla root store is used unless
  you pass `ca`. The addon does not use OpenSSL or the system trust store, so
  `NODE_EXTRA_CA_CERTS` is not honoured; pass those certificates with `ca`.
- **Payload limits**: `maxPayload` (100 MiB) bounds every message, including
  the decompressed size of `permessage-deflate` messages, so decompression
  bombs are rejected with close code 1009. The number of fragments per message
  is bounded as well.
- **Header limits**: HTTP request and response heads are limited to 16 KiB.
- **Write buffer limits**: each connection buffers at most `writeBufferLimit`
  bytes (64 MiB) of outgoing data; `send` throws beyond it instead of
  queueing without bound. The limit covers frames queued for the engine and
  frames written directly from the JavaScript thread alike. A peer that
  stops reading is disconnected after `writeTimeout` (30 s) with an error.
- **No write/read deadlock**: writes proceed only as fast as the socket
  accepts them while the engine keeps reading, so two peers that send large
  volumes to each other at the same time cannot block each other (an echo
  server returning a 50 MiB burst completes; before this it stalled
  forever). `ws` avoids the same situation only by buffering such writes in
  memory without limit.
- **Ping floods**: at most `maxPendingAutoPongs` (60) automatic pongs wait
  for the socket; further pings are left unanswered until they are written.
- **Read buffer limits**: at most 4 MiB of received messages are buffered per
  connection while JavaScript has not consumed them yet. A slow consumer
  therefore applies TCP backpressure to its peer instead of growing the
  process's memory, however large or numerous the incoming messages are.
- **Connection limits**: `maxConnections` (unlimited by default) and
  `maxPendingHandshakes` (1024) bound concurrent sockets and handshakes.
- **Handshake timeouts**: the server drops clients that do not send their
  request head within 10 s; the client gives up after 30 s.
- **Input validation**: reserved bits, opcodes, minimal length encoding,
  masking rules, close codes, UTF-8 and control frame sizes are checked, and
  header values from `headers` options cannot inject CR/LF.
- **Panic containment**: a panic inside the Rust engine ends only that
  connection (reported as an `error` event) and never aborts the Node.js
  process.

## Recommendations

- Set `maxPayload` to the largest message your application actually needs.
- Set `maxConnections` to what your deployment can serve.
- Enable `idleTimeout` and/or `heartbeatInterval` on internet-facing servers.
- Use `verifyClient` for authentication and origin checks; SWS passes the
  `Origin` header and the request to your callback before the upgrade.
- Do not disable `rejectUnauthorized` outside tests.

## Audit notes (0.1.0)

Reviewed during the production readiness audit, with regression tests in
`tests/reliability.test.js`, `tests/compat.test.js` and `tests/stress.test.js`:

- Socket lifecycle: 1,500 connect/close cycles leave no file descriptors,
  clients or threads behind; `close()` of a server while clients keep
  connecting ends every connection; memory stays flat over 1.2 million
  messages and 300 MiB of traffic.
- Ordering: frames leave in the order requested whichever path they take
  (calling thread or engine); a reply to a message that arrived together
  with the peer's close frame is written before the echoed close frame
  (Autobahn cases 3.2, 4.1.5, 4.2.4, 4.2.5, 5.15).
- Malformed frames: RFC 6455 validation is exercised by 81 Rust unit tests
  and all 517 Autobahn cases in four configurations.
- Cancellation: `AbortSignal`, `terminate()` during the handshake and
  `terminate()` from a `redirect` listener all end the connection without
  leaking it.
- Threads: every engine runs on the one SWS runtime together with its
  bridge (server-side engines previously landed on napi-rs's runtime, which
  crossed two schedulers per event).
- Connection bursts: the listener is created with the configured `backlog`
  (1024 by default). It used to have the Rust standard library's fixed backlog
  of 128, so a burst of 500 connection attempts overflowed the listen queue and
  the kernel dropped the excess SYNs, which the clients retried one second
  later. A regression test opens 500 connections at once and bounds the time
  of the slowest handshake.
- Early shutdown: a server closed before its listener was bound kept the
  listening socket and its runtime task alive and announced `listening` after
  `close`; it now releases the listener as soon as the bind completes.
- Not covered: TLS client certificates, the system trust store, and
  Windows/macOS runtime behaviour (no binary was produced there; see
  PLATFORMS.md).

## Reporting a vulnerability

Please report security issues privately through GitHub security advisories on
`fumaly/sws`. You can expect an initial response within a few days.
