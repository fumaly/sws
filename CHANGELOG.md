# Changelog

## 0.1.0

Initial release.

- RFC 6455 WebSocket client and server with a Rust protocol engine.
- `permessage-deflate` (RFC 7692) with bounded decompression.
- `ws`-compatible JavaScript API and TypeScript declarations.
- Standalone, `server` and `noServer` server modes; standalone TLS.
- HTTP CONNECT proxy support, redirects, AbortSignal, heartbeat and idle timeouts.
- Resource limits: payload, fragments, headers, write buffer, connections, handshakes.
- Prebuilt native packages; see PLATFORMS.md for the targets that were built and tested.
- Performance: small frames are written from the calling thread without waking the
  engine, events are delivered in batches of up to 256 messages in one buffer, and
  the engine keeps reading while large writes are in progress (fixes a deadlock
  between peers that send large volumes to each other).
- `ws` 8.18+ options `autoPong`, `maxPendingAutoPongs`, `maxFragments`,
  `closeTimeout` and `allowSynchronousEvents`, and the `redirect` and
  `unexpected-response` events.
- Prebuilt packages for x86_64 Linux with glibc and with musl (Alpine).
- Fixed during the release audit: the `backlog` option was parsed but not
  applied, so the listener used the Rust standard library's fixed backlog of
  128 and a burst of concurrent connections lost connection attempts to a
  listen queue overflow (500 parallel connections: 1,500–1,900 per second with
  some clients delayed by a second, 7,500–8,100 per second after the fix).
- Fixed during the release audit: closing a server before its listener was
  bound left the listening socket and the server's runtime task alive and
  announced `listening` after `close`.
- On Windows the `server` and `noServer` options are refused when the server
  is created (`WS_ERR_UNSUPPORTED_OPTION`) instead of failing per connection.
- `npm run test:install` publishes to a registry inside the script and installs
  from it into an empty directory (CommonJS, ESM, TypeScript).
