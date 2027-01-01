# Configuration reference

Unknown options throw a `WebSocketError` with code `WS_ERR_UNKNOWN_OPTION`;
options that `ws` accepts but SWS does not implement throw
`WS_ERR_UNSUPPORTED_OPTION`. Nothing is silently ignored.

## Client options

| Option | Default | Description |
|---|---|---|
| `headers` | `{}` | Extra request headers. Handshake headers cannot be overridden. |
| `protocols` (constructor argument) | `[]` | Subprotocols to offer. |
| `handshakeTimeout` | `30000` | Overall limit for the opening handshake in ms. `0` disables it. |
| `followRedirects` | `false` | Follow 3xx responses. |
| `maxRedirects` | `10` | Redirect limit. |
| `maxPayload` | `104857600` | Maximum received message size in bytes. |
| `perMessageDeflate` | `false` | `true` or an options object (see below). |
| `skipUTF8Validation` | `false` | Skip UTF-8 validation of text messages. Only with trusted peers. |
| `localAddress` | – | Source IP for the TCP connection. |
| `family` | `0` | `4` or `6` to restrict the address family. |
| `auth` | – | `user:password` for a basic `Authorization` header. |
| `origin` | – | `Origin` header. |
| `ca` | bundled roots | Additional PEM certificates to trust. |
| `rejectUnauthorized` | `true` | Set to `false` to disable certificate validation (testing only). |
| `signal` | – | `AbortSignal`; aborting terminates the socket. |
| `autoPong` | `true` | Answer pings with pongs automatically. With `false` the application replies itself from `ping` listeners. |
| `maxPendingAutoPongs` | `60` | Automatic pongs allowed to wait for the socket; further pings are left unanswered until they are written. `0` disables automatic pongs. |
| `maxFragments` | `1000000` | Maximum number of frames in one message; more closes the connection with 1009. (`ws` defaults to 16,384, which rejects Autobahn|Testsuite cases 9.3–9.4 that send 16,385 fragments.) |
| `closeTimeout` | `30000` | Milliseconds to wait for the peer's close frame after `close()` before giving up (close code 1006). |
| `allowSynchronousEvents` | – | Accepted for compatibility with `ws`; SWS never emits events synchronously either way. |
| `writeBufferLimit` | `67108864` | Maximum bytes accepted by `send` but not yet written. Going beyond it makes `send` throw instead of queueing without bound. |
| `writeTimeout` | `30000` | Drop a connection whose write stays pending this long (slow peer). |
| `idleTimeout` | `0` | Close connections silent for this many ms with code 1001. |
| `heartbeatInterval` | `0` | Send a ping every N ms. |
| `heartbeatTimeout` | interval | Drop connections that stay silent for this long after a ping. |
| `proxy` | – | `http://[user:pass@]host:port` HTTP CONNECT proxy (SWS extension). |

### `perMessageDeflate`

| Option | Default | Description |
|---|---|---|
| `threshold` | `1024` | Messages smaller than this are sent uncompressed. |
| `clientNoContextTakeover` | `false` | Reset the client's compression context per message. |
| `serverNoContextTakeover` | `false` | Reset the server's compression context per message. |
| `clientMaxWindowBits` | – | 9–15, requested client LZ77 window size. |
| `serverMaxWindowBits` | – | 9–15, requested server LZ77 window size. |

Decompressed messages are bounded by `maxPayload`, so a decompression bomb
closes the connection with code 1009 instead of exhausting memory.
`concurrencyLimit` is not supported and throws.

Notes on how messages are compressed:

- Messages below `threshold` are sent uncompressed. Messages at or above it
  are always sent compressed, even when compression makes them slightly
  larger: the payload already entered the LZ77 sliding window, so the peer's
  decompressor has to see it to stay in sync (RFC 7692). `ws` behaves the
  same way, but only applies its threshold when context takeover is disabled.
- `clientMaxWindowBits` and `serverMaxWindowBits` are honoured in both
  directions: the compressor never emits back-references beyond the
  negotiated window, and a peer that does so is disconnected with code 1007.
- Fragmented messages (`fin: false`) are sent uncompressed.

## Server options

| Option | Default | Description |
|---|---|---|
| `host` | `0.0.0.0` | Address to bind (standalone mode). |
| `port` | – | Port to bind; `0` picks a free port. |
| `backlog` | `1024` | Listen backlog: how many completed connections may wait to be accepted. A burst larger than this makes the kernel drop new connection attempts, which the clients retry after one second; raise it for servers that expect large bursts. |
| `server` | – | Existing `http.Server` to attach to. |
| `noServer` | `false` | Handle upgrades manually. |
| `path` | – | String (exact) or `RegExp` the request path must match. |
| `clientTracking` | `true` | Maintain `wss.clients`. |
| `verifyClient` | – | Synchronous or asynchronous acceptance check. |
| `handleProtocols` | first offered | Subprotocol selection. |
| `headers` | – | Extra headers for the `101` response. |
| `maxPayload` | `104857600` | Maximum received message size in bytes. |
| `perMessageDeflate` | `false` | Disabled by default. |
| `skipUTF8Validation` | `false` | Skip UTF-8 validation. |
| `autoPong`, `maxPendingAutoPongs`, `maxFragments`, `closeTimeout`, `allowSynchronousEvents` | as for the client | Applied to every accepted connection. |
| `maxConnections` | `0` (unlimited) | Refuse more simultaneous connections with `503`. |
| `maxPendingHandshakes` | `1024` | Refuse more in-flight handshakes with `429`. |
| `handshakeTimeout` | `10000` | Time to receive the HTTP request head. |
| `maxHeaderSize` | `16384` | Maximum HTTP request head size. |
| `tls` | – | `{ key, cert }` PEM strings for the standalone server (SWS extension). |
| `writeBufferLimit` | `67108864` | Per-connection send buffer limit; `send` throws beyond it. |
| `writeTimeout` | `30000` | Drop connections whose writes stay pending. |
| `idleTimeout` | `0` | Close idle connections with code 1001. |
| `heartbeatInterval` / `heartbeatTimeout` | `0` | Server-side heartbeat. |

## `send()` options

| Option | Default | Description |
|---|---|---|
| `binary` | `typeof data !== 'string'` | Send as a binary frame. |
| `compress` | `true` when negotiated | Compress this message when `perMessageDeflate` is active. |
| `fin` | `true` | `false` starts or continues a fragmented message. |
| `mask` | clients mask, servers do not | Only the default is accepted. |

## How writes reach the socket

`send()` validates the data, reserves room in the write buffer and puts the
frame in a per-connection outbox; `bufferedAmount` includes it at once. At
the end of the current JavaScript turn (or earlier once the outbox holds
256 frames or 64 KiB) the outbox is handed to the native layer in one call:

- When nothing else is queued for the connection, the frames are
  uncompressed and together at most 64 KiB, and the socket accepts them,
  they are written to the socket from the calling thread in one system
  call. No engine thread wakes up and `bufferedAmount` drops to the previous
  value before the call returns.
- Otherwise the batch is queued for the connection's engine thread, which
  compresses, masks and writes it. Frames always leave in the order they
  were requested, whichever path they take.

Callbacks passed to `send`, `ping` and `pong` run on the next tick after the
frame reached the socket (or with an error if the connection ended first).
`close()` writes everything requested before it ahead of the close frame;
`terminate()` discards what was not written and fails its callbacks.

## Fixed internal limits

These bounds are not configurable; they protect the process regardless of
application code.

| Limit | Value | Effect |
|---|---|---|
| Inbound buffer per connection | 4 MiB | Received messages waiting for JavaScript never exceed this. When it is exhausted the connection stops reading from the socket, which slows down the peer through TCP backpressure. A single message larger than the limit is still delivered on its own. |
| Events queued for JavaScript | 1024 events, 8 batches | Messages are handed over in batches of at most 256; at most 8 batches may wait for the JavaScript thread before it reports having handled them. |
| Frames written from the calling thread | 64 KiB per batch | Larger batches, compressed frames and TLS connections always go through the engine thread. |
| Control frame payload | 125 bytes | RFC 6455 limit; larger frames fail the connection. |
| Close reason | 123 bytes | Longer reasons are truncated. |
| Linger after close | 3 s | Time waited for the peer to close its side after the handshake. |
