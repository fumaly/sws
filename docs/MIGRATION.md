# Migrating from `ws`

SWS follows the `ws` 8.x API. Most programs only change the import:

```diff
- const WebSocket = require('ws');
- const { WebSocketServer } = require('ws');
+ const WebSocket = require('speedywebsockets');
+ const { WebSocketServer } = require('speedywebsockets');
```

`WebSocket.Server`, `WebSocket.WebSocketServer`, `WebSocket.WebSocket` and
`createWebSocketStream` are available as aliases, as are the ready state
constants (`WebSocket.OPEN`, ...). The npm package name is `speedywebsockets`
even though the repository is called `sws`.

## What is supported

Constructor signatures (`(address)`, `(address, protocols)`,
`(address, options)`, `(address, protocols, options)`), `send` with options
and callbacks, `close`, `terminate`, `ping`, `pong`, `pause`/`resume`,
`bufferedAmount`, `readyState`, `url`, `protocol`, `extensions`, `binaryType`,
`upgradeReq`, the events `open`, `message`, `ping`, `pong`, `close`, `error`,
and `addEventListener`/`removeEventListener` with `ws`'s event objects.

`WebSocketServer` supports `port`, `host`, `backlog`, `server`, `noServer`,
`path`, `clientTracking`, `verifyClient` (sync and async), `handleProtocols`,
`headers`, `maxPayload`, `perMessageDeflate`, `skipUTF8Validation`, the events
`listening`, `connection`, `headers`, `error`, `close`, `wsClientError`,
`close(cb)`, `address()`, `shouldHandle()`, `handleUpgrade()` and
`handleProtocols()`.

## Intentional differences

| `ws` behaviour | SWS behaviour |
|---|---|
| `send()` queues data while connecting | `send()` throws `WebSocket is not open: readyState 0 (CONNECTING)` (same as `ws` 8). While closing or closed the callback receives the error. |
| `agent`, `createConnection`, `socket`, `checkServerIdentity`, `cert`/`key`/`pfx` and other TLS options | Not supported; passing them throws `WS_ERR_UNSUPPORTED_OPTION`. Use `proxy`, `ca` and `rejectUnauthorized`. |
| `binaryType = 'fragments'` | Not supported; throws. |
| `mask` option on `send`/`ping`/`pong` | Only the default (clients mask, servers never) is accepted. |
| `perMessageDeflate.concurrencyLimit` | Not supported; throws. Compression runs on the native runtime. |
| `https.createServer()` as `server` | Not supported (Node.js owns the TLS session). Use the standalone server with `tls: { key, cert }`. |
| `server`/`noServer` modes on Windows | Not supported: `new WebSocketServer({ server })` or `{ noServer: true }` throws `WS_ERR_UNSUPPORTED_OPTION` on Windows (socket descriptor takeover is Unix-only). Use the standalone server. |
| `new WebSocketServer({ port })` listens synchronously | `address()` returns `null` until the `listening` event, like `ws`. |
| `ws.Receiver`, `ws.Sender` | Not exported. |
| Unbounded send queue | `writeBufferLimit` (64 MiB): `send` throws once that many bytes are queued instead of buffering without bound. A peer that stops reading is disconnected after `writeTimeout`. |
| `perMessageDeflate.threshold` only applies without context takeover | The threshold applies in both modes. Messages at or above it are always sent compressed, even if compression makes them slightly larger, so that the sliding windows of both sides stay identical. Fragmented messages (`fin: false`) are sent uncompressed. |
| Messages received right before a protocol error can be answered | Same: the close frame waits (at most 100 ms) until the handlers for the preceding messages ran, so their replies are sent first. |
| Latency | `ws` processes frames on the JavaScript thread; SWS hands messages over from its runtime threads, which costs about 18 µs per message and direction on the reference machine. See [BENCHMARKS.md](BENCHMARKS.md). |
| No handshake timeout by default on the client | `handshakeTimeout` defaults to 30 s. |
| `ws.addEventListener('error', fn)` receives `{ error, message, type, target }` | Same. |
| `setOptions()` | Not supported. |

## New options

SWS adds `proxy`, `signal`, `writeBufferLimit`, `writeTimeout`, `idleTimeout`,
`heartbeatInterval`, `heartbeatTimeout` on both sides, and `maxConnections`,
`maxPendingHandshakes`, `handshakeTimeout`, `maxHeaderSize` and `tls` on the
server, plus `wss.broadcast()`. See [CONFIGURATION.md](CONFIGURATION.md).
