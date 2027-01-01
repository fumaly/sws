# Compatibility report

SWS targets the documented API of `ws` 8.x (verified against 8.23.4). This
report is verified by the test suite (`tests/api.test.js`,
`tests/compat.test.js`, `tests/interop.test.js`); see
[../autobahn/README.md](../autobahn/README.md) for protocol fuzzing results.

## Verified against `ws` (interop tests)

| Direction | Scenario | Result |
|---|---|---|
| SWS client → `ws` server | text, binary, unicode and 70 KiB messages echoed, with and without `permessage-deflate` | pass |
| SWS client → `ws` server | server-initiated close with custom code and reason | pass |
| `ws` client → SWS server | same payload matrix, with and without `permessage-deflate` | pass |
| `ws` client → SWS server | subprotocol negotiation, custom headers, ping/pong payloads | pass |
| `ws` client → SWS server | server-initiated `close(1001, 'going')` and `terminate()` | pass |
| `ws` client → SWS TLS server | certificate validation with `ca` | pass |
| SWS ↔ SWS | 4 MiB random binary payload with compression | pass |

## JavaScript API coverage

| `ws` API | SWS | Notes |
|---|---|---|
| `new WebSocket(address[, protocols][, options])` | yes | string or URL |
| `send(data[, options][, callback])` | yes | `binary`, `compress`, `fin`, `mask` |
| `close([code[, reason]])`, `terminate()` | yes | |
| `ping`, `pong` | yes | callbacks fire when written |
| `bufferedAmount`, `readyState`, `url`, `protocol`, `extensions` | yes | |
| `binaryType` | partial | `nodebuffer`, `arraybuffer`; not `fragments` |
| `pause()`, `resume()` | yes | |
| `on/once/off`, `addEventListener`, `removeEventListener` | yes | `ws` event objects |
| `WebSocket.OPEN` and friends | yes | |
| `createWebSocketStream` | yes | |
| `unexpected-response` event | yes | `request` and `response` are plain objects, not `http.ClientRequest` / `http.IncomingMessage`; without a listener an `error` is emitted, like `ws` |
| `redirect` event | yes | `terminate()` from a listener stops following; `url` reflects the final address |
| `WebSocketServer` options | partial | see below |
| `wss.clients`, `close(cb)`, `address()`, `handleUpgrade`, `shouldHandle`, `handleProtocols` | yes | |
| `verifyClient` (sync + async), `handleProtocols` option | yes | |
| `headers` event | yes | listeners may append headers |
| `wsClientError`, `tlsClientError` events | yes | |
| `Receiver`, `Sender`, `setOptions` | no | |

### Client options

Supported: `headers`, `protocols`, `handshakeTimeout`, `followRedirects`,
`maxRedirects`, `maxPayload`, `perMessageDeflate`, `skipUTF8Validation`,
`localAddress`, `family`, `auth`, `origin`, `ca`, `rejectUnauthorized`,
`signal`, `autoPong`, `maxPendingAutoPongs`, `maxFragments`,
`closeTimeout`.

Accepted with no effect: `allowSynchronousEvents` (either value). SWS never
emits `message`, `ping` or `pong` synchronously, which is what `false`
asks for; `true` keeps the `ws` default for compatibility.

Not supported (throw): `agent`, `createConnection`, `socket`,
`protocolVersion`, `generateMask`, `finishRequest`, `maxBufferedChunks`
(messages are bounded by `maxPayload` instead), `host`, `port`, `path` (use
the URL), `checkServerIdentity`, `cert`, `key`, `pfx`, `passphrase`,
`ciphers`, `servername`, `minVersion`, `maxVersion`, `sigalgs`,
`ALPNProtocols`, `honorCipherOrder`, `ecdhCurve`, `session`.

### Server options

Supported: `host`, `port`, `backlog`, `server`, `noServer`, `path`, `maxPayload`,
`perMessageDeflate`, `skipUTF8Validation`, `clientTracking`, `verifyClient`,
`handleProtocols`, `headers`, `autoPong`, `maxPendingAutoPongs`,
`maxFragments`, `closeTimeout`; `allowSynchronousEvents` is accepted as for
the client.

Not supported (throw): `WebSocket` (connections always use the SWS
`WebSocket` class), `maxBufferedChunks`; `https.Server` as `server` (use the
standalone `tls` option); `server` / `noServer` on Windows, where the
constructor throws `WS_ERR_UNSUPPORTED_OPTION` with a message that points to
the standalone server (see [PLATFORMS.md](PLATFORMS.md)).

## Protocol

RFC 6455 is implemented in full: framing, masking, fragmentation, control
frames, close handshake, UTF-8 validation, reserved bits and opcode checks,
minimal length encoding, payload limits. RFC 7692 `permessage-deflate` with
context takeover and window bit negotiation (9–15) is implemented with a hard
bound on decompressed size.

Details of the compression implementation:

- Negotiated window sizes (`client_max_window_bits`, `server_max_window_bits`,
  9–15) are enforced by the compressor itself (zlib-rs), so back-references
  never exceed the window the peer announced. A peer that exceeds the window
  it announced is disconnected with code 1007.
- Messages at or above `threshold` are always sent compressed, even when
  that is slightly larger than the raw payload; this keeps the sliding window
  of both sides identical (see [CONFIGURATION.md](CONFIGURATION.md)).
- `*_no_context_takeover` is honoured in both directions: the compression
  context is reset before every message, and the peer's context is reset
  before every message it sends.

The Autobahn|Testsuite results, including the exact counts, are published in
[../autobahn/README.md](../autobahn/README.md).
