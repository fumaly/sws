# API reference

The TypeScript declarations in `index.d.ts` are the authoritative reference;
this page summarises them.

## `WebSocket`

```ts
new WebSocket(address: string | URL, options?: WebSocketInitOptions)
new WebSocket(address: string | URL, protocols?: string | string[], options?: WebSocketInitOptions)
```

| Member | Description |
|---|---|
| `readyState` | `CONNECTING` (0), `OPEN` (1), `CLOSING` (2), `CLOSED` (3) |
| `url`, `protocol`, `extensions` | Values negotiated during the handshake. |
| `bufferedAmount` | Bytes queued for sending but not yet written. |
| `binaryType` | `'nodebuffer'` (default) or `'arraybuffer'`. |
| `isPaused` | Whether `pause()` is in effect. |
| `upgradeReq` | Server-side connections: the handshake request. |
| `send(data, options?, callback?)` | Send a message. The callback receives an error if the frame was not written. |
| `close(code?, data?)` | Start the closing handshake. Codes 1000–1014 (except 1004–1006) and 3000–4999. |
| `terminate()` | Drop the socket. |
| `ping(data?, mask?, callback?)`, `pong(...)` | Control frames; payload at most 125 bytes. |
| `pause()`, `resume()` | Buffer incoming messages in memory until resumed. |

### Events

| Event | Arguments |
|---|---|
| `open` | – |
| `message` | `(data: Buffer | ArrayBuffer, isBinary: boolean)` |
| `ping`, `pong` | `(data: Buffer)` |
| `close` | `(code: number, reason: Buffer)` |
| `error` | `(err: WebSocketError)`; `err.code` is one of the codes below. |

Close code 1005 means the peer sent no status code, 1006 an abnormal closure
(network failure, protocol error or `terminate()`).

### Error codes

`WS_ERR_NOT_OPEN`, `WS_ERR_INVALID_URL`, `WS_ERR_INVALID_SUBPROTOCOL`,
`WS_ERR_CLOSED_ABNORMALLY`, `WS_ERR_HANDSHAKE_TIMEOUT`,
`WS_ERR_UNEXPECTED_RESPONSE`, `WS_ERR_INVALID_RESPONSE_HEADERS`,
`WS_ERR_TLS`, `WS_ERR_CONNECTION_ERROR`, `WS_ERR_INVALID_OPCODE`,
`WS_ERR_INVALID_CONTROL_TOO_LARGE`, `WS_ERR_INVALID_MASK`,
`WS_ERR_INVALID_RSV_BITS`, `WS_ERR_INVALID_UTF8`,
`WS_ERR_UNSUPPORTED_MESSAGE_LENGTH`, `WS_ERR_INVALID_CLOSE_CODE`,
`WS_ERR_INVALID_PAYLOAD_DATA`, `WS_ERR_SOCKET`, `WS_ERR_SOCKET_CLOSED`,
`WS_ERR_SEND_ABORTED`, `WS_ERR_UNSUPPORTED_OPTION`, `WS_ERR_UNKNOWN_OPTION`,
`WS_ERR_INVALID_OPTIONS`, `WS_ERR_SERVER`, `WS_ERR_HANDSHAKE_REJECTED`,
`SWS_ERR_WRITE_TIMEOUT`, `SWS_ERR_NATIVE_BINDING_NOT_FOUND`.

## `WebSocketServer`

```ts
new WebSocketServer(options: ServerOptions, callback?: (ws, req) => void)
```

| Member | Description |
|---|---|
| `clients` | `Set<WebSocket>` of connected clients, or `null` with `clientTracking: false`. |
| `address()` | `{ address, family, port }` or `null` before `listening` / after `close`. |
| `close(callback?)` | Stop accepting and close every client with 1001. |
| `handleUpgrade(req, socket, head, callback?)` | Upgrade a request in `noServer` mode. |
| `shouldHandle(req)` | Applies the `path` option. |
| `handleProtocols(protocols, request)` | Default subprotocol selection. |
| `broadcast(data, options?)` | Send to all tracked clients; returns the number of recipients. |

### Events

`listening`, `connection(ws, req)`, `headers(string[])`, `error(err)`,
`wsClientError(err, socket, req)`, `tlsClientError(err)`, `close()`.

## `createWebSocketStream(ws, options?)`

Returns a `Duplex` stream: writes become WebSocket messages, messages become
readable data.

## `WebSocketError`

`Error` subclass with a `code` property; all errors emitted by SWS are instances.
