# Server guide

```js
const { WebSocketServer } = require('speedywebsockets');
const wss = new WebSocketServer(options, (ws, req) => { /* optional connection callback */ });
```

## Modes of operation

| Mode | Options | Notes |
|---|---|---|
| Standalone | `{ port }` | SWS owns the listening socket. TLS with `tls: { key, cert }`. |
| Existing HTTP server | `{ server: http.createServer() }` | SWS handles the server's `upgrade` events. Plain HTTP only. |
| Manual | `{ noServer: true }` | You call `wss.handleUpgrade(req, socket, head, cb)` yourself. Plain HTTP only. |

The `server` and `noServer` modes take over the client socket's descriptor from
Node.js and therefore work on Unix systems (Linux, macOS). On Windows the
constructor refuses them with `WS_ERR_UNSUPPORTED_OPTION`, because Node.js
does not expose socket descriptors there; use the standalone server instead.
(No Windows binary was built or tested for 0.1.0; see PLATFORMS.md.) HTTPS termination by Node.js is not supported in these
modes because Node.js owns the TLS session; use the standalone server with
the `tls` option instead.

## Events

```js
wss.on('listening', () => {});
wss.on('connection', (ws, req) => {});            // req: http.IncomingMessage or a plain object in standalone mode
wss.on('headers', (headers) => { headers.push('Set-Cookie: a=1'); }); // modify the 101 response headers
wss.on('error', (err) => {});                     // listener errors, e.g. EADDRINUSE
wss.on('wsClientError', (err, socket, req) => {}); // a client failed the handshake
wss.on('tlsClientError', (err) => {});            // a client failed the TLS handshake
wss.on('close', () => {});
```

## Verifying clients

```js
const wss = new WebSocketServer({
  port: 8080,
  verifyClient: (info) => info.origin === 'https://example.com',
  // Asynchronous form:
  // verifyClient: (info, cb) => cb(isAllowed(info), 403, 'Forbidden', { 'X-Reason': 'origin' }),
});
```

`info` has `{ origin, secure, req }`. A rejected client receives an HTTP
response (`401 Unauthorized` by default).

## Subprotocols

```js
const wss = new WebSocketServer({
  port: 8080,
  handleProtocols: (protocols, request) => (protocols.includes('v2.json') ? 'v2.json' : false),
});
```

Without `handleProtocols` the first protocol offered by the client is selected,
like `ws`.

## Limits

```js
const wss = new WebSocketServer({
  port: 8080,
  maxPayload: 1024 * 1024,     // reject messages above 1 MiB with close code 1009
  maxConnections: 10000,       // answer 503 beyond 10 000 simultaneous connections
  maxPendingHandshakes: 1024,  // answer 429 when too many handshakes are in flight
  handshakeTimeout: 10_000,    // drop clients that do not send their request head in time
  idleTimeout: 300_000,        // close connections silent for 5 minutes (code 1001)
  heartbeatInterval: 30_000,   // ping every 30 s
  heartbeatTimeout: 30_000,    // drop clients that stay silent for a ping period
});
```

## Broadcasting

```js
for (const client of wss.clients) client.send(data); // like ws
wss.broadcast(data, { binary: true });               // SWS extension: one native call
```

## Shutting down

```js
wss.close(() => console.log('all connections closed'));
```

`close()` stops accepting connections and closes every tracked client with
code 1001. The callback (and the `close` event) fire once the last client has
finished its closing handshake.
