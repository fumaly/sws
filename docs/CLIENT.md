# Client guide

```js
const WebSocket = require('speedywebsockets');
const ws = new WebSocket(address, protocols, options);
```

`address` is a `ws://` or `wss://` URL (string or `URL`). `protocols` is a
subprotocol name or an array of names; `options` is described in
[CONFIGURATION.md](CONFIGURATION.md#client-options).

## Sending and receiving

```js
ws.send('text');
ws.send(Buffer.from([1, 2, 3]));                  // binary
ws.send(new Uint8Array([4, 5]));                   // typed arrays become binary
ws.send('x', { compress: false }, (err) => {});   // callback when written
ws.send('first part', { fin: false });             // start a fragmented message
ws.send('second part', { fin: true });             // finish it

ws.on('message', (data, isBinary) => { /* data is a Buffer by default */ });
ws.binaryType = 'arraybuffer';                      // binary data as ArrayBuffer
```

`bufferedAmount` reports bytes accepted by `send` but not yet written to the
socket. A `send` that would push it past `writeBufferLimit` (64 MiB by
default) throws synchronously with a `send buffer overflow` error; the
connection stays open and the application decides whether to retry, pause or
close it. Nothing is ever queued without bound. A peer that stops reading
altogether is disconnected after `writeTimeout` (30 s) with an `error` event
whose code is `SWS_ERR_WRITE_TIMEOUT`.

## Closing

```js
ws.close();                 // clean close, code 1000 implied by the peer convention
ws.close(1000, 'done');     // close handshake; the 'close' event follows
ws.terminate();             // drop the socket immediately; 'close' with 1006
```

Calling `close()` before the connection is open aborts the handshake and
emits `error` ("WebSocket was closed before the connection was established")
followed by `close` with code 1006, like `ws`.

## Ping and pong

```js
ws.ping('payload', (err) => {});   // callback when the ping was written
ws.on('pong', (data) => {});
ws.on('ping', (data) => {});       // pings are answered automatically
```

## Headers, authentication and subprotocols

```js
const ws = new WebSocket('wss://example.com', ['chat', 'superchat'], {
  headers: { 'X-Api-Key': 'secret', Cookie: 'session=1' },
  auth: 'user:password',            // basic Authorization header
  origin: 'https://example.com',
});
ws.on('open', () => console.log(ws.protocol)); // the subprotocol the server picked
```

Header names that belong to the handshake (`Host`, `Upgrade`, `Connection`,
`Sec-WebSocket-*`) cannot be overridden.

## TLS

```js
new WebSocket('wss://self-signed.example.com', { ca: fs.readFileSync('ca.pem') });
new WebSocket('wss://example.com', { rejectUnauthorized: false }); // testing only
```

Certificates are validated against the Mozilla root store bundled in the
addon plus any `ca` certificates you pass, using the hostname from the URL.

## Redirects

```js
new WebSocket('ws://example.com/old', { followRedirects: true, maxRedirects: 10 });
```

Redirects (3xx with a `Location` header) are followed up to `maxRedirects`
times. When a redirect changes the host, `Authorization` and `Cookie` headers
are dropped.

## Proxies

```js
new WebSocket('wss://example.com', { proxy: 'http://user:pass@proxy.internal:8080' });
```

HTTP CONNECT proxies are supported for `ws://` and `wss://` targets. This is an
SWS extension; with `ws` you would pass a custom `agent`.

## Cancellation

```js
const controller = new AbortController();
const ws = new WebSocket(url, { signal: controller.signal });
controller.abort(); // terminates the socket, also while still connecting
```

## Timeouts

`handshakeTimeout` (default 30 s) bounds DNS, TCP, TLS, proxy and the HTTP
exchange. `idleTimeout` and `heartbeatInterval`/`heartbeatTimeout` close
unresponsive connections; see [CONFIGURATION.md](CONFIGURATION.md).
