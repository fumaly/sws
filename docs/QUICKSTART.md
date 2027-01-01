# Quick start

## Echo server

```js
const { WebSocketServer } = require('speedywebsockets');

const wss = new WebSocketServer({ port: 8080, perMessageDeflate: true });
wss.on('listening', () => console.log('listening on', wss.address()));
wss.on('connection', (ws, req) => {
  console.log('client connected from', req.socket.remoteAddress, req.url);
  ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary }));
  ws.on('close', (code) => console.log('client left', code));
});
```

## Client

```js
const WebSocket = require('speedywebsockets');

const ws = new WebSocket('wss://example.com/socket', {
  headers: { Authorization: 'Bearer token' },
  perMessageDeflate: true,
});
ws.on('open', () => ws.send('hello'));
ws.on('message', (data, isBinary) => {
  console.log(isBinary ? data : data.toString());
});
ws.on('error', (err) => console.error(err.message));
ws.on('close', (code) => console.log('closed', code));
```

## Attaching to an existing HTTP server

```js
const http = require('http');
const { WebSocketServer } = require('speedywebsockets');

const server = http.createServer((req, res) => res.end('http'));
const wss = new WebSocketServer({ server });
wss.on('connection', (ws) => ws.send('welcome'));
server.listen(8080);
```

## Next steps

- [Client guide](CLIENT.md): headers, subprotocols, proxies, redirects, TLS.
- [Server guide](SERVER.md): `verifyClient`, `handleProtocols`, `noServer`, limits.
- [Migrating from `ws`](MIGRATION.md) for the full option mapping.
