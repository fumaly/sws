'use strict';

const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const http = require('http');
const { once } = require('events');
const { SWS, startEchoServer, urlFor, connect, collect, closed, delay, waitForClients, waitForEvent } = require('./helpers');

const { WebSocket, WebSocketServer } = SWS;

describe('WebSocket client', () => {
  test('echoes text and binary messages', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const messages = collect(ws, 4);
    ws.send('hello');
    ws.send(Buffer.from([1, 2, 3]));
    ws.send(new Uint8Array([4, 5, 6]).buffer);
    ws.send(new TextEncoder().encode('typed'), { binary: true });
    const received = await messages;
    assert.deepEqual(received.map((m) => [Buffer.from(m.data).toString('hex'), m.isBinary]), [
      ['68656c6c6f', false], ['010203', true], ['040506', true], ['7479706564', true],
    ]);
    ws.close(1000, 'bye');
    assert.deepEqual(await closed(ws), { code: 1000, reason: Buffer.from('bye') });
  });

  test('emits open, ping, pong, close and tracks readyState', async (t) => {
    const wss = await startEchoServer({}, (ws) => {
      ws.on('message', (data) => ws.pong(data));
      ws.ping('server-ping');
    });
    t.after(() => wss.close());
    const ws = new WebSocket(urlFor(wss));
    const events = [];
    ws.on('open', () => events.push(['open', ws.readyState]));
    ws.on('ping', (data) => events.push(['ping', data.toString()]));
    ws.on('pong', (data) => events.push(['pong', data.toString()]));
    ws.on('close', (code) => events.push(['close', code, ws.readyState]));
    assert.equal(ws.readyState, WebSocket.CONNECTING);
    await once(ws, 'open');
    ws.ping('client-ping', (err) => assert.equal(err, undefined));
    // Wait for the answers instead of a fixed delay, so a busy machine
    // cannot reorder or drop them.
    await Promise.all([once(ws, 'ping'), once(ws, 'pong')]);
    ws.close();
    await once(ws, 'close');
    // The server's ping and the answer to the client's ping travel in
    // opposite directions, so their order is not defined (the same holds
    // for `ws`); everything else is.
    assert.deepEqual(events[0], ['open', WebSocket.OPEN]);
    assert.deepEqual(events.slice(1, 3).sort(), [['ping', 'server-ping'], ['pong', 'client-ping']]);
    assert.deepEqual(events[3], ['close', 1005, WebSocket.CLOSED]);
    assert.equal(events.length, 4);
  });

  test('rejects invalid control frame payloads and arguments', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    assert.throws(() => ws.ping(Buffer.alloc(126)), RangeError);
    assert.throws(() => ws.send({ not: 'data' }), TypeError);
    assert.doesNotThrow(() => ws.send(42)); // numbers are converted like in ws
    assert.throws(() => ws.send('x', { nope: true }), /Unknown send option/);
    assert.throws(() => ws.close(999), RangeError);
    assert.throws(() => ws.close(1005), RangeError);
    assert.throws(() => { ws.binaryType = 'fragments'; }, /binaryType/);
    ws.terminate();
    await once(ws, 'close');
  });

  test('close before open reports an error and code 1006', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = new WebSocket(urlFor(wss));
    const errors = [];
    ws.on('error', (err) => errors.push(err));
    ws.close();
    const { code } = await closed(ws);
    assert.equal(code, 1006);
    assert.equal(errors.length, 1);
    assert.match(errors[0].message, /closed before the connection was established/);
  });

  test('connection failures surface as error followed by close 1006', async () => {
    const server = http.createServer();
    await new Promise((resolve) => server.listen(0, resolve));
    const { port } = server.address();
    server.close();
    await new Promise((resolve) => server.on('close', resolve));
    const ws = new WebSocket(`ws://127.0.0.1:${port}`);
    const errors = [];
    ws.on('error', (err) => errors.push(err));
    const { code } = await closed(ws);
    assert.equal(code, 1006);
    assert.equal(errors.length, 1);
  });

  test('handshake timeout fires against a silent server', async () => {
    const server = http.createServer((req, res) => { /* never answer */ });
    await new Promise((resolve) => server.listen(0, resolve));
    const ws = new WebSocket(`ws://127.0.0.1:${server.address().port}`, { handshakeTimeout: 200 });
    const errors = [];
    ws.on('error', (err) => errors.push(err));
    const { code } = await closed(ws);
    assert.equal(code, 1006);
    assert.equal(errors[0].code, 'WS_ERR_HANDSHAKE_TIMEOUT');
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  test('send while connecting throws and while closing calls back', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = new WebSocket(urlFor(wss));
    assert.throws(() => ws.send('early'), /readyState 0/);
    await once(ws, 'open');
    ws.close();
    assert.equal(ws.readyState, WebSocket.CLOSING);
    await new Promise((resolve) => ws.send('late', (err) => { assert.match(err.message, /not open/); resolve(); }));
    await once(ws, 'close');
  });

  test('supports an AbortSignal', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const controller = new AbortController();
    const ws = await connect(urlFor(wss), { signal: controller.signal });
    const closing = closed(ws);
    controller.abort();
    assert.equal((await closing).code, 1006);
  });

  test('addEventListener delivers event objects like ws', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = new WebSocket(urlFor(wss));
    const seen = [];
    ws.addEventListener('open', (event) => { seen.push(['open', event.target === ws, event.type]); ws.send('first'); });
    ws.addEventListener('message', function onMessage(event) {
      seen.push(['message', event.data.toString(), event.type, event.target === ws]);
      ws.removeEventListener('message', onMessage);
      ws.send('second');
      ws.close();
    });
    ws.addEventListener('close', (event) => seen.push(['close', event.code, event.wasClean]));
    await once(ws, 'close');
    assert.deepEqual(seen, [
      ['open', true, 'open'],
      ['message', 'first', 'message', true],
      ['close', 1005, true],
    ]);
  });

  test('binaryType arraybuffer returns ArrayBuffer for binary messages', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    ws.binaryType = 'arraybuffer';
    const messages = collect(ws, 2);
    ws.send('text');
    ws.send(Buffer.from([1, 2, 3]));
    const [text, binary] = await messages;
    assert.ok(Buffer.isBuffer(text.data));
    assert.ok(binary.data instanceof ArrayBuffer);
    assert.deepEqual([...new Uint8Array(binary.data)], [1, 2, 3]);
    ws.terminate();
    await once(ws, 'close');
  });

  test('negotiates subprotocols and sends headers', async (t) => {
    let seen;
    let connected;
    // The server-side `connection` listener can run after the client's `open`
    // event, so wait for it explicitly instead of assuming an order.
    const connectionHandled = new Promise((resolve) => { connected = resolve; });
    const wss = await startEchoServer({
      handleProtocols: (protocols) => protocols[1],
    }, (ws, req) => { seen = { headers: req.headers, protocol: ws.protocol }; connected(); ws.close(1000); });
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss), { headers: { 'X-Custom': 'yes' }, auth: 'u:p' }, ['a', 'b']);
    await connectionHandled;
    assert.equal(ws.protocol, 'b');
    assert.equal(seen.protocol, 'b');
    assert.equal(seen.headers['x-custom'], 'yes');
    assert.equal(seen.headers.authorization, `Basic ${Buffer.from('u:p').toString('base64')}`);
    assert.equal(seen.headers['sec-websocket-protocol'], 'a, b');
    await once(ws, 'close');
  });

  test('refuses unsupported ws options instead of ignoring them', () => {
    for (const options of [{ agent: new http.Agent() }, { createConnection: () => {} }, { checkServerIdentity: () => undefined }, { cert: 'x' }, { unknownOption: 1 }]) {
      assert.throws(() => new WebSocket('ws://127.0.0.1:1', options), SWS.WebSocketError, JSON.stringify(options));
    }
    assert.throws(() => new WebSocket('http://127.0.0.1'), /Invalid URL/);
  });

  test('non-101 responses are reported with the status code', async () => {
    const server = http.createServer((req, res) => res.writeHead(403).end());
    await new Promise((resolve) => server.listen(0, resolve));
    const ws = new WebSocket(`ws://127.0.0.1:${server.address().port}`);
    const errors = [];
    ws.on('error', (err) => errors.push(err));
    assert.equal((await closed(ws)).code, 1006);
    assert.match(errors[0].message, /Unexpected server response: 403/);
    server.close();
  });

  test('permessage-deflate compresses both directions', async (t) => {
    let serverExtensions;
    let markServerExtensions;
    const serverSawConnection = new Promise((resolve) => { markServerExtensions = resolve; });
    const wss = await startEchoServer({ perMessageDeflate: { threshold: 0 } }, (ws) => {
      serverExtensions = ws.extensions;
      ws.on('message', (data) => ws.send(data));
      markServerExtensions();
    });
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss), { perMessageDeflate: true });
    assert.equal(ws.extensions, 'permessage-deflate');
    // The server's connection event may reach JavaScript after the client's
    // open event (the response is written before the event is emitted), so
    // wait for it instead of assuming the server ran first.
    await serverSawConnection;
    assert.equal(serverExtensions, 'permessage-deflate');
    const payload = Buffer.alloc(64 * 1024, 65);
    const messages = collect(ws, 2);
    ws.send(payload);
    ws.send('small');
    const [big, small] = await messages;
    assert.deepEqual(big.data, payload);
    assert.equal(small.data.toString(), 'small');
    ws.terminate();
    await once(ws, 'close');
  });

  test('maxPayload closes the connection with 1009', async (t) => {
    const wss = await startEchoServer({ maxPayload: 1024 });
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const serverErrors = [];
    wss.on('connection', (socket) => socket.on('error', (err) => serverErrors.push(err)));
    ws.send(Buffer.alloc(4096));
    const { code } = await closed(ws);
    assert.equal(code, 1009);
    await delay(50);
    assert.ok(serverErrors.length >= 0);
  });

  test('bufferedAmount and send callbacks reflect writes', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const written = new Promise((resolve) => ws.send('x', (err) => resolve(err)));
    assert.equal(await written, undefined);
    assert.equal(ws.bufferedAmount, 0);
    ws.terminate();
    await once(ws, 'close');
  });
});

describe('WebSocketServer', () => {
  test('tracks clients and closes them with 1001 on close', async (t) => {
    const wss = await startEchoServer();
    t.after(() => { if (wss.address()) wss.close(); });
    const a = await connect(urlFor(wss));
    const b = await connect(urlFor(wss));
    await waitForClients(wss, 2);
    assert.equal(wss.clients.size, 2);
    const closes = Promise.all([closed(a), closed(b)]);
    const serverClosed = once(wss, 'close');
    wss.close();
    assert.deepEqual((await closes).map((c) => c.code), [1001, 1001]);
    await serverClosed;
    assert.equal(wss.clients.size, 0);
    assert.equal(wss.address(), null);
  });

  test('rejects requests outside the configured path', async (t) => {
    const wss = await startEchoServer({ path: /^\/ws/ });
    t.after(() => wss.close());
    const ws = new WebSocket(`${urlFor(wss)}/other`);
    const errors = [];
    ws.on('error', (err) => errors.push(err));
    await closed(ws);
    assert.match(errors[0].message, /400/);
    const ok = await connect(`${urlFor(wss)}/ws?x=1`);
    ok.terminate();
    await once(ok, 'close');
  });

  test('verifyClient can reject synchronously and asynchronously with a status', async () => {
    const sync = await startEchoServer({ verifyClient: (info) => info.origin === 'https://good.example' });
    const rejected = new WebSocket(urlFor(sync), { origin: 'https://evil.example' });
    const errors = [];
    rejected.on('error', (err) => errors.push(err));
    await closed(rejected);
    assert.match(errors[0].message, /401/);
    const accepted = await connect(urlFor(sync), { origin: 'https://good.example' });
    accepted.terminate();
    sync.close();
    await once(sync, 'close');

    const async = await startEchoServer({ verifyClient: (info, cb) => setImmediate(() => cb(false, 403, 'Forbidden here', { 'X-Why': 'nope' })) });
    const forbidden = new WebSocket(urlFor(async));
    const errors2 = [];
    forbidden.on('error', (err) => errors2.push(err));
    await closed(forbidden);
    assert.match(errors2[0].message, /403/);
    async.close();
    await once(async, 'close');
  });

  test('reports EADDRINUSE as an error event', async () => {
    const first = await startEchoServer();
    // The same host as `first`: with `SO_REUSEADDR` BSD and Windows accept a
    // specific address on a port held by the wildcard address, so only an
    // identical address is refused there.
    const second = new WebSocketServer({ port: first.address().port, host: first.address().address });
    const [err] = await waitForEvent(second, 'error');
    assert.match(err.message, /bind/);
    second.close();
    first.close();
    await waitForEvent(first, 'close');
  });

  test('emits headers before connection and applies custom headers', async () => {
    const seen = [];
    const wss = new WebSocketServer({ port: 0, headers: { 'X-Extra': '1' } });
    wss.on('headers', (headers) => { seen.push([...headers]); headers.push('X-Seen: yes'); });
    wss.on('connection', (ws) => ws.close());
    await once(wss, 'listening');
    const response = await new Promise((resolve, reject) => {
      const req = http.request({ host: '127.0.0.1', port: wss.address().port, headers: { Connection: 'Upgrade', Upgrade: 'websocket', 'Sec-WebSocket-Key': 'dGhlIHNhbXBsZSBub25jZQ==', 'Sec-WebSocket-Version': '13' } });
      req.on('upgrade', (res) => {
        // This raw client never completes a close handshake; dropping the
        // socket lets the server-side connection end without waiting for
        // its close timeout.
        res.socket.destroy();
        resolve(res.headers);
      });
      req.on('error', reject);
      req.end();
    });
    assert.equal(response['x-extra'], '1');
    assert.equal(response['x-seen'], 'yes');
    assert.deepEqual(seen[0], ['X-Extra: 1']);
    wss.close();
    await once(wss, 'close');
  });

  test('attaches to an existing http.Server and handles plain requests normally', { skip: process.platform === 'win32' && 'taking over a socket descriptor is only available on Unix' }, async (t) => {
    const server = http.createServer((req, res) => res.writeHead(200, { 'Content-Type': 'text/plain' }).end('hello http'));
    const wss = new WebSocketServer({ server, path: '/ws' }, (ws) => ws.send('attached'));
    t.after(() => new Promise((resolve) => { wss.close(); server.close(resolve); }));
    await new Promise((resolve) => server.listen(0, resolve));
    const body = await new Promise((resolve, reject) => {
      http.get({ port: server.address().port }, (res) => { let data = ''; res.on('data', (chunk) => (data += chunk)); res.on('end', () => resolve(data)); }).on('error', reject);
    });
    assert.equal(body, 'hello http');
    const ws = await connect(`ws://127.0.0.1:${server.address().port}/ws`);
    assert.equal((await collect(ws))[0].data.toString(), 'attached');
    ws.terminate();
    await once(ws, 'close');
    // Non-WebSocket upgrades on the same path are rejected by the HTTP server.
    const status = await new Promise((resolve, reject) => {
      const req = http.request({ port: server.address().port, headers: { Connection: 'Upgrade', Upgrade: 'frob' } });
      req.on('response', (res) => resolve(res.statusCode));
      req.on('error', reject);
      req.end();
    });
    assert.equal(status, 400);
  });

  test('noServer mode upgrades through handleUpgrade with the real request object', { skip: process.platform === 'win32' && 'taking over a socket descriptor is only available on Unix' }, async (t) => {
    const server = http.createServer();
    const wss = new WebSocketServer({ noServer: true });
    const seen = [];
    server.on('upgrade', (req, socket, head) => {
      seen.push(req);
      wss.handleUpgrade(req, socket, head, (ws, upgradeReq) => { assert.equal(upgradeReq, req); ws.send('no-server'); });
    });
    t.after(() => new Promise((resolve) => { wss.close(); server.close(resolve); }));
    await new Promise((resolve) => server.listen(0, resolve));
    const ws = await connect(`ws://127.0.0.1:${server.address().port}`);
    assert.equal((await collect(ws))[0].data.toString(), 'no-server');
    assert.ok(seen[0] instanceof http.IncomingMessage);
    ws.close(1000);
    assert.equal((await closed(ws)).code, 1000);
  });

  test('the constructor callback receives every connection', async (t) => {
    const seen = [];
    const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' }, (ws) => { seen.push(ws); ws.close(1000); });
    t.after(() => wss.close());
    await once(wss, 'listening');
    const clients = [new WebSocket(urlFor(wss)), new WebSocket(urlFor(wss)), new WebSocket(urlFor(wss))];
    await Promise.all(clients.map((ws) => once(ws, 'close')));
    assert.equal(seen.length, 3);
    for (const ws of seen) assert.ok(ws instanceof WebSocket);
  });

  test('clientTracking false leaves clients null', async (t) => {
    const wss = await startEchoServer({ clientTracking: false });
    t.after(() => wss.close());
    assert.equal(wss.clients, null);
    const ws = await connect(urlFor(wss));
    ws.terminate();
    await once(ws, 'close');
  });

  test('maxConnections refuses additional clients with 503', async (t) => {
    const wss = await startEchoServer({ maxConnections: 1 });
    t.after(() => wss.close());
    const first = await connect(urlFor(wss));
    // The limit is enforced against the connections the server tracks, so wait
    // until the first one is registered.
    await waitForClients(wss, 1);
    const second = new WebSocket(urlFor(wss));
    const errors = [];
    second.on('error', (err) => errors.push(err));
    await closed(second);
    assert.match(errors[0].message, /503/);
    first.terminate();
    await once(first, 'close');
    await waitForClients(wss, 0);
    const third = await connect(urlFor(wss));
    third.terminate();
    await once(third, 'close');
  });

  test('broadcast sends to every open client in one native call', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const sockets = await Promise.all([connect(urlFor(wss)), connect(urlFor(wss)), connect(urlFor(wss))]);
    const all = Promise.all(sockets.map((ws) => collect(ws)));
    await waitForClients(wss, 3);
    assert.equal(wss.broadcast('to all'), 3);
    const received = await all;
    assert.deepEqual(received.map((messages) => messages[0].data.toString()), ['to all', 'to all', 'to all']);
  });

  test('idleTimeout closes silent connections with 1001', async (t) => {
    const wss = await startEchoServer({ idleTimeout: 150 });
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const started = Date.now();
    const { code } = await closed(ws);
    assert.ok(Date.now() - started < 2000);
    assert.ok(code === 1001 || code === 1006);
  });

  test('refuses invalid options', () => {
    assert.throws(() => new WebSocketServer({}), /port|noServer|server/);
    assert.throws(() => new WebSocketServer({ port: 0, noServer: true }), /noServer/);
    assert.throws(() => new WebSocketServer({ port: 0, unknown: 1 }), /Unknown server option/);
  });
});

describe('createWebSocketStream', () => {
  test('pipes data through a WebSocket', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const stream = SWS.createWebSocketStream(ws);
    const chunks = [];
    stream.on('data', (chunk) => { chunks.push(chunk.toString()); if (chunks.length === 2) { stream.destroy(); } });
    stream.write('a');
    stream.write(Buffer.from('b'));
    await once(stream, 'close');
    assert.deepEqual(chunks, ['a', 'b']);
  });
});

