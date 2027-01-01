'use strict';

// Regression tests for compatibility with `ws` 8 options and events that
// SWS added beyond its original surface, and for the clear refusal of the
// options it cannot honour.

const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const crypto = require('crypto');
const http = require('http');
const net = require('net');
const { SWS, startEchoServer, urlFor, connect, closed, delay, startHttpServer, waitFor } = require('./helpers');

const { WebSocket, WebSocketServer } = SWS;
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

/** Closes a raw server without waiting for its connections. */
function closeRaw(raw) {
  for (const socket of raw.sockets) socket.destroy();
  raw.server.close();
}

/** Splits client frames (masked, small payloads); `unmask` decodes them. */
function splitFrames(buffer) {
  const frames = [];
  let offset = 0;
  while (offset + 2 <= buffer.length) {
    const opcode = buffer[offset] & 0x0f;
    const masked = (buffer[offset + 1] & 0x80) !== 0;
    const length = buffer[offset + 1] & 0x7f;
    const total = 2 + (masked ? 4 : 0) + length;
    if (offset + total > buffer.length) break;
    frames.push({
      opcode,
      key: masked ? buffer.slice(offset + 2, offset + 6) : null,
      payload: buffer.slice(offset + 2 + (masked ? 4 : 0), offset + total),
    });
    offset += total;
  }
  return { frames, rest: buffer.slice(offset) };
}

function unmask(frame) {
  return Buffer.from(frame.payload.map((byte, index) => byte ^ frame.key[index % 4])).toString();
}

/**
 * A raw TCP server that completes the WebSocket handshake and hands every
 * client frame to `onFrame`, which may answer through `writeFrame`.
 */
function rawServer(onFrame) {
  const sockets = [];
  const server = net.createServer((socket) => {
    sockets.push(socket);
    let pending = Buffer.alloc(0);
    let upgraded = false;
    const writeFrame = (opcode, payload = Buffer.alloc(0)) => {
      const header = Buffer.alloc(payload.length < 126 ? 2 : 4);
      header[0] = 0x80 | opcode;
      header[1] = payload.length;
      socket.write(Buffer.concat([header, payload]));
    };
    socket.on('data', (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      if (!upgraded) {
        const end = pending.indexOf('\r\n\r\n');
        if (end < 0) return;
        const key = /sec-websocket-key:\s*(\S+)/i.exec(pending.slice(0, end).toString())[1];
        pending = pending.slice(end + 4);
        const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
        socket.write(`HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`);
        upgraded = true;
      }
      const { frames, rest } = splitFrames(pending);
      pending = rest;
      for (const frame of frames) onFrame(frame, writeFrame);
    });
    socket.on('error', () => {});
  });
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve({ server, port: server.address().port, sockets })));
}

describe('ws 8 connection options', () => {
  test('autoPong false leaves pings to the application', async (t) => {
    const pongs = [];
    const raw = await rawServer((frame) => {
      if (frame.opcode === 0x0a) pongs.push(unmask(frame));
    });
    t.after(() => closeRaw(raw));
    const ws = await connect(`ws://127.0.0.1:${raw.port}`, { autoPong: false });
    t.after(() => ws.terminate());
    await waitFor(() => raw.sockets.length === 1);
    const gotPing = new Promise((resolve) => ws.once('ping', resolve));
    raw.sockets[0].write(Buffer.from([0x89, 0x01, 0x78]));
    assert.equal((await gotPing).toString(), 'x');
    await delay(150);
    assert.deepEqual(pongs, [], 'no pong may be sent automatically');
    ws.pong('y');
    await delay(100);
    assert.deepEqual(pongs, ['y']);
  });

  test('pings are answered automatically by default and with autoPong true', async (t) => {
    const pongs = [];
    const raw = await rawServer((frame) => {
      if (frame.opcode === 0x0a) pongs.push(unmask(frame));
    });
    t.after(() => closeRaw(raw));
    let connection = 0;
    for (const options of [undefined, { autoPong: true }]) {
      const ws = await connect(`ws://127.0.0.1:${raw.port}`, options);
      await waitFor(() => raw.sockets.length === ++connection);
      raw.sockets[raw.sockets.length - 1].write(Buffer.from([0x89, 0x01, 0x7a]));
      await new Promise((resolve) => {
        const check = () => (pongs.length ? resolve() : setTimeout(check, 10));
        check();
      });
      assert.deepEqual(pongs.splice(0), ['z']);
      // The raw server does not answer close frames; drop the socket.
      ws.terminate();
      await closed(ws);
    }
  });

  test('maxPendingAutoPongs 0 disables automatic pongs', async (t) => {
    const pongs = [];
    const raw = await rawServer((frame) => {
      if (frame.opcode === 0x0a) pongs.push(unmask(frame));
    });
    t.after(() => closeRaw(raw));
    const ws = await connect(`ws://127.0.0.1:${raw.port}`, { maxPendingAutoPongs: 0 });
    t.after(() => ws.terminate());
    await waitFor(() => raw.sockets.length === 1);
    raw.sockets[0].write(Buffer.from([0x89, 0x00]));
    await delay(150);
    assert.deepEqual(pongs, []);
  });

  test('closeTimeout ends a close handshake the peer ignores', async (t) => {
    // The raw server never answers the close frame.
    const raw = await rawServer(() => {});
    t.after(() => closeRaw(raw));
    const ws = await connect(`ws://127.0.0.1:${raw.port}`, { closeTimeout: 60 });
    const started = Date.now();
    ws.close(1000);
    const { code } = await closed(ws);
    const elapsed = Date.now() - started;
    assert.equal(code, 1006);
    assert.ok(elapsed < 1000, `closed after ${elapsed} ms`);
    assert.ok(elapsed >= 40, `closed after ${elapsed} ms`);
  });

  test('server closeTimeout ends a handshake a client ignores', async (t) => {
    const wss = new WebSocketServer({ port: 0, closeTimeout: 60 });
    await new Promise((resolve) => wss.once('listening', resolve));
    // A raw client completes the handshake and then never answers.
    const socket = net.connect(wss.address().port, '127.0.0.1');
    await new Promise((resolve) => {
      let pending = Buffer.alloc(0);
      socket.on('data', (chunk) => {
        pending = Buffer.concat([pending, chunk]);
        if (pending.includes('\r\n\r\n')) resolve();
      });
      socket.write('GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n');
    });
    t.after(() => socket.destroy());
    await waitFor(() => wss.clients && wss.clients.size === 1);
    const started = Date.now();
    await new Promise((resolve) => wss.close(resolve));
    const elapsed = Date.now() - started;
    assert.ok(elapsed < 2000, `server closed after ${elapsed} ms`);
  });

  test('maxFragments limits the fragments of one message', async (t) => {
    const wss = await startEchoServer({ maxFragments: 2 }, (ws) => ws.on('message', (data) => ws.send(data)));
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const closing = closed(ws);
    ws.send('a', { fin: false });
    ws.send('b', { fin: false });
    ws.send('c', { fin: true });
    assert.equal((await closing).code, 1009);
  });

  test('messages of 16,385 fragments are accepted by default (Autobahn 9.4.x)', async (t) => {
    // `ws` defaults to 16,384 fragments and fails these Autobahn cases;
    // SWS keeps a bound that only stops pathological framing.
    const wss = await startEchoServer({}, (ws) => ws.on('message', (data) => ws.send(data)));
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const echoed = new Promise((resolve, reject) => {
      ws.on('message', (data) => resolve(data.length));
      ws.on('error', reject);
    });
    const fragments = 16_385;
    for (let i = 0; i < fragments; i++) ws.send('x', { fin: i === fragments - 1 });
    assert.equal(await echoed, fragments);
    ws.close();
  });

  test('allowSynchronousEvents is accepted for both sides', async (t) => {
    const wss = new WebSocketServer({ port: 0, allowSynchronousEvents: false }, (ws) => ws.on('message', (data) => ws.send(data)));
    await new Promise((resolve) => wss.once('listening', resolve));
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss), { allowSynchronousEvents: true });
    assert.equal(ws.readyState, WebSocket.OPEN);
    ws.close();
  });

  test('invalid values are rejected', () => {
    assert.throws(() => clientOptionsFor({ autoPong: 'yes' }), /"autoPong" must be a boolean/);
    assert.throws(() => clientOptionsFor({ maxFragments: 0 }), /"maxFragments" must be an integer >= 1/);
    assert.throws(() => new WebSocketServer({ port: 0, closeTimeout: -1 }), /"closeTimeout" must be an integer >= 0/);
  });

  test('options SWS cannot honour are refused explicitly', () => {
    for (const name of ['generateMask', 'finishRequest', 'maxBufferedChunks']) {
      assert.throws(() => new WebSocket('ws://127.0.0.1:1', { [name]: 1 }), (err) => err.code === 'WS_ERR_UNSUPPORTED_OPTION' && err.message.includes(`"${name}"`), name);
    }
    for (const name of ['host', 'path', 'port']) {
      assert.throws(() => new WebSocket('ws://127.0.0.1:1', { [name]: 'x' }), (err) => err.code === 'WS_ERR_UNSUPPORTED_OPTION', name);
    }
    assert.throws(() => new WebSocketServer({ port: 0, WebSocket: WebSocket }), (err) => err.code === 'WS_ERR_UNSUPPORTED_OPTION' && err.message.includes('"WebSocket"'));
  });

  test('the upgrade-based server modes are refused on Windows', (t) => {
    // Node.js does not expose the file descriptor of a socket on Windows, so
    // the "server" and "noServer" modes cannot take it over there; the
    // standalone server is the supported way.
    const platform = Object.getOwnPropertyDescriptor(process, 'platform');
    Object.defineProperty(process, 'platform', { value: 'win32', configurable: true });
    try {
      for (const options of [{ noServer: true }, { server: { on() {}, emit() {} } }]) {
        assert.throws(() => new WebSocketServer(options), (err) => err.code === 'WS_ERR_UNSUPPORTED_OPTION' && /Windows/.test(err.message) && /"port"/.test(err.message));
      }
    } finally {
      // The native addon is loaded for the real platform.
      Object.defineProperty(process, 'platform', platform);
    }
    const wss = new WebSocketServer({ port: 0 });
    t.after(() => wss.close());
  });
});

describe('ws 8 client events', () => {
  test('unexpected-response carries the status and headers and replaces the error', async (t) => {
    const server = await startHttpServer((req, res) => {
      res.writeHead(403, { 'X-Reason': 'denied', 'Set-Cookie': ['a=1', 'b=2'] });
      res.end('no');
    });
    t.after(() => server.close());
    const ws = new WebSocket(`ws://127.0.0.1:${server.address().port}`);
    const events = [];
    ws.on('unexpected-response', (request, response) => events.push({ request, response }));
    const errors = [];
    ws.on('error', (err) => errors.push(err));
    assert.equal((await closed(ws)).code, 1006);
    assert.deepEqual(errors, []);
    assert.equal(events.length, 1);
    assert.equal(events[0].response.statusCode, 403);
    assert.equal(events[0].response.headers['x-reason'], 'denied');
    assert.deepEqual(events[0].response.headers['set-cookie'], ['a=1', 'b=2']);
    assert.equal(events[0].response.httpVersion, '1.1');
    assert.equal(events[0].request.method, 'GET');
  });

  test('redirect is emitted for every redirect followed and updates url', async (t) => {
    const target = await startEchoServer();
    const redirector = await startHttpServer((req, res) => {
      res.writeHead(302, { Location: urlFor(target) + '/room' });
      res.end();
    });
    t.after(() => target.close());
    t.after(() => redirector.close());
    const ws = new WebSocket(`ws://127.0.0.1:${redirector.address().port}/start`, { followRedirects: true });
    const redirects = [];
    ws.on('redirect', (url, request) => redirects.push({ url, request }));
    await new Promise((resolve, reject) => {
      ws.once('open', resolve);
      ws.once('error', reject);
    });
    assert.deepEqual(redirects, [{ url: urlFor(target) + '/room', request: { method: 'GET', path: '/room' } }]);
    assert.equal(ws.url, urlFor(target) + '/room');
    const echoed = new Promise((resolve) => ws.once('message', resolve));
    ws.send('after redirect');
    assert.equal((await echoed).toString(), 'after redirect');
    ws.close();
    await closed(ws);
  });

  test('terminate from a redirect listener stops following', async (t) => {
    const target = await startEchoServer();
    const redirector = await startHttpServer((req, res) => {
      res.writeHead(302, { Location: urlFor(target) });
      res.end();
    });
    t.after(() => target.close());
    t.after(() => redirector.close());
    const ws = new WebSocket(`ws://127.0.0.1:${redirector.address().port}`, { followRedirects: true });
    const errors = [];
    ws.on('error', (err) => errors.push(err));
    ws.on('redirect', () => ws.terminate());
    assert.equal((await closed(ws)).code, 1006);
    assert.ok(errors.length === 0 || /closed before/i.test(errors[0].message), errors[0] && errors[0].message);
    assert.equal(target.clients.size, 0);
  });
});

function clientOptionsFor(options) {
  return new WebSocket('ws://127.0.0.1:1', options);
}
