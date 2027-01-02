'use strict';

// Concurrency, reconnection, backpressure and shutdown behaviour.

const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('events');
const SWS = require('..');
const { startEchoServer, urlFor, connect, collect, closed, waitFor } = require('./helpers');

describe('concurrency and lifecycle', () => {
  test('500 concurrent clients each exchange 10 messages', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const url = urlFor(wss);
    const sockets = await Promise.all(Array.from({ length: 500 }, () => connect(url)));
    // The server registers a client when its connection event reaches
    // JavaScript, which may be a tick after the client saw `open`.
    await waitFor(() => wss.clients.size === 500);
    assert.equal(wss.clients.size, 500);
    await Promise.all(sockets.map(async (ws, index) => {
      const echoed = collect(ws, 10);
      for (let i = 0; i < 10; i++) ws.send(`client ${index} message ${i}`);
      const messages = await echoed;
      assert.equal(messages.length, 10);
      assert.equal(messages[9].data.toString(), `client ${index} message 9`);
    }));
    await Promise.all(sockets.map((ws) => { ws.terminate(); return once(ws, 'close'); }));
    // A terminated client frees its server-side connection a few event-loop
    // turns later, and 500 of them take longer than a fixed sleep on a loaded
    // machine.
    await waitFor(() => wss.clients.size === 0);
  });

  test('1500 connect/close cycles leave no clients or sockets behind', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const url = urlFor(wss);
    const rssBefore = process.memoryUsage().rss;
    for (let i = 0; i < 1500; i++) {
      const ws = new SWS.WebSocket(url);
      await once(ws, 'open');
      ws.close(1000);
      await once(ws, 'close');
    }
    await waitFor(() => wss.clients.size === 0);
    assert.equal(wss._ws.size, 0);
    // Allow generous headroom: the point is to catch leaks that grow with
    // the number of cycles, not to measure exact memory.
    const growth = process.memoryUsage().rss - rssBefore;
    assert.ok(growth < 200 * 1024 * 1024, `rss grew by ${growth} bytes`);
  });

  test('a client that stops reading makes the server give up with a write timeout', async (t) => {
    const wss = await startEchoServer({ writeBufferLimit: 128 * 1024 * 1024, writeTimeout: 500 });
    t.after(() => wss.close());
    const serverErrors = [];
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('the server never reported the stuck client')), 20000);
      wss.on('connection', (socket) => {
        socket.on('error', (err) => { serverErrors.push(err); clearTimeout(timer); resolve(); });
        // Queue the flood, then block the one JavaScript thread this
        // process has. The client's engine keeps reading on its own but
        // buffers at most its inbound limit (4 MiB) for the blocked
        // thread, so the server's writes stall and time out. Doing both in
        // this handler makes the order deterministic.
        const chunk = Buffer.alloc(1024 * 1024);
        for (let i = 0; i < 100; i++) socket.send(chunk);
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 4000);
      });
      const ws = new SWS.WebSocket(urlFor(wss));
      ws.on('error', () => {});
      ws.on('close', () => {});
    });
    assert.ok(serverErrors.length >= 1, 'the server must report an error for the stuck client');
    assert.match(serverErrors[0].message, /write timed out/i);
    assert.equal(serverErrors[0].code, 'SWS_ERR_WRITE_TIMEOUT');
  });

  test('shutdown waits for in-flight connections and the callback runs last', async () => {
    const wss = await startEchoServer();
    const sockets = await Promise.all([connect(urlFor(wss)), connect(urlFor(wss)), connect(urlFor(wss))]);
    const closes = sockets.map((ws) => closed(ws));
    await new Promise((resolve) => wss.close(resolve));
    // The server-side connections are gone; the clients complete their own
    // closing handshake (the relative order of the two sides is not fixed).
    const results = await Promise.all(closes);
    assert.deepEqual(results.map((result) => result.code), [1001, 1001, 1001]);
    assert.equal(wss.clients.size, 0);
    for (const ws of sockets) assert.equal(ws.readyState, SWS.WebSocket.CLOSED);
  });

  test('server.close() without connections fires the callback and event', async () => {
    const wss = await startEchoServer();
    await new Promise((resolve) => wss.close(resolve));
    assert.equal(wss.address(), null);
    const [err] = await new Promise((resolve) => wss.close((error) => resolve([error])));
    assert.match(err.message, /not running/);
  });

  test('clients reconnect after the server restarts on the same port', async () => {
    // A port outside the operating system's ephemeral range cannot be
    // handed to another process between the two binds, which otherwise
    // happens when the test files run in parallel.
    let first;
    for (let attempt = 0; ; attempt++) {
      const candidate = 20000 + Math.floor(Math.random() * 10000);
      try {
        first = await startEchoServer({ port: candidate, host: '127.0.0.1' });
        break;
      } catch (err) {
        if (attempt >= 20 || err.code !== 'WS_ERR_SERVER') throw err;
      }
    }
    const port = first.address().port;
    first.close();
    await once(first, 'close');
    const second = await startEchoServer({ port, host: '127.0.0.1' });
    const ws = await connect(`ws://127.0.0.1:${port}`);
    const echoed = collect(ws, 1);
    ws.send('again');
    assert.equal((await echoed)[0].data.toString(), 'again');
    ws.terminate();
    await once(ws, 'close');
    second.close();
    await once(second, 'close');
  });
});
