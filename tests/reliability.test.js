'use strict';

// Reliability: resource usage under sustained traffic and connection churn,
// concurrent shutdown, ordering guarantees of the write path, and frame
// handling across reads and fragments.

const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const net = require('net');
const { SWS, startEchoServer, urlFor, connect, closed, delay, waitFor } = require('./helpers');

const { WebSocket, WebSocketServer } = SWS;

describe('resources', () => {
  test('sustained traffic of small and large messages does not grow memory', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const clients = [];
    for (let i = 0; i < 5; i++) clients.push(await connect(urlFor(wss)));
    t.after(() => clients.forEach((ws) => ws.terminate()));
    const small = Buffer.alloc(64, 65);
    const large = Buffer.alloc(256 * 1024, 66);
    const rounds = 24;
    const samples = [];
    for (let round = 0; round < rounds; round++) {
      await Promise.all(clients.map(async (ws) => {
        const received = new Promise((resolve) => {
          let count = 0;
          const onMessage = () => {
            if (++count === 1050) {
              ws.removeListener('message', onMessage);
              resolve();
            }
          };
          ws.on('message', onMessage);
        });
        for (let i = 0; i < 1000; i++) ws.send(small, { binary: true });
        for (let i = 0; i < 50; i++) ws.send(large, { binary: true });
        await received;
        // Sample only with nothing buffered on either side.
        await waitFor(() => ws.bufferedAmount === 0);
      }));
      if (round % 6 === 5) samples.push({ round, rss: process.memoryUsage().rss, heap: process.memoryUsage().heapUsed });
    }
    const first = samples[1];
    const last = samples[samples.length - 1];
    // 1.2 million messages and 300 MiB later: nothing may be retained. RSS
    // also covers the native side and allocator arenas, so its bound is
    // looser than the heap's, and looser still on Windows, where the allocator
    // keeps freed pages in the working set.
    const rssBudget = process.platform === 'win32' ? 192 : 96;
    assert.ok(last.heap - first.heap < 16 * 1024 * 1024, `heap grew by ${((last.heap - first.heap) / 1048576).toFixed(1)} MiB`);
    assert.ok(last.rss - first.rss < rssBudget * 1024 * 1024, `RSS grew by ${((last.rss - first.rss) / 1048576).toFixed(1)} MiB`);
  });

  test('connection churn leaves no clients, sockets or threads behind', async (t) => {
    const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' }, (ws) => ws.on('message', (data) => ws.send(data)));
    await new Promise((resolve) => wss.once('listening', resolve));
    t.after(() => wss.close());
    const url = urlFor(wss);
    // Warm up so lazily created resources exist before the baseline.
    for (let i = 0; i < 20; i++) {
      const ws = await connect(url);
      ws.close();
      await closed(ws);
    }
    const handlesBefore = process._getActiveHandles().length;
    const threadsBefore = threadCount();
    const cycles = 1500;
    let next = 0;
    await Promise.all(Array.from({ length: 20 }, async () => {
      while (next < cycles) {
        next++;
        const ws = await connect(url);
        const echoed = new Promise((resolve) => ws.once('message', resolve));
        ws.send('x');
        await echoed;
        ws.close(1000);
        await closed(ws);
      }
    }));
    // The server drops a client from `clients` when its own side of the
    // connection ends, which the client may observe first.
    await waitFor(() => wss.clients.size === 0);
    await delay(200);
    const handlesAfter = process._getActiveHandles().length;
    assert.ok(handlesAfter <= handlesBefore + 10, `${handlesBefore} handles before, ${handlesAfter} after`);
    assert.equal(threadCount(), threadsBefore);
  });
});

describe('shutdown', () => {
  test('close() while clients keep connecting ends every connection', async (t) => {
    const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' }, (ws) => ws.on('message', (data) => ws.send(data)));
    await new Promise((resolve) => wss.once('listening', resolve));
    const url = urlFor(wss);
    const sockets = [];
    let connecting = true;
    const connectLoop = (async () => {
      while (connecting) {
        const ws = new WebSocket(url);
        sockets.push(ws);
        ws.on('error', () => {});
        ws.on('open', () => ws.send('late'));
        await delay(1);
      }
    })();
    await delay(100);
    connecting = false;
    await connectLoop;
    await new Promise((resolve) => wss.close(resolve));
    const closing = sockets.map((ws) => (ws.readyState === WebSocket.CLOSED ? Promise.resolve() : closed(ws)));
    await Promise.race([Promise.all(closing), delay(3000).then(() => { throw new Error('connections outlived the server'); })]);
    for (const ws of sockets) {
      assert.ok(ws.readyState === WebSocket.CLOSED);
      assert.ok([1000, 1001, 1006].includes(ws._closeCode), `code ${ws._closeCode}`);
    }
  });

  test('server close waits for in-flight connections and reports every client', async (t) => {
    const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' }, (ws) => ws.on('message', (data) => ws.send(data)));
    await new Promise((resolve) => wss.once('listening', resolve));
    const clients = [];
    for (let i = 0; i < 50; i++) clients.push(await connect(urlFor(wss)));
    const codes = clients.map((ws) => closed(ws).then(({ code }) => code));
    await new Promise((resolve) => wss.close(resolve));
    assert.deepEqual((await Promise.all(codes)).filter((code) => code !== 1001), []);
  });
});

describe('shutdown', () => {
  test('close() before the listener is bound is honoured once the bind completes', async () => {
    // The bind completes asynchronously on a runtime thread. When `close()`
    // wins that race the server must release its listener as soon as the
    // bind finishes instead of announcing `listening` for a closed server
    // and keeping the port and the runtime task alive. When the bind wins,
    // `listening` arrives before `close`. Either way nothing may announce
    // `listening` after the server has closed.
    const wss = new WebSocketServer({ port: 0 });
    let closed = false;
    let listeningAfterClose = 0;
    wss.on('listening', () => { if (closed) listeningAfterClose++; });
    const closeEvent = new Promise((resolve) => wss.on('close', () => { closed = true; resolve(); }));
    wss.close();
    await closeEvent;
    await delay(50);
    assert.equal(listeningAfterClose, 0);
  });
});

describe('write path', () => {
  test('send callbacks run once, in order, after the frames were written', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    t.after(() => ws.terminate());
    let done = 0;
    const order = [];
    let echoed = 0;
    const allEchoed = new Promise((resolve) => ws.on('message', () => {
      if (++echoed === 5000) resolve();
    }));
    for (let i = 0; i < 5000; i++) {
      ws.send(Buffer.alloc(16, i & 0xff), { binary: true }, (err) => {
        assert.equal(err, undefined);
        order.push(i);
        done++;
      });
    }
    await allEchoed;
    await waitFor(() => done === 5000);
    for (let i = 0; i < order.length; i++) assert.equal(order[i], i);
  });

  test('bufferedAmount counts frames requested in the current turn', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    t.after(() => ws.terminate());
    const before = ws.bufferedAmount;
    for (let i = 0; i < 100; i++) ws.send(Buffer.alloc(1024));
    const queued = ws.bufferedAmount;
    assert.ok(queued > before, 'queued bytes are visible immediately');
    await waitFor(() => ws.bufferedAmount <= before);
  });

  test('close() sends everything requested first', async (t) => {
    const received = [];
    let serverClose;
    const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' }, (ws) => {
      ws.on('message', (data) => received.push(data.length));
      ws.on('close', (code) => {
        serverClose = code;
      });
    });
    await new Promise((resolve) => wss.once('listening', resolve));
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    for (let i = 0; i < 2000; i++) ws.send(Buffer.alloc(100, i & 0xff), { binary: true });
    ws.close(1000, 'done');
    const { code } = await closed(ws);
    assert.equal(code, 1000);
    await waitFor(() => received.length === 2000 && serverClose !== undefined);
    assert.equal(serverClose, 1000);
    assert.equal(received.length, 2000);
  });

  test('a reply to a message followed by a close frame precedes the close frame', async (t) => {
    // Autobahn cases 3.2, 4.1.5, 4.2.4, 4.2.5 and 5.15: the message and the
    // peer's close frame arrive in one read. The reply the handler sends
    // must still reach the peer before the echoed close frame.
    const wss = new WebSocketServer({ port: 0, host: '127.0.0.1' }, (ws) => ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary })));
    await new Promise((resolve) => wss.once('listening', resolve));
    t.after(() => wss.close());
    const frames = await rawExchange(wss.address().port, [
      [0x1, Buffer.from('Hello')],
      [0x8, Buffer.from([0x03, 0xe8])],
    ]);
    assert.deepEqual(frames.map(([opcode]) => opcode), [0x1, 0x8], JSON.stringify(frames));
    assert.equal(frames[0][1].toString(), 'Hello');
    assert.equal(frames[1][1].readUInt16BE(0), 1000);
  });

  test('terminate() fails the callbacks of frames that were not written', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const results = [];
    for (let i = 0; i < 100; i++) ws.send(Buffer.alloc(1024), { binary: true }, (err) => results.push(err));
    ws.terminate();
    await closed(ws);
    await waitFor(() => results.length === 100);
    // Frames that reached the socket before `terminate()` succeeded; the
    // rest failed. Every callback ran exactly once.
    for (const err of results) {
      assert.ok(err === undefined || err.code === 'WS_ERR_SEND_ABORTED', String(err));
    }
  });
});

describe('frames across reads and fragments', () => {
  test('a text message split inside a multi-byte character is reassembled', async (t) => {
    const wss = await startEchoServer({}, (ws) => ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary })));
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    t.after(() => ws.terminate());
    const text = 'héllo wörld 😀日本';
    const bytes = Buffer.from(text);
    const echoed = new Promise((resolve, reject) => {
      ws.once('message', (data, isBinary) => resolve({ text: data.toString(), isBinary }));
      ws.once('error', reject);
    });
    // Split after the first byte of a two-byte and a four-byte sequence.
    const cuts = [1, 7, 13, 16];
    let start = 0;
    for (const cut of [...cuts, bytes.length]) {
      ws.send(bytes.subarray(start, cut), { binary: false, fin: cut === bytes.length });
      start = cut;
    }
    const result = await echoed;
    assert.equal(result.isBinary, false);
    assert.equal(result.text, text);
  });

  test('an invalid UTF-8 fragment closes the connection with 1007', async (t) => {
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    const closing = closed(ws);
    ws.send(Buffer.from([0xe2, 0x82]), { binary: false, fin: false });
    ws.send(Buffer.from([0x28]), { binary: false, fin: true });
    assert.equal((await closing).code, 1007);
  });

  test('a 4 MiB message arrives in 16 KiB fragments with pings in between', async (t) => {
    // Control frames may interleave with a fragmented message; the pongs
    // come back while the fragments are still on their way.
    const wss = await startEchoServer({}, (ws) => ws.on('message', (data) => ws.send(data)));
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    t.after(() => ws.terminate());
    const payload = Buffer.alloc(4 * 1024 * 1024, 7);
    let pongs = 0;
    const enoughPongs = new Promise((resolve) => {
      ws.on('pong', () => {
        if (++pongs === 8) resolve();
      });
    });
    const echoed = new Promise((resolve, reject) => {
      ws.on('message', (data, isBinary) => {
        if (isBinary && data.length === payload.length) resolve(data);
      });
      ws.on('error', reject);
      ws.on('close', (code) => reject(new Error(`closed with ${code} before the echo`)));
    });
    const chunk = 16 * 1024;
    for (let offset = 0; offset < payload.length; offset += chunk) {
      ws.send(payload.subarray(offset, offset + chunk), { binary: true, fin: offset + chunk >= payload.length });
      if ((offset / chunk) % 32 === 0) ws.ping();
    }
    assert.ok((await echoed).equals(payload));
    await enoughPongs;
    await waitFor(() => ws.bufferedAmount === 0);
  });

  test('control frames interleave with a fragmented message in both directions', async (t) => {
    const pings = [];
    const wss = await startEchoServer({}, (ws) => {
      ws.on('ping', (data) => {
        pings.push(data.toString());
        ws.send('fragment', { fin: false });
        ws.send('end', { fin: true });
      });
      ws.on('message', (data) => ws.send(data));
    });
    t.after(() => wss.close());
    const ws = await connect(urlFor(wss));
    t.after(() => ws.terminate());
    const message = new Promise((resolve) => ws.once('message', resolve));
    ws.send('first', { fin: false });
    ws.ping('mid');
    ws.send('second', { fin: true });
    assert.equal((await message).toString(), 'fragmentend');
    await waitFor(() => pings.length === 1);
    assert.deepEqual(pings, ['mid']);
  });
});

/**
 * Completes a WebSocket handshake against `port` over a raw TCP socket,
 * sends masked frames for `[opcode, payload]` pairs in one write and
 * resolves with the unmasked server frames received until the server
 * closes the connection.
 */
async function rawExchange(port, sends) {
  const crypto = require('crypto');
  const socket = net.connect(port, '127.0.0.1');
  const frames = [];
  let pending = Buffer.alloc(0);
  let upgraded = false;
  const maskFrame = (opcode, payload) => {
    const key = Buffer.from([1, 2, 3, 4]);
    const header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = 0x80 | payload.length;
    return Buffer.concat([header, key, Buffer.from(payload.map((byte, index) => byte ^ key[index % 4]))]);
  };
  socket.on('data', (chunk) => {
    pending = Buffer.concat([pending, chunk]);
    if (!upgraded) {
      const end = pending.indexOf('\r\n\r\n');
      if (end < 0) return;
      pending = pending.slice(end + 4);
      upgraded = true;
      socket.write(Buffer.concat(sends.map(([opcode, payload]) => maskFrame(opcode, payload))));
    }
    while (pending.length >= 2) {
      const opcode = pending[0] & 0x0f;
      const length = pending[1] & 0x7f;
      if (pending.length < 2 + length) break;
      frames.push([opcode, pending.slice(2, 2 + length)]);
      pending = pending.slice(2 + length);
    }
  });
  const closed = new Promise((resolve) => socket.on('close', resolve));
  const key = crypto.randomBytes(16).toString('base64');
  socket.write(`GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
  const timer = setTimeout(() => socket.destroy(), 5000);
  await closed;
  clearTimeout(timer);
  return frames;
}

function threadCount() {
  if (process.platform !== 'linux') return 0;
  return require('fs').readdirSync('/proc/self/task').length;
}

describe('connection bursts', () => {
  test('a burst of 500 concurrent connections is accepted without listen queue overflows', async (t) => {
    // The listener has to be created with the configured backlog (1024 by
    // default). A listener with the Rust standard library's fixed backlog of
    // 128 lets the kernel drop the SYNs of clients beyond the queue, which
    // the clients retry after one second: such a burst then takes more than
    // a second instead of tens of milliseconds.
    const wss = await startEchoServer();
    t.after(() => wss.close());
    const url = urlFor(wss);
    const started = process.hrtime.bigint();
    const handshakes = await Promise.all(Array.from({ length: 500 }, () => new Promise((resolve, reject) => {
      const ws = new WebSocket(url);
      ws.on('error', reject);
      ws.on('open', () => {
        ws.terminate();
        resolve(Number(process.hrtime.bigint() - started) / 1e6);
      });
    })));
    const slowest = Math.max(...handshakes);
    // Windows accepts through AFD, which is slower than the POSIX accept
    // path: a 500-connection burst takes about a second there even when the
    // queue never overflows. Only the POSIX runners keep the bound that
    // separates an overflow (a one-second SYN retry) from a healthy burst
    // (tens of milliseconds).
    const limit = process.platform === 'win32' ? 4000 : 900;
    assert.ok(slowest < limit, `the slowest of 500 concurrent handshakes took ${slowest.toFixed(0)} ms`);
  });
});
