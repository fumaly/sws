'use strict';

// Interoperability between SWS and the upstream `ws` package in every
// direction, with and without permessage-deflate.

const { test, describe } = require('node:test');
const assert = require('node:assert/strict');
const { once } = require('events');
const crypto = require('crypto');
const WS = require('ws');
const SWS = require('..');
const { startEchoServer, urlFor, collect, closed, delay } = require('./helpers');

const PAYLOADS = ['plain text', Buffer.from([0, 1, 2, 3, 255]), 'héllo wörld 🚀', Buffer.alloc(70 * 1024, 42)];

async function wsEchoServer(options = {}) {
  const wss = new WS.WebSocketServer({ port: 0, host: '127.0.0.1', ...options });
  wss.on('connection', (socket) => socket.on('message', (data, isBinary) => socket.send(data, { binary: isBinary })));
  await once(wss, 'listening');
  return wss;
}

function wsConnect(url, options) {
  const socket = new WS.WebSocket(url, options);
  return new Promise((resolve, reject) => {
    socket.once('open', () => resolve(socket));
    socket.once('error', reject);
  });
}

function wsCollect(socket, count) {
  return new Promise((resolve, reject) => {
    const messages = [];
    socket.on('message', (data, isBinary) => {
      messages.push({ data: Buffer.from(data), isBinary });
      if (messages.length === count) resolve(messages);
    });
    socket.on('error', reject);
  });
}

function wsClosed(socket) {
  return new Promise((resolve) => socket.once('close', (code, reason) => resolve({ code, reason })));
}

function expectEcho(messages) {
  assert.deepEqual(messages.map((m) => [m.data, m.isBinary]), PAYLOADS.map((p) => [Buffer.isBuffer(p) ? p : Buffer.from(p), Buffer.isBuffer(p)]));
}

describe('SWS client talking to a ws server', () => {
  for (const deflate of [false, true]) {
    test(`round trip${deflate ? ' with permessage-deflate' : ''}`, async (t) => {
      const wss = await wsEchoServer(deflate ? { perMessageDeflate: true } : {});
      t.after(() => new Promise((resolve) => wss.close(resolve)));
      const ws = await wsConnectHelper(urlFor(wss), deflate);
      const echoed = collect(ws, PAYLOADS.length);
      for (const payload of PAYLOADS) ws.send(payload, { binary: Buffer.isBuffer(payload) });
      expectEcho(await echoed);
      ws.ping('ping!');
      await new Promise((resolve) => ws.once('pong', resolve));
      ws.close(1000, 'bye');
      assert.equal((await closed(ws)).code, 1000);
    });
  }

  test('completes a close handshake initiated by the server', async (t) => {
    const wss = await wsEchoServer();
    t.after(() => new Promise((resolve) => wss.close(resolve)));
    const wss2 = wss;
    wss2.on('connection', (socket) => setTimeout(() => socket.close(4000, 'custom'), 20));
    const ws = new SWS.WebSocket(urlFor(wss));
    assert.deepEqual(await closed(ws), { code: 4000, reason: Buffer.from('custom') });
  });
});

function wsConnectHelper(url, deflate) {
  return new Promise((resolve, reject) => {
    const ws = new SWS.WebSocket(url, deflate ? { perMessageDeflate: true } : {});
    ws.once('open', () => resolve(ws));
    ws.once('error', reject);
  });
}

describe('ws client talking to an SWS server', () => {
  for (const deflate of [false, true]) {
    test(`round trip${deflate ? ' with permessage-deflate' : ''}`, async (t) => {
      const wss = await startEchoServer(deflate ? { perMessageDeflate: { threshold: 0 } } : {});
      t.after(() => wss.close());
      const ws = await wsConnect(urlFor(wss), deflate ? { perMessageDeflate: true } : {});
      const echoed = wsCollect(ws, PAYLOADS.length);
      for (const payload of PAYLOADS) ws.send(payload, { binary: Buffer.isBuffer(payload) });
      expectEcho(await echoed);
      ws.close(1001, 'going');
      assert.deepEqual(await wsClosed(ws), { code: 1001, reason: Buffer.from('going') });
    });
  }

  test('negotiates subprotocols, honors headers and receives pings', async (t) => {
    let seen;
    let connected;
    const connectedPromise = new Promise((resolve) => { connected = resolve; });
    const wss = await startEchoServer({}, (ws, req) => {
      seen = { headers: req.headers, protocol: ws.protocol };
      ws.on('ping', (data) => ws.pong(data));
      connected();
    });
    t.after(() => wss.close());
    const ws = await wsConnect(urlFor(wss), { protocols: ['chat'], headers: { 'X-Token': 'abc' } });
    await connectedPromise;
    assert.equal(ws.protocol, 'chat');
    assert.equal(seen.protocol, 'chat');
    assert.equal(seen.headers['x-token'], 'abc');
    ws.ping(Buffer.from([1, 2, 3]));
    const [payload] = await once(ws, 'pong');
    assert.ok(payload.equals(Buffer.from([1, 2, 3])), `pong payload ${payload}`);
    ws.terminate();
    await wsClosed(ws);
  });

  test('server-side close and terminate reach the ws client', async (t) => {
    const wss = await startEchoServer({}, (ws) => setTimeout(() => ws.close(1001, 'bye'), 20));
    t.after(() => wss.close());
    const ws = await wsConnect(urlFor(wss));
    assert.deepEqual(await wsClosed(ws), { code: 1001, reason: Buffer.from('bye') });

    const wss2 = await startEchoServer({}, (ws) => setTimeout(() => ws.terminate(), 20));
    t.after(() => wss2.close());
    const ws2 = await wsConnect(urlFor(wss2));
    assert.equal((await wsClosed(ws2)).code, 1006);
  });
});

describe('SWS to SWS over TLS', () => {
  test('standalone server with tls and a client that trusts the certificate', async (t) => {
    // A throwaway self-signed certificate generated with OpenSSL.
    const { execFileSync } = require('child_process');
    const dir = require('fs').mkdtempSync('/tmp/sws-tls-');
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', `${dir}/key.pem`, '-out', `${dir}/cert.pem`, '-days', '2', '-subj', '/CN=127.0.0.1', '-addext', 'subjectAltName=IP:127.0.0.1', '-addext', 'basicConstraints=critical,CA:FALSE'], { stdio: 'ignore' });
    const fs = require('fs');
    const key = fs.readFileSync(`${dir}/key.pem`, 'utf8');
    const cert = fs.readFileSync(`${dir}/cert.pem`, 'utf8');
    const wss = await startEchoServer({ tls: { key, cert } });
    wss.on('tlsClientError', () => {});
    t.after(() => wss.close());
    // Without the CA the certificate is rejected.
    const rejected = new SWS.WebSocket(urlFor(wss, 'wss'));
    const errors = [];
    rejected.on('error', (err) => errors.push(err));
    assert.equal((await closed(rejected)).code, 1006);
    assert.match(errors[0].message, /certificate/);
    // Trusting it works.
    const ws = await new Promise((resolve, reject) => {
      const socket = new SWS.WebSocket(urlFor(wss, 'wss'), { ca: cert });
      socket.once('open', () => resolve(socket));
      socket.once('error', reject);
    });
    const echoed = collect(ws, 1);
    ws.send('secure');
    assert.equal((await echoed)[0].data.toString(), 'secure');
    ws.terminate();
    await closed(ws);
    // ...and so does disabling validation.
    const insecure = await new Promise((resolve, reject) => {
      const socket = new SWS.WebSocket(urlFor(wss, 'wss'), { rejectUnauthorized: false });
      socket.once('open', () => resolve(socket));
      socket.once('error', reject);
    });
    insecure.terminate();
    await closed(insecure);
  });

  test('a ws client can connect to the SWS TLS server with the CA', async (t) => {
    const { execFileSync } = require('child_process');
    const fs = require('fs');
    const dir = fs.mkdtempSync('/tmp/sws-tls-');
    execFileSync('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-keyout', `${dir}/key.pem`, '-out', `${dir}/cert.pem`, '-days', '2', '-subj', '/CN=127.0.0.1', '-addext', 'subjectAltName=IP:127.0.0.1', '-addext', 'basicConstraints=critical,CA:FALSE'], { stdio: 'ignore' });
    const wss = await startEchoServer({ tls: { key: fs.readFileSync(`${dir}/key.pem`, 'utf8'), cert: fs.readFileSync(`${dir}/cert.pem`, 'utf8') } });
    t.after(() => wss.close());
    const ws = await wsConnect(urlFor(wss, 'wss'), { ca: fs.readFileSync(`${dir}/cert.pem`) });
    const echoed = wsCollect(ws, 1);
    ws.send('from ws');
    assert.equal((await echoed)[0].data.toString(), 'from ws');
    ws.close();
    await wsClosed(ws);
  });
});

describe('large and fragmented messages across implementations', () => {
  test('multi-megabyte binary payloads survive with and without compression', async (t) => {
    const payload = crypto.randomBytes(4 * 1024 * 1024);
    const wss = await startEchoServer({ perMessageDeflate: { threshold: 1024 } });
    t.after(() => wss.close());
    const ws = await wsConnect(urlFor(wss), { perMessageDeflate: true });
    const echoed = wsCollect(ws, 1);
    ws.send(payload, { binary: true });
    const [message] = await echoed;
    assert.equal(message.data.equals(payload), true);
    ws.terminate();
    await wsClosed(ws);
  });
});
