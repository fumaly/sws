'use strict';

const { once } = require('events');
const fs = require('fs');
const http = require('http');
const path = require('path');
const SWS = require('..');

const FIXTURES = path.join(__dirname, 'fixtures');

/** PEM key and certificate for 127.0.0.1, so TLS tests need no `openssl` binary. */
function tlsFixture() {
  return {
    key: fs.readFileSync(path.join(FIXTURES, 'tls-key.pem'), 'utf8'),
    cert: fs.readFileSync(path.join(FIXTURES, 'tls-cert.pem'), 'utf8'),
  };
}

/** Starts an echo server on a random port. */
async function startEchoServer(options = {}, handler) {
  const wss = new SWS.WebSocketServer({ port: 0, ...options });
  wss.on('connection', (ws, req) => {
    if (handler) return handler(ws, req);
    ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary }));
  });
  await once(wss, 'listening');
  return wss;
}

function urlFor(wss, protocol = 'ws') {
  const { port } = wss.address();
  return `${protocol}://127.0.0.1:${port}`;
}

/** Connects and resolves once the socket is open. */
async function connect(url, options, protocols) {
  const ws = protocols === undefined ? new SWS.WebSocket(url, options) : new SWS.WebSocket(url, protocols, options);
  await once(ws, 'open');
  return ws;
}

/** Collects messages until `count` is reached. */
function collect(ws, count = 1) {
  return new Promise((resolve, reject) => {
    const messages = [];
    ws.on('message', (data, isBinary) => {
      messages.push({ data, isBinary });
      if (messages.length === count) resolve(messages);
    });
    ws.on('error', reject);
    ws.on('close', (code) => reject(new Error(`closed early with ${code}`)));
  });
}

/** Resolves with the close event arguments. */
function closed(ws) {
  // Bounded: a socket that never reports `close` must fail the test in
  // seconds with a readable message instead of stalling the whole file
  // until the runner's file timeout.
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('timed out after 10000 ms waiting for the "close" event')), 10000);
    timer.unref();
    ws.once('close', (code, reason) => {
      clearTimeout(timer);
      resolve({ code, reason });
    });
  });
}

/** Starts a plain Node.js HTTP server and resolves once it listens. */
async function startHttpServer(handler) {
  const server = http.createServer(handler || ((req, res) => res.writeHead(404).end()));
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return server;
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Polls `condition` every 10 ms until it holds or `ms` elapsed. */
async function waitFor(condition, ms = 5000) {
  const deadline = Date.now() + ms;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error('condition was not met in time');
    await delay(10);
  }
}

/**
 * Waits until the server tracks `count` clients. The server-side `connection`
 * event can run after the client's `open` event, so `wss.clients.size` is not
 * final when `connect()` resolves.
 */
function waitForClients(wss, count, ms = 5000) {
  return waitFor(() => wss.clients !== null && wss.clients.size === count, ms);
}

/**
 * Like `events.once`, but rejects instead of leaving the test pending forever
 * when the event never arrives: a missing event must fail the test, not hang
 * the whole runner.
 */
async function waitForEvent(emitter, event, ms = 10000) {
  let timer;
  const timeout = new Promise((resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`timed out after ${ms} ms waiting for "${event}"`)), ms);
  });
  try {
    return await Promise.race([once(emitter, event), timeout]);
  } finally {
    clearTimeout(timer);
  }
}

module.exports = {
  SWS,
  startEchoServer,
  urlFor,
  connect,
  collect,
  closed,
  startHttpServer,
  delay,
  waitFor,
  waitForClients,
  waitForEvent,
  tlsFixture,
};
