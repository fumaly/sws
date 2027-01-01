#!/usr/bin/env node
'use strict';

// Reproducible benchmarks comparing `speedywebsockets` with `ws`.
//
// Every workload runs the same code path for both libraries in the same
// process, sequentially, with warm-up iterations. Raw numbers are written to
// bench/results/<timestamp>.json; a markdown table is printed.

const fs = require('fs');
const os = require('os');
const path = require('path');
const { EventEmitter } = require('events');
const SWS = require('..');
const WS = require('ws');
const WS_VERSION = require('ws/package.json').version;

const QUICK = process.argv.includes('--quick');
// `--only=latency,connections` runs a subset of the workloads (repeating a
// single workload is the usual reason); `throughput` covers every size.
const ONLY = (process.argv.find((arg) => arg.startsWith('--only=')) || '').slice(7).split(',').filter(Boolean);
const wanted = (name) => ONLY.length === 0 || ONLY.includes(name);
const SIZES = QUICK ? [16, 1024, 65536] : [16, 1024, 65536, 1048576];
const THROUGHPUT_MESSAGES = QUICK ? 20000 : 200000;
// Largest payloads send fewer messages so every size transfers a comparable
// amount of data (about 13-20 GiB in a full run).
const THROUGHPUT_MAX_BYTES = QUICK ? 512 * 1024 * 1024 : 20 * 1024 * 1024 * 1024;
const messagesFor = (size) => Math.max(2000, Math.min(THROUGHPUT_MESSAGES, Math.floor(THROUGHPUT_MAX_BYTES / size)));
const LATENCY_ROUNDS = QUICK ? 2000 : 10000;
const BROADCAST_CLIENTS = QUICK ? 50 : 200;
const BROADCAST_ROUNDS = QUICK ? 20 : 100;
const CONNECT_SEQUENTIAL = QUICK ? 200 : 2000;
const CONNECT_PARALLEL = QUICK ? 100 : 500;

/** Adapts both libraries to a common surface so workloads are identical. */
function makeLibrary(name) {
  if (name === 'sws') {
    return {
      name,
      WebSocket: SWS.WebSocket,
      async serve(port, handler) {
        const wss = new SWS.WebSocketServer({ port, host: '127.0.0.1' });
        if (handler) wss.on('connection', handler);
        if (port === 0) await new Promise((resolve) => wss.once('listening', resolve));
        return wss;
      },
      close(server) {
        return new Promise((resolve) => server.close(resolve));
      },
    };
  }
  return {
    name,
    WebSocket: WS.WebSocket,
    async serve(port, handler) {
      const wss = new WS.WebSocketServer({ port, host: '127.0.0.1' });
      if (handler) wss.on('connection', handler);
      if (port === 0) await new Promise((resolve) => wss.once('listening', resolve));
      return wss;
    },
    close(server) {
      return new Promise((resolve) => server.close(resolve));
    },
  };
}

function connect(Lib, port) {
  return new Promise((resolve, reject) => {
    const ws = new Lib.WebSocket(`ws://127.0.0.1:${port}`);
    ws.once('open', () => resolve(ws));
    ws.once('error', reject);
  });
}

function waitForClose(ws) {
  return new Promise((resolve) => ws.once('close', resolve));
}

// Acknowledgement unit of the throughput workload: the server acknowledges
// the last message of every unit, and a unit ends after this many messages
// or this many bytes, whichever comes first.
const UNIT_MESSAGES = 1000;
const UNIT_BYTES = 8 * 1024 * 1024;
// Units the client may have in flight; keeps at most 32 MiB buffered.
const UNITS_IN_FLIGHT = 4;

function unitMessages(size) {
  return Math.max(1, Math.min(UNIT_MESSAGES, Math.floor(UNIT_BYTES / size)));
}

/** One-way throughput: the client streams messages and the server
 * acknowledges every unit; several units are in flight so the client keeps
 * sending while acknowledgements are on their way. An empty text message
 * marks the end of the stream; the measurement ends when the server
 * acknowledged that marker, so every payload was received. */
async function throughput(Lib, port, size, total = messagesFor(size)) {
  const payload = Buffer.alloc(size, 65);
  const unit = unitMessages(size);
  const ws = await connect(Lib, port);
  const started = process.hrtime.bigint();
  let sent = 0;
  let acks = 0;
  await new Promise((resolve, reject) => {
    ws.on('error', reject);
    ws.on('close', () => reject(new Error('connection closed during the throughput run')));
    const pump = () => {
      while (sent < total && sent < (acks + UNITS_IN_FLIGHT) * unit) {
        ws.send(payload, { binary: true });
        sent++;
      }
      if (sent === total && !marked) {
        marked = true;
        ws.send('', { binary: false });
      }
    };
    ws.on('message', (data) => {
      if (data.length === 1 && data[0] === 101) resolve();
      else {
        acks++;
        pump();
      }
    });
    let marked = false;
    pump();
  });
  const elapsedNs = Number(process.hrtime.bigint() - started);
  ws.close();
  await waitForClose(ws);
  return { messages: total, bytes: total * size, elapsedNs };
}

/** Ping-pong latency: the client waits for each echo before sending again. */
async function latency(Lib, port, rounds = LATENCY_ROUNDS) {
  const ws = await connect(Lib, port);
  const samples = new Float64Array(rounds);
  for (let i = 0; i < rounds; i++) {
    const start = process.hrtime.bigint();
    await new Promise((resolve) => { ws.once('message', resolve); ws.send('p'); });
    samples[i] = Number(process.hrtime.bigint() - start) / 1e3;
  }
  ws.close();
  await waitForClose(ws);
  const sorted = Array.from(samples).sort((a, b) => a - b);
  const avg = sorted.reduce((sum, value) => sum + value, 0) / rounds;
  return {
    rounds,
    avgUs: avg,
    p50Us: sorted[Math.floor(rounds * 0.5)],
    p99Us: sorted[Math.floor(rounds * 0.99)],
    maxUs: sorted[rounds - 1],
  };
}

/** Server fans a message out to every connected client. */
async function broadcast(Lib, port) {
  const sockets = [];
  for (let i = 0; i < BROADCAST_CLIENTS; i++) sockets.push(await connect(Lib, port));
  const payload = Buffer.alloc(256, 66);
  const perClient = new Map(sockets.map((ws) => [ws, 0]));
  const done = new Promise((resolve) => {
    let finished = 0;
    for (const ws of sockets) {
      ws.on('message', () => {
        perClient.set(ws, perClient.get(ws) + 1);
        if (perClient.get(ws) === BROADCAST_ROUNDS && ++finished === BROADCAST_CLIENTS) resolve();
      });
    }
  });
  const server = Lib._server;
  const started = process.hrtime.bigint();
  for (let round = 0; round < BROADCAST_ROUNDS; round++) {
    if (Lib.name === 'sws') server.broadcast(payload, { binary: true });
    else for (const client of server.clients) client.send(payload, { binary: true });
  }
  await done;
  const elapsedNs = Number(process.hrtime.bigint() - started);
  for (const ws of sockets) ws.close();
  await Promise.all(sockets.map(waitForClose));
  return { clients: BROADCAST_CLIENTS, rounds: BROADCAST_ROUNDS, messages: BROADCAST_CLIENTS * BROADCAST_ROUNDS, elapsedNs };
}

/** Sequential and parallel connect/handshake/close cycles. */
async function connections(Lib, port) {
  const started = process.hrtime.bigint();
  for (let i = 0; i < CONNECT_SEQUENTIAL; i++) {
    const ws = await connect(Lib, port);
    ws.close();
    await waitForClose(ws);
  }
  const sequentialNs = Number(process.hrtime.bigint() - started);
  const parallelStarted = process.hrtime.bigint();
  let next = 0;
  await Promise.all(Array.from({ length: CONNECT_PARALLEL }, async () => {
    while (next < CONNECT_PARALLEL * 4) {
      const index = next++;
      const ws = await connect(Lib, port);
      ws.close();
      await waitForClose(ws);
    }
  }));
  const parallelNs = Number(process.hrtime.bigint() - parallelStarted);
  return { sequential: CONNECT_SEQUENTIAL, sequentialNs, parallel: CONNECT_PARALLEL * 4, parallelNs };
}

function measure(fn) {
  const cpu = process.cpuUsage();
  const rssBefore = process.memoryUsage().rss;
  return fn().then((result) => ({
    ...result,
    cpuUserMs: process.cpuUsage(cpu).user / 1e3,
    cpuSystemMs: process.cpuUsage(cpu).system / 1e3,
    rssDeltaBytes: process.memoryUsage().rss - rssBefore,
  }));
}

const progress = (message) => console.error(`[${new Date().toISOString().slice(11, 19)}] ${message}`);

async function runLibrary(name) {
  progress(`start ${name}`);
  const Lib = makeLibrary(name);
  const results = { library: name, version: name === 'sws' ? require('../package.json').version : WS_VERSION, workloads: {} };
  // Throughput + latency server (echoes nothing; counts messages and acks every 1000th).
  {
    // Every connection counts its own units; all messages of a run have
    // the same size, which the server reads from the first message.
    const wss = await Lib.serve(0, (ws) => {
      let count = 0;
      let unit = 1;
      ws.on('message', (data, isBinary) => {
        // The empty text message is the end-of-stream marker: answer "e".
        if (!isBinary && data.length === 0) {
          ws.send('e', { binary: false });
          return;
        }
        if (count === 0) unit = unitMessages(data.length);
        count++;
        if (count % unit === 0) ws.send('k', { binary: false });
      });
    });
    Lib._server = wss;
    const port = wss.address().port;
    for (const size of wanted('throughput') ? SIZES : []) {
      // Warm-up with the same protocol as the measurement.
      progress(`${name}: throughput ${size} B`);
      await throughput(Lib, port, size, unitMessages(size) * UNITS_IN_FLIGHT * 2);
      const run = await measure(() => throughput(Lib, port, size));
      results.workloads[`throughput_${size}B`] = {
        messagesPerSecond: run.messages / (run.elapsedNs / 1e9),
        megabytesPerSecond: run.bytes / 1e6 / (run.elapsedNs / 1e9),
        messages: run.messages,
        elapsedMs: run.elapsedNs / 1e6,
        cpuUserMs: run.cpuUserMs,
        cpuSystemMs: run.cpuSystemMs,
        rssDeltaBytes: run.rssDeltaBytes,
      };
    }
    // Latency and broadcast need an echo server.
    await Lib.close(wss);
    if (!wanted('latency') && !wanted('broadcast')) return connectionsOnly(name, Lib, results);
    const echo = await Lib.serve(0, (ws) => ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary })));
    Lib._server = echo;
    const echoPort = echo.address().port;
    if (wanted('latency')) {
      progress(`${name}: latency`);
      await latency(Lib, echoPort, Math.min(200, LATENCY_ROUNDS));
      results.workloads.latency = await measure(() => latency(Lib, echoPort));
    }
    if (wanted('broadcast')) {
      progress(`${name}: broadcast`);
      results.workloads.broadcast = await measure(async () => {
        const run = await broadcast(Lib, echoPort);
        return {
          messagesPerSecond: run.messages / (run.elapsedNs / 1e9),
          messages: run.messages,
          elapsedMs: run.elapsedNs / 1e6,
          cpuUserMs: run.cpuUserMs,
          cpuSystemMs: run.cpuSystemMs,
        };
      });
    }
    await Lib.close(echo);
    return connectionsOnly(name, Lib, results);
  }
}

/** Connect/handshake/close cycles against a server that echoes nothing. */
async function connectionsOnly(name, Lib, results) {
  if (!wanted('connections')) return results;
  {
    const wss = await Lib.serve(0);
    Lib._server = wss;
    const port = wss.address().port;
    progress(`${name}: connections`);
    const run = await measure(() => connections(Lib, port));
    results.workloads.connections = {
      sequentialPerSecond: run.sequential / (run.sequentialNs / 1e9),
      parallelPerSecond: run.parallel / (run.parallelNs / 1e9),
      sequential: run.sequential,
      parallel: run.parallel,
    };
    await Lib.close(wss);
  }
  return results;
}

function format(number, digits = 0) {
  return number.toLocaleString('en-US', { maximumFractionDigits: digits, minimumFractionDigits: digits });
}

function summarize(results) {
  const [sws, ws] = results;
  const rows = [];
  const ratio = (a, b) => (b ? a / b : 0);
  // Rows appear only for workloads both libraries measured (`--only`).
  const both = (name) => sws.workloads[name] && ws.workloads[name];
  for (const size of SIZES) {
    const key = `throughput_${size}B`;
    if (both(key)) {
      rows.push(`| Throughput ${size} B messages | ${format(ws.workloads[key].messagesPerSecond)} msg/s | ${format(sws.workloads[key].messagesPerSecond)} msg/s | ${ratio(sws.workloads[key].messagesPerSecond, ws.workloads[key].messagesPerSecond).toFixed(2)}x |`);
    }
  }
  if (both('latency')) {
    // Lower is better here, so the ratio is stated as a multiple of ws's
    // latency rather than as a "faster" factor.
    const { latency: a } = sws.workloads;
    const { latency: b } = ws.workloads;
    rows.push(`| Round-trip latency (p50 / p99) | ${format(b.p50Us)} / ${format(b.p99Us)} µs | ${format(a.p50Us)} / ${format(a.p99Us)} µs | ${ratio(a.p50Us, b.p50Us).toFixed(2)}x the p50 latency |`);
  }
  if (both('broadcast')) {
    rows.push(`| Broadcast ${BROADCAST_CLIENTS} clients | ${format(ws.workloads.broadcast.messagesPerSecond)} msg/s | ${format(sws.workloads.broadcast.messagesPerSecond)} msg/s | ${ratio(sws.workloads.broadcast.messagesPerSecond, ws.workloads.broadcast.messagesPerSecond).toFixed(2)}x |`);
  }
  if (both('connections')) {
    const { connections: a } = sws.workloads;
    const { connections: b } = ws.workloads;
    rows.push(`| Connect/handshake/close (sequential) | ${format(b.sequentialPerSecond)} conn/s | ${format(a.sequentialPerSecond)} conn/s | ${ratio(a.sequentialPerSecond, b.sequentialPerSecond).toFixed(2)}x |`);
    rows.push(`| Connect/handshake/close (${CONNECT_PARALLEL} in parallel) | ${format(b.parallelPerSecond)} conn/s | ${format(a.parallelPerSecond)} conn/s | ${ratio(a.parallelPerSecond, b.parallelPerSecond).toFixed(2)}x |`);
  }
  return rows.join('\n');
}

(async () => {
  const order = process.argv.includes('--ws-first') ? ['ws', 'sws'] : ['sws', 'ws'];
  const results = [];
  for (const name of order) results.push(await runLibrary(name));
  const byName = { sws: results.find((r) => r.library === 'sws'), ws: results.find((r) => r.library === 'ws') };
  const report = {
    generatedAt: new Date().toISOString(),
    node: process.version,
    platform: `${process.platform} ${process.arch}`,
    cpu: os.cpus()[0]?.model,
    cpuCount: os.cpus().length,
    quick: QUICK,
    parameters: { sizes: SIZES, throughputMessages: SIZES.map(messagesFor), latencyRounds: LATENCY_ROUNDS, broadcastClients: BROADCAST_CLIENTS, broadcastRounds: BROADCAST_ROUNDS, connectSequential: CONNECT_SEQUENTIAL, connectParallel: CONNECT_PARALLEL * 4 },
    results: [byName.sws, byName.ws],
  };
  const outDir = path.join(__dirname, 'results');
  fs.mkdirSync(outDir, { recursive: true });
  const file = path.join(outDir, `${report.generatedAt.replace(/[:.]/g, '-')}-${process.platform}-${process.arch}${QUICK ? '-quick' : ''}.json`);
  fs.writeFileSync(file, JSON.stringify(report, null, 2));
  console.log(`\n| Workload | ws ${WS_VERSION} | speedywebsockets ${report.results[0].version} | SWS vs ws |`);
  console.log('|---|---:|---:|---:|');
  console.log(summarize([byName.sws, byName.ws]));
  console.log(`\nraw results: ${path.relative(process.cwd(), file)}`);
  // Memory and CPU per workload are in the raw file; print the headline numbers.
  for (const r of report.results) {
    const first = r.workloads[`throughput_${SIZES[1]}B`];
    if (!first) continue;
    console.log(`${r.library}: ${SIZES[1]} B throughput used ${format(first.cpuUserMs)} ms user + ${format(first.cpuSystemMs)} ms system CPU, RSS delta ${(first.rssDeltaBytes / 1048576).toFixed(1)} MiB`);
  }
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
