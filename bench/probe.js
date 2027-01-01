#!/usr/bin/env node
'use strict';

// Diagnostic for the benchmark results: attributes the cost of the small
// message workload to thread wake-ups and system calls by reading the
// kernel's accounting for this process (/proc/self/io and per-thread
// context switches) before and after a workload. No instrumentation of the
// libraries themselves is needed, so the numbers describe the real code path.
//
//   node bench/probe.js            # 16 B and 1 KiB throughputs, both libraries
//   node bench/probe.js --latency  # round-trip latency workload instead

const fs = require('fs');
const path = require('path');
const SWS = require('..');
const WS = require('ws');

const LATENCY = process.argv.includes('--latency');
const SIZES = LATENCY ? [1] : [16, 1024];
const MESSAGES = LATENCY ? 5000 : 200000;

function readCounters() {
  const io = Object.fromEntries(fs.readFileSync('/proc/self/io', 'utf8').trim().split('\n').map((line) => line.split(': ').map((part, index) => (index ? Number(part) : part))));
  const usage = process.resourceUsage();
  const cpu = process.cpuUsage();
  return {
    ...io,
    voluntary: usage.voluntaryContextSwitches,
    involuntary: usage.involuntaryContextSwitches,
    user: cpu.user,
    system: cpu.system,
  };
}

function diff(before, after) {
  const out = {};
  for (const key of Object.keys(after)) out[key] = after[key] - before[key];
  return out;
}

async function serve(Lib, handler) {
  const wss = new Lib.WebSocketServer({ port: 0, host: '127.0.0.1' });
  if (handler) wss.on('connection', handler);
  await new Promise((resolve) => wss.once('listening', resolve));
  return wss;
}

function connect(Lib, port) {
  return new Promise((resolve, reject) => {
    const ws = new Lib.WebSocket(`ws://127.0.0.1:${port}`);
    ws.once('open', () => resolve(ws));
    ws.once('error', reject);
  });
}

async function throughput(Lib, port, size) {
  const payload = Buffer.alloc(size, 65);
  const unit = Math.max(1, Math.min(1000, Math.floor((8 * 1024 * 1024) / size)));
  const ws = await connect(Lib, port);
  await new Promise((resolve, reject) => {
    let sent = 0;
    let acks = 0;
    let marked = false;
    ws.on('error', reject);
    const pump = () => {
      while (sent < MESSAGES && sent < (acks + 4) * unit) {
        ws.send(payload, { binary: true });
        sent++;
      }
      if (sent === MESSAGES && !marked) {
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
    pump();
  });
  ws.close();
}

async function latency(Lib, port, rounds = MESSAGES) {
  const ws = await connect(Lib, port);
  for (let i = 0; i < rounds; i++) {
    await new Promise((resolve) => {
      ws.once('message', resolve);
      ws.send('p');
    });
  }
  ws.close();
}

async function run(Lib, label) {
  for (const size of SIZES) {
    const wss = await serve(Lib, LATENCY ? (ws) => ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary })) : (ws) => {
      let count = 0;
      const unit = Math.max(1, Math.min(1000, Math.floor((8 * 1024 * 1024) / size)));
      ws.on('message', (data, isBinary) => {
        if (!isBinary && data.length === 0) {
          ws.send('e', { binary: false });
          return;
        }
        if (++count % unit === 0) ws.send('k', { binary: false });
      });
    });
    const port = wss.address().port;
    if (!LATENCY) await throughput(Lib, port, size);
    else await latency(Lib, port, 500);
    const before = readCounters();
    const started = process.hrtime.bigint();
    if (!LATENCY) await throughput(Lib, port, size);
    else await latency(Lib, port);
    const elapsedMs = Number(process.hrtime.bigint() - started) / 1e6;
    const d = diff(before, readCounters());
    const perMessage = (value) => (value / MESSAGES).toFixed(3);
    console.log(`${label} ${LATENCY ? 'latency' : `${size} B`}: ${elapsedMs.toFixed(0)} ms, ${(MESSAGES / (elapsedMs / 1000)).toFixed(0)} msg/s, ${LATENCY ? `${((elapsedMs * 1000) / MESSAGES).toFixed(1)} us/round trip, ` : ''}per message: ${perMessage(d.syscw)} write syscalls, ${perMessage(d.syscr)} read syscalls, ${perMessage(d.voluntary)} context switches (sleeps), CPU ${(d.user / 1000 + d.system / 1000).toFixed(0)} ms`);
    await new Promise((resolve) => wss.close(resolve));
  }
}

(async () => {
  const label = (Lib) => (Lib === WS ? `ws ${require('ws/package.json').version}` : `SWS ${require('../package.json').version}`);
  for (const Lib of [SWS, WS]) await run(Lib, label(Lib));
})().catch((err) => {
  console.error(err);
  process.exit(1);
});
