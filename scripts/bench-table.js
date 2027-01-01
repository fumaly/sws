#!/usr/bin/env node
'use strict';

// Prints the Markdown tables of docs/BENCHMARKS.md from one or more raw
// result files of `npm run bench`, so that the published numbers are always
// transcribed from the raw data:
//
//   node scripts/bench-table.js bench/results/<run>.json [bench/results/<run>.json ...]
//
// With several files every figure is given as the range over the runs and
// the ratio uses the medians; CPU time and memory come from the last file.

const fs = require('fs');
const path = require('path');

const files = process.argv.slice(2);
if (!files.length) {
  console.error('usage: node scripts/bench-table.js <result.json> [...]');
  process.exit(2);
}
const runs = files.map((file) => JSON.parse(fs.readFileSync(file, 'utf8')));
const libs = (run) => Object.fromEntries(run.results.map((entry) => [entry.library, entry.workloads]));
const data = runs.map(libs);
// `pick(swsWorkloads, wsWorkloads)` returns `[swsFigure, wsFigure]` for one
// run; the result is the two lists of figures over all runs.
const values = (pick) => {
  const perRun = data.map((workloads) => pick(workloads.sws, workloads.ws));
  return [perRun.map((pair) => pair[0]), perRun.map((pair) => pair[1])];
};
const median = (list) => {
  const sorted = [...list].sort((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
};
const num = (value, digits = 0) => value.toLocaleString('en-US', { maximumFractionDigits: digits, minimumFractionDigits: digits });
// One figure, or "low–high" when the runs disagree by more than 5 %.
const spread = (list, digits) => {
  const low = Math.min(...list);
  const high = Math.max(...list);
  return high - low > high * 0.05 ? `${num(low, digits)}–${num(high, digits)}` : num(median(list), digits);
};

const sizes = runs[0].parameters.sizes;
const lines = [];
lines.push('| Workload | `ws` 8.23.4 | SWS 0.1.0 | SWS vs `ws` |');
lines.push('|---|---:|---:|---:|');
for (const size of sizes) {
  const key = `throughput_${size}B`;
  const [sws, ws] = values((s, w) => [s[key].messagesPerSecond, w[key].messagesPerSecond]);
  const [swsMbs, wsMbs] = values((s, w) => [s[key].megabytesPerSecond, w[key].megabytesPerSecond]);
  const label = size >= 1024 * 1024 ? `${size / 1024 / 1024} MiB` : size >= 1024 ? `${size / 1024} KiB` : `${size} B`;
  lines.push(`| Throughput, ${label} messages | ${spread(ws)} msg/s (${spread(wsMbs)} MB/s) | ${spread(sws)} msg/s (${spread(swsMbs)} MB/s) | ${num(median(sws) / median(ws), 2)}x |`);
}
{
  const [p50s, wsP50s] = values((s, w) => [s.latency.p50Us, w.latency.p50Us]);
  const [p99s, wsP99s] = values((s, w) => [s.latency.p99Us, w.latency.p99Us]);
  lines.push(`| Round-trip latency, p50 / p99 | ${spread(wsP50s)} / ${spread(wsP99s)} µs | ${spread(p50s)} / ${spread(p99s)} µs | ${num(median(p50s) / median(wsP50s), 2)}x the p50 latency |`);
}
{
  const [sws, ws] = values((s, w) => [s.broadcast.messagesPerSecond, w.broadcast.messagesPerSecond]);
  lines.push(`| Broadcast to ${runs[0].parameters.broadcastClients} clients, 256 B messages | ${spread(ws)} msg/s | ${spread(sws)} msg/s | ${num(median(sws) / median(ws), 2)}x |`);
}
{
  const [sws, ws] = values((s, w) => [s.connections.sequentialPerSecond, w.connections.sequentialPerSecond]);
  lines.push(`| Connect, handshake, close (sequential) | ${spread(ws)} conn/s | ${spread(sws)} conn/s | ${num(median(sws) / median(ws), 2)}x |`);
}
{
  const [sws, ws] = values((s, w) => [s.connections.parallelPerSecond, w.connections.parallelPerSecond]);
  lines.push(`| Connect, handshake, close (${runs[0].parameters.connectParallel / 4} in parallel) | ${spread(ws)} conn/s | ${spread(sws)} conn/s | ${num(median(sws) / median(ws), 2)}x |`);
}

lines.push('');
lines.push('| Workload | `ws` CPU (user + system) | SWS CPU (user + system) | `ws` RSS change | SWS RSS change |');
lines.push('|---|---:|---:|---:|---:|');
const last = data[data.length - 1];
const mib = (bytes) => `${bytes >= 0 ? '+' : '−'}${num(Math.abs(bytes) / 1048576, 1)} MiB`;
const cpuRow = (label, key) => {
  const s = last.sws[key];
  const w = last.ws[key];
  const total = (x) => x.cpuUserMs + x.cpuSystemMs;
  lines.push(`| ${label} | ${(w.cpuUserMs / 1000).toFixed(2)} s + ${(w.cpuSystemMs / 1000).toFixed(2)} s (${(total(w) / 1000).toFixed(1)} s) | ${(s.cpuUserMs / 1000).toFixed(2)} s + ${(s.cpuSystemMs / 1000).toFixed(2)} s (${(total(s) / 1000).toFixed(1)} s) | ${mib(w.rssDeltaBytes)} | ${mib(s.rssDeltaBytes)} |`);
};
sizes.forEach((size) => {
  const key = `throughput_${size}B`;
  const messages = last.sws[key].messages;
  const gigabytes = (messages * size) / 1024 ** 3;
  const label = size >= 1024 * 1024 ? `${size / 1024 / 1024} MiB` : size >= 1024 ? `${size / 1024} KiB` : `${size} B`;
  cpuRow(`Throughput, ${label} (${num(messages)} messages, ${gigabytes >= 1 ? gigabytes.toFixed(1) + ' GiB' : (gigabytes * 1024).toFixed(0) + ' MiB'})`, key);
});
cpuRow(`Round-trip latency (${num(last.sws.latency.rounds)} rounds)`, 'latency');
cpuRow(`Broadcast (${num(last.sws.broadcast.messages)} messages)`, 'broadcast');
console.log(lines.join('\n'));
console.error(`tables from: ${files.map((file) => path.basename(file)).join(', ')}`);
