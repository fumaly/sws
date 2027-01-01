'use strict';

// Autobahn fuzzing-server testee: a client that runs every case published by
// `wstest -m fuzzingserver` and reports results back to it.

const SWS = require('..');
const host = process.env.AUTOBAHN_HOST || '127.0.0.1';
const port = Number(process.env.AUTOBAHN_PORT || 9099);
const agent = process.env.DEFLATE === '1' ? 'SWS-deflate' : 'SWS';

// The fuzzing server's control API is WebSocket based: the client opens a
// WebSocket to a control path and receives one JSON document as a message.
function control(path, { answerRequired = true } = {}) {
  return new Promise((resolve, reject) => {
    const ws = new SWS.WebSocket(`ws://${host}:${port}${path}`);
    let settled = false;
    const finish = (err, value) => {
      if (settled) return;
      settled = true;
      if (err) reject(err);
      else resolve(value);
      ws.terminate();
    };
    const timer = setTimeout(() => finish(new Error(`control request ${path} timed out`)), 30000);
    timer.unref?.();
    ws.on('message', (data) => {
      clearTimeout(timer);
      // Answers are JSON documents, except for the bare case count.
      const text = data.toString();
      try {
        finish(null, JSON.parse(text));
      } catch (err) {
        if (/^\d+$/.test(text.trim())) finish(null, text.trim());
        else finish(new Error(`control request ${path} returned invalid JSON`));
      }
    });
    ws.on('error', (err) => finish(err));
    ws.on('close', () => {
      clearTimeout(timer);
      if (answerRequired) finish(new Error(`control request ${path} closed without an answer`));
      else finish(null, null);
    });
  });
}

function runCase(id) {
  return new Promise((resolve) => {
    const ws = new SWS.WebSocket(`ws://${host}:${port}/runCase?case=${id}&agent=${agent}`, { perMessageDeflate: process.env.DEFLATE === '1', handshakeTimeout: 60000, maxPayload: 256 * 1024 * 1024 });
    let done = false;
    const finish = () => { if (!done) { done = true; resolve(); } };
    ws.on('open', () => console.log(`case ${id}: open`));
    ws.on('message', (data, isBinary) => {
      if (ws.readyState === SWS.WebSocket.OPEN) ws.send(data, { binary: isBinary });
    });
    ws.on('close', (code, reason) => { console.log(`case ${id}: closed ${code} ${reason}`); finish(); });
    ws.on('error', (err) => { console.log(`case ${id}: error ${err.message}`); });
    // Safety net: Autobahn cases never take longer than this.
    const timer = setTimeout(finish, 30000);
    timer.unref?.();
    ws.on('close', () => clearTimeout(timer));
  });
}

(async () => {
  // `/getCaseCount` answers with the bare number of cases.
  const count = Number(await control('/getCaseCount'));
  console.log(`running ${count} cases against ws://${host}:${port}`);
  for (let i = 1; i <= count; i++) await runCase(i);
  // Ask the fuzzing server to write its report files.
  await control(`/updateReports?run=autobahn&agent=${encodeURIComponent(agent)}`, { answerRequired: false });
  console.log('reports updated');
  process.exit(0);
})().catch((err) => { console.error(err); process.exit(1); });
