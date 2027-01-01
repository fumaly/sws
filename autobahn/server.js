'use strict';

// Autobahn fuzzing-client testee: a server that echoes every message back
// (text as text, binary as binary). See https://autobahn-testsuite.readthedocs.io/.

const SWS = require('..');
const port = Number(process.env.PORT || 9001);
const wss = new SWS.WebSocketServer({ port, host: '127.0.0.1', maxPayload: 256 * 1024 * 1024, perMessageDeflate: process.env.DEFLATE === '1' });
wss.on('listening', () => console.log(`autobahn testee listening on ws://127.0.0.1:${port}`));
wss.on('connection', (ws) => {
  ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary }));
});
wss.on('error', (err) => { console.error(err); process.exit(1); });
