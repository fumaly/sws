'use strict';

const { Duplex } = require('stream');

/**
 * Creates a `Duplex` stream over a `WebSocket`, like `ws.createWebSocketStream`.
 * Writes become WebSocket messages; received messages are pushed as data.
 */
function createWebSocketStream(ws, options = {}) {
  let resumeReceived = false;
  const stream = new Duplex({
    objectMode: false,
    ...options,
    write(chunk, encoding, callback) {
      if (ws.readyState !== ws.OPEN) {
        callback(new Error('WebSocket is not open'));
        return;
      }
      ws.send(chunk, { binary: typeof chunk !== 'string' }, callback);
    },
    read() {
      if (resumeReceived) return;
      resumeReceived = true;
      ws.on('message', (data, isBinary) => {
        if (!isBinary && !(data instanceof Buffer)) data = Buffer.from(data);
        if (!stream.push(data)) {
          resumeReceived = false;
          ws.pause();
          process.nextTick(() => {
            if (!resumeReceived) {
              resumeReceived = true;
              ws.resume();
            }
          });
        }
      });
    },
  });
  ws.on('close', (code, reason) => {
    stream.emit('close', code, reason);
    stream.push(null);
  });
  ws.on('error', (err) => stream.destroy(err));
  stream.on('close', () => ws.terminate());
  return stream;
}

module.exports = { createWebSocketStream };
