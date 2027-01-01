'use strict';

const { WebSocket } = require('./lib/websocket');
const { WebSocketServer } = require('./lib/server');
const { createWebSocketStream } = require('./lib/stream');
const { WebSocketError } = require('./lib/errors');

module.exports = WebSocket;
module.exports.WebSocket = WebSocket;
module.exports.WebSocketServer = WebSocketServer;
module.exports.Server = WebSocketServer;
module.exports.createWebSocketStream = createWebSocketStream;
module.exports.WebSocketError = WebSocketError;
