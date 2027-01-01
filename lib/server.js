'use strict';

const { EventEmitter } = require('events');
const { getNative } = require('./loader');
const { serverOptions } = require('./options');
const { WebSocket, ADOPT } = require('./websocket');
const { WebSocketError } = require('./errors');

const RUNNING = 0;
const CLOSING = 1;
const CLOSED = 2;

function statusText(code) {
  return {
    400: 'Bad Request', 401: 'Unauthorized', 403: 'Forbidden', 404: 'Not Found', 405: 'Method Not Allowed',
    426: 'Upgrade Required', 429: 'Too Many Requests', 431: 'Request Header Fields Too Large', 500: 'Internal Server Error',
    503: 'Service Unavailable',
  }[code] || 'Response';
}

/**
 * Writes an HTTP error response through a Node.js socket and closes it.
 */
function abortHandshake(socket, code, message, headers) {
  const body = message || statusText(code);
  const all = {
    Connection: 'close',
    'Content-Type': 'text/plain',
    'Content-Length': Buffer.byteLength(body),
    ...headers,
  };
  if (socket.writable) {
    socket.once('finish', () => socket.destroy());
    socket.end(`HTTP/1.1 ${code} ${statusText(code)}\r\n${Object.keys(all).map((name) => `${name}: ${all[name]}\r\n`).join('')}\r\n${body}`);
  } else {
    socket.destroy();
  }
}

let nextTag = 1;

/**
 * WebSocket server, API-compatible with the `ws` package where documented.
 */
class WebSocketServer extends EventEmitter {
  constructor(options, callback) {
    super();
    if (options === undefined || typeof options !== 'object' || options === null) {
      throw new WebSocketError('An options object is required', 'WS_ERR_INVALID_OPTIONS');
    }
    const native = serverOptions(options);
    this.options = { ...options, perMessageDeflate: options.perMessageDeflate === true ? {} : options.perMessageDeflate || false };
    this.clients = options.clientTracking === false ? null : new Set();
    this._state = RUNNING;
    this._pending = new Map();
    this._ws = new Map();
    this._onUpgrade = null;
    this._headers = this.options.headers;
    this._native = new (getNative().NativeWebSocketServer)(native, (err, event) => this._onNativeEvent(err, event));
    if (options.server) {
      if (typeof options.server.on !== 'function') {
        throw new WebSocketError('"server" must be an http.Server or https.Server', 'WS_ERR_INVALID_OPTIONS');
      }
      this._onUpgrade = (req, socket, head) => this.handleUpgrade(req, socket, head);
      options.server.on('upgrade', this._onUpgrade);
    }
    if (typeof callback === 'function') {
      // Like `ws`, the callback receives every connection.
      this.on('connection', callback);
    } else if (callback !== undefined) {
      throw new WebSocketError('The callback must be a function', 'WS_ERR_INVALID_OPTIONS');
    }
  }

  get noServer() {
    return this.options.noServer === true;
  }

  address() {
    if (this._state === CLOSED) return null;
    const address = this._native.address;
    if (!address) return null;
    return { address: address.address, family: address.family, port: address.port };
  }

  close(cb) {
    if (this._state === CLOSED) {
      if (cb) process.nextTick(cb, new Error('The server is not running'));
      return;
    }
    if (cb) this.once('close', cb);
    this._state = CLOSING;
    if (this._onUpgrade && this.options.server) {
      this.options.server.removeListener('upgrade', this._onUpgrade);
      this._onUpgrade = null;
    }
    this._native.close();
    if (this.clients) {
      for (const ws of this.clients) ws.close(1001);
    }
  }

  shouldHandle(req) {
    const { path } = this.options;
    if (path) {
      const pathname = new URL(req.url, 'http://localhost').pathname;
      return typeof path === 'string' ? pathname === path : path.test(pathname);
    }
    return true;
  }

  handleProtocols(protocols, request) {
    return protocols[0];
  }

  /**
   * Upgrades a request received by an external HTTP server
   * (`server: http.createServer()` or `noServer: true`).
   */
  handleUpgrade(req, socket, head, cb) {
    socket.on('error', socketOnError);
    if (this._state === CLOSED || !this._onUpgrade && !this.options.noServer) {
      abortHandshake(socket, 400);
      return;
    }
    const key = req.headers['sec-websocket-key'];
    const version = Number(req.headers['sec-websocket-version']);
    if (req.method !== 'GET') {
      abortHandshake(socket, 405, 'Invalid HTTP method', { Allow: 'HTTP/1.1 GET only' });
      return;
    }
    if (req.headers.upgrade === undefined || req.headers.upgrade.toLowerCase() !== 'websocket') {
      abortHandshake(socket, 400, 'Invalid Upgrade header');
      return;
    }
    if (key === undefined || !/^[+/0-9A-Za-z]{22}==$/.test(key)) {
      abortHandshake(socket, 400, 'Missing or invalid Sec-WebSocket-Key header');
      return;
    }
    if (version !== 8 && version !== 13) {
      abortHandshake(socket, 426, 'Unsupported WebSocket version', { 'Sec-WebSocket-Version': '13' });
      return;
    }
    if (!this.shouldHandle(req)) {
      abortHandshake(socket, 400);
      return;
    }
    if (socket.encrypted) {
      const err = new WebSocketError(
        'Upgrading TLS sockets from an https.Server is not supported: Node.js owns the TLS session. Use the standalone server with the "tls" option instead.',
        'WS_ERR_UNSUPPORTED_OPTION'
      );
      this.emit('wsClientError', err, socket, req);
      abortHandshake(socket, 500);
      return;
    }
    const fd = socket._handle && typeof socket._handle.fd === 'number' ? socket._handle.fd : -1;
    if (fd < 0) {
      const err = new WebSocketError(
        process.platform === 'win32'
          ? 'The "server" and "noServer" modes are not supported on Windows: Node.js does not expose the file descriptor of the HTTP client socket there. Use the standalone server ("port" option) instead.'
          : 'Could not access the socket descriptor of the HTTP client socket',
        'SWS_ERR_SOCKET_FD'
      );
      this.emit('wsClientError', err, socket, req);
      abortHandshake(socket, 500);
      return;
    }
    const tag = nextTag++;
    this._pending.set(tag, { req, socket, cb });
    // Keep Node.js from reading or writing the socket: the addon owns I/O now.
    socket.readable = false;
    socket.writable = false;
    this._native.handleUpgrade(
      { method: req.method, url: req.url, headers: req.headers },
      fd,
      head,
      tag,
      socket.remoteAddress
    );
    // The addon duplicated the descriptor. After `upgrade` Node.js keeps
    // reading the socket, and whichever of the two event loops polled first
    // received the client's bytes; releasing Node's copy leaves the addon as
    // the only reader. Closing a descriptor does not close the connection
    // while the duplicate is open.
    socket.destroy();
  }

  /** Sends `data` to every tracked client (SWS extension, executed natively). */
  broadcast(data, options = {}) {
    const binary = options.binary === undefined ? typeof data !== 'string' : !!options.binary;
    return this._native.broadcast(data, binary, options.compress === undefined ? undefined : !!options.compress);
  }

  _onNativeEvent(err, event) {
    try {
      if (err) {
        this.emit('error', err);
        return;
      }
      switch (event.kind) {
        case 'listening':
          this.emit('listening');
          break;
        case 'upgrade':
          this._decide(event);
          break;
        case 'connection':
          this._connect(event);
          break;
        case 'rejected': {
          const pending = event.tag ? this._pending.get(event.tag) : null;
          if (pending) {
            this._pending.delete(event.tag);
            const error = new WebSocketError(`WebSocket upgrade rejected with HTTP ${event.status}`, 'WS_ERR_HANDSHAKE_REJECTED');
            error.status = event.status;
            this.emit('wsClientError', error, pending.socket, pending.req);
            pending.socket.destroy();
          }
          break;
        }
        case 'error':
          // TLS failures belong to a single client, like Node's `tlsClientError`.
          if (event.tls) this.emit('tlsClientError', new WebSocketError(event.message, 'WS_ERR_TLS'), null);
          else this.emit('error', new WebSocketError(event.message, 'WS_ERR_SERVER'));
          break;
        case 'close':
          this._state = CLOSED;
          this.emit('close');
          break;
        default:
          throw new WebSocketError(`Unknown native server event "${event.kind}"`, 'SWS_ERR_PROTOCOL');
      }
    } catch (error) {
      this.emit('error', error);
    }
  }

  async _decide(event) {
    const pending = event.tag ? this._pending.get(event.tag) : null;
    const req = pending
      ? pending.req
      : this._plainRequest(event);
    const origin = req.headers.origin;
    const info = { secure: !!(req.socket && req.socket.encrypted), origin, req };
    const decide = (accept, protocol, status, body, headers) => {
      const headerList = headers ? Object.keys(headers).map((name) => ({ name, value: String(headers[name]) })) : [];
      this._native.decide(event.id, accept, protocol === false ? undefined : protocol, status, body, headerList);
    };
    try {
      // `headers` lets listeners inspect or extend the 101 response headers.
      // `headers` lets listeners inspect or extend the 101 response headers.
      // Headers from the `headers` option are sent by the native side; only
      // lines added by listeners are passed back through the decision.
      const raw = this._rawHeaders(event.protocol);
      const initial = raw.length;
      this.emit('headers', raw);
      const extra = {};
      for (const line of raw.slice(initial)) {
        const index = line.indexOf(':');
        if (index > 0) extra[line.slice(0, index).trim()] = line.slice(index + 1).trim();
      }
      if (!this.shouldHandle(req)) {
        decide(false, undefined, 400, 'Bad Request');
        return;
      }
      const verify = this.options.verifyClient;
      const accepted = (protocol, extraHeaders) => decide(true, protocol, undefined, undefined, extraHeaders);
      if (verify) {
        if (verify.length >= 2) {
          const result = await new Promise((resolve) => {
            verify(info, (result, code, message, headers) => resolve({ result, code, message, headers }));
          });
          if (result.result !== true) {
            decide(false, undefined, result.code || 401, result.message || statusText(result.code || 401), result.headers);
            return;
          }
          accepted(this._selectProtocol(event, req), result.headers);
          return;
        }
        if (verify(info) !== true) {
          decide(false, undefined, 401, 'Unauthorized');
          return;
        }
      }
      accepted(this._selectProtocol(event, req), extra);
    } catch (error) {
      this.emit('wsClientError', error, pending && pending.socket, req);
      decide(false, undefined, 500, 'Internal Server Error');
    }
  }

  _selectProtocol(event, req) {
    const protocols = event.protocols || [];
    const handleProtocols = this.options.handleProtocols || this.handleProtocols;
    let selected = handleProtocols.call(this, protocols, req);
    if (selected === false || selected === undefined) return undefined;
    if (!protocols.includes(selected)) {
      throw new WebSocketError('handleProtocols selected a protocol that was not offered by the client', 'WS_ERR_INVALID_OPTIONS');
    }
    return selected;
  }

  _rawHeaders(protocol) {
    const lines = [];
    for (const { name, value } of this.options.headers ? Object.keys(this.options.headers).flatMap((name) => [].concat(this.options.headers[name]).map((v) => ({ name, value: v }))) : []) {
      lines.push(`${name}: ${value}`);
    }
    if (protocol) lines.push(`Sec-WebSocket-Protocol: ${protocol}`);
    return lines;
  }

  _plainRequest(event) {
    return {
      method: event.method,
      url: event.url,
      headers: Object.fromEntries((event.headers || []).map(({ name, value }) => [name, value])),
      socket: { remoteAddress: event.remoteAddress, encrypted: !!event.encrypted },
    };
  }

  _connect(event) {
    const pending = event.tag ? this._pending.get(event.tag) : null;
    if (event.tag && !pending) return;
    if (pending) this._pending.delete(event.tag);
    const req = pending ? pending.req : this._plainRequest(event);
    const ws = new WebSocket({
      [ADOPT]: {
        id: event.id,
        req,
        protocol: event.protocol,
        extensions: event.extensions,
        url: `${event.encrypted ? 'wss' : 'ws'}://${(req.headers && req.headers.host) || 'localhost'}${event.url}`,
        callback: (err, ev) => ws._onNativeEvent(err, ev),
        socket: pending && pending.socket,
      },
    });
    this._ws.set(ws, event.id);
    if (this._state === CLOSING) {
      // The connection completed while the server is shutting down.
      ws.close(1001);
    }
    ws.on('close', () => {
      this._ws.delete(ws);
      if (this.clients) this.clients.delete(ws);
      if (pending) pending.socket.destroy();
      if (this._state === CLOSING && (!this.clients || this.clients.size === 0)) {
        this._state = CLOSED;
        this.emit('close');
      }
    });
    ws.on('error', () => {});
    if (this.clients) this.clients.add(ws);
    this.emit('connection', ws, req);
    if (pending && typeof pending.cb === 'function') pending.cb(ws, req);
  }
}

function socketOnError() {
  // The socket is owned by the addon; errors here are not actionable.
}

WebSocketServer.WebSocketServer = WebSocketServer;

module.exports = { WebSocketServer };
