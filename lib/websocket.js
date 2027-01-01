'use strict';

const { EventEmitter } = require('events');
const { getNative } = require('./loader');
const { clientOptions } = require('./options');
const { WebSocketError } = require('./errors');

// Frames requested during one JavaScript turn are handed to the native
// layer together, which writes them with one system call when the
// connection is idle. A batch that reaches these bounds is handed over at
// once instead of at the end of the turn.
const OUTBOX_MAX_ITEMS = 256;
const OUTBOX_MAX_BYTES = 64 * 1024;
// Flag bits of the native `sendBatch` call.
const FLAG_BINARY_SET = 1;
const FLAG_FIN = 2;
const FLAG_COMPRESS_SET = 4;
const FLAG_COMPRESS_TRUE = 8;
const FLAG_BINARY = 16;
const SEND_OPTIONS = new Set(['binary', 'compress', 'mask', 'fin']);
// Reasons for the statuses a WebSocket handshake usually returns.
const STATUS_MESSAGES = {
  200: 'OK', 301: 'Moved Permanently', 302: 'Found', 303: 'See Other', 307: 'Temporary Redirect',
  308: 'Permanent Redirect', 400: 'Bad Request', 401: 'Unauthorized', 403: 'Forbidden',
  404: 'Not Found', 405: 'Method Not Allowed', 406: 'Not Acceptable', 410: 'Gone',
  426: 'Upgrade Required', 429: 'Too Many Requests', 500: 'Internal Server Error',
  502: 'Bad Gateway', 503: 'Service Unavailable',
};

// Ready state constants, shared with the WHATWG API.
const CONNECTING = 0;
const OPEN = 1;
const CLOSING = 2;
const CLOSED = 3;
const READY_STATE_NAMES = ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED'];

/** Marker for internal construction of server-side sockets. */
const ADOPT = Symbol('sws.adopt');

function toBuffer(data) {
  if (Buffer.isBuffer(data)) return data;
  if (data instanceof ArrayBuffer) return Buffer.from(data);
  if (ArrayBuffer.isView(data)) return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  throw new TypeError('The first argument must be of type string or an instance of Buffer, ArrayBuffer, or ArrayBufferView');
}

function isData(value) {
  return typeof value === 'string' || Buffer.isBuffer(value) || value instanceof ArrayBuffer || ArrayBuffer.isView(value);
}

function notOpenError(state) {
  const err = new WebSocketError(`WebSocket is not open: readyState ${state} (${READY_STATE_NAMES[state]})`, 'WS_ERR_NOT_OPEN');
  return err;
}

/**
 * WebSocket client, API-compatible with the `ws` package where documented.
 */
class WebSocket extends EventEmitter {
  constructor(address, protocols, options) {
    super();
    if (address && address[ADOPT]) {
      const { id, req, protocol, extensions, url, callback, socket } = address[ADOPT];
      this._adopt(id, callback);
      this.upgradeReq = req;
      this._socket = socket;
      this._protocol = protocol || '';
      this._extensions = extensions || '';
      this._url = url;
      this._isServer = true;
      return;
    }
    if (typeof protocols === 'object' && protocols !== null && !Array.isArray(protocols)) {
      options = protocols;
      protocols = undefined;
    }
    if (address instanceof URL) address = address.href;
    if (typeof address !== 'string') {
      throw new TypeError('The "address" argument must be specified');
    }
    options = options || {};
    if (!/^wss?:\/\//i.test(address)) {
      throw new WebSocketError(`Invalid URL: ${address}`, 'WS_ERR_INVALID_URL');
    }
    const list = protocols === undefined ? [] : Array.isArray(protocols) ? protocols : [protocols];
    for (const protocol of list) {
      if (typeof protocol !== 'string' || !/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/.test(protocol)) {
        throw new WebSocketError(`An invalid or duplicated subprotocol was specified`, 'WS_ERR_INVALID_SUBPROTOCOL');
      }
    }
    this._binaryType = 'nodebuffer';
    this._readyState = CONNECTING;
    this._sentCallbacks = new Map();
    this._nextCallbackId = 1;
    this._isServer = false;
    this._url = address;
    this._protocol = '';
    this._extensions = '';
    this._paused = false;
    this._queue = [];
    this._outbox = [];
    this._outboxBytes = 0;
    this._flushScheduled = false;
    this._closeCode = null;
    this._closeReason = null;
    this._native = new (getNative().NativeWebSocket)(address, clientOptions(options, list), (err, event) => this._onNativeEvent(err, event));
    if (options.signal) {
      this._signal = options.signal;
      const onAbort = () => this.terminate();
      if (options.signal.aborted) process.nextTick(onAbort);
      else {
        this._abortListener = onAbort;
        options.signal.addEventListener('abort', onAbort, { once: true });
      }
    }
  }

  get CONNECTING() { return CONNECTING; }
  get OPEN() { return OPEN; }
  get CLOSING() { return CLOSING; }
  get CLOSED() { return CLOSED; }

  get readyState() { return this._readyState; }
  get url() { return this._url; }
  get protocol() { return this._protocol; }
  get extensions() { return this._extensions; }
  get isPaused() { return this._paused; }

  get binaryType() { return this._binaryType; }

  set binaryType(type) {
    if (type !== 'nodebuffer' && type !== 'arraybuffer') {
      throw new WebSocketError('binaryType must be either "nodebuffer" or "arraybuffer" ("fragments" is not supported)', 'WS_ERR_UNSUPPORTED_OPTION');
    }
    this._binaryType = type;
  }

  get bufferedAmount() {
    return this._native.bufferedAmount + this._outboxBytes;
  }

  send(data, options, callback) {
    if (this._readyState === CONNECTING) {
      throw new WebSocketError('WebSocket is not open: readyState 0 (CONNECTING)', 'WS_ERR_NOT_OPEN');
    }
    if (typeof options === 'function') {
      callback = options;
      options = undefined;
    }
    if (typeof data === 'number') data = data.toString();
    if (this._readyState !== OPEN) {
      // Like `ws`: silently dropped, the callback (if any) gets the error.
      if (typeof callback === 'function') process.nextTick(callback, notOpenError(this._readyState));
      return;
    }
    if (!isData(data)) throw new TypeError('The first argument must be of type string or an instance of Buffer, ArrayBuffer, or ArrayBufferView');
    let binary;
    let compress;
    let fin = true;
    let mask;
    if (options !== undefined) {
      if (typeof options !== 'object' || options === null) {
        throw new TypeError('The "options" argument must be of type object');
      }
      for (const key of Object.keys(options)) {
        if (options[key] !== undefined && !SEND_OPTIONS.has(key)) {
          throw new WebSocketError(`Unknown send option "${key}"`, 'WS_ERR_UNKNOWN_OPTION');
        }
      }
      binary = options.binary === undefined ? undefined : !!options.binary;
      compress = options.compress === undefined ? undefined : !!options.compress;
      fin = options.fin === undefined ? true : !!options.fin;
      mask = options.mask === undefined ? undefined : !!options.mask;
      if (mask !== undefined && mask !== !this._isServer) {
        throw new WebSocketError('The "mask" option is not supported: clients always mask and servers never mask', 'WS_ERR_UNSUPPORTED_OPTION');
      }
    }
    const payload = typeof data === 'string' || Buffer.isBuffer(data) ? data : toBuffer(data);
    if (binary === undefined) binary = typeof data !== 'string';
    let callbackId = 0;
    if (typeof callback === 'function') {
      callbackId = this._nextCallbackId++;
      this._sentCallbacks.set(callbackId, callback);
    }
    this._outbox.push({ payload, binary, fin, compress, callbackId });
    this._outboxBytes += typeof payload === 'string' ? Buffer.byteLength(payload) : payload.byteLength;
    if (this._outbox.length >= OUTBOX_MAX_ITEMS || this._outboxBytes >= OUTBOX_MAX_BYTES) {
      this._flush();
    } else if (!this._flushScheduled) {
      this._flushScheduled = true;
      queueMicrotask(() => {
        this._flushScheduled = false;
        this._flush();
      });
    }
  }

  /** Hands the frames requested in this turn to the native layer. */
  _flush() {
    const outbox = this._outbox;
    if (outbox.length === 0) {
      this._outboxBytes = 0;
      return;
    }
    this._outbox = [];
    this._outboxBytes = 0;
    const count = outbox.length;
    const payloads = new Array(count);
    const flags = new Uint8Array(count);
    const ids = new Float64Array(count);
    for (let i = 0; i < count; i++) {
      const { payload, binary, fin, compress, callbackId } = outbox[i];
      payloads[i] = payload;
      let flag = 0;
      if (binary !== undefined) {
        flag |= FLAG_BINARY_SET;
        if (binary) flag |= FLAG_BINARY;
      }
      if (fin) flag |= FLAG_FIN;
      if (compress !== undefined) flag |= FLAG_COMPRESS_SET | (compress ? FLAG_COMPRESS_TRUE : 0);
      flags[i] = flag;
      ids[i] = callbackId;
    }
    if (this._readyState !== OPEN) {
      this._failSent(outbox, notOpenError(this._readyState));
      return;
    }
    let written;
    try {
      written = this._native.sendBatch(payloads, flags, ids);
    } catch (err) {
      this._failSent(outbox, err);
      if (!err || err.code !== 'WS_ERR_NOT_OPEN') this._emitError(err);
      return;
    }
    // Callbacks of frames that reached the socket now run on the next tick,
    // like the write callbacks of a stream.
    for (let i = 0; i < written.length; i++) {
      const id = written[i];
      if (id === 0) continue;
      const callback = this._sentCallbacks.get(id);
      if (callback) {
        this._sentCallbacks.delete(id);
        process.nextTick(callback);
      }
    }
    // Frames not in `written` were queued for the engine; their
    // callbacks arrive in a `sent` event.
  }

  /**
   * Tells the native side that the events of a delivery were handled.
   * Replies the handlers queued are written first: the engine holds a close
   * frame that followed these events only until they are reported consumed,
   * and the replies must be ahead of it.
   */
  _reportConsumed(count, bytes) {
    this._flush();
    this._native.consumed(count, bytes);
  }

  _failSent(outbox, err) {
    for (const { callbackId } of outbox) {
      if (callbackId === 0) continue;
      const callback = this._sentCallbacks.get(callbackId);
      if (callback) {
        this._sentCallbacks.delete(callbackId);
        process.nextTick(callback, err);
      }
    }
  }

  close(code, data) {
    if (this._readyState === CLOSED || this._readyState === CLOSING) return;
    // Same rule as `ws`: 1000-1014 except the reserved 1004-1006, or 3000-4999.
    if (code !== undefined && !((code >= 1000 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006) || (code >= 3000 && code <= 4999))) {
      throw new RangeError(`Invalid status code: ${code}`);
    }
    if (data !== undefined && (typeof data !== 'string' && !Buffer.isBuffer(data))) {
      throw new TypeError('The "data" argument must be of type string or an instance of Buffer');
    }
    let reason = '';
    if (data !== undefined) {
      const buffer = Buffer.isBuffer(data) ? data : Buffer.from(data);
      // Truncate on a UTF-8 boundary like `ws`.
      let length = Math.min(buffer.length, 123);
      while (length > 0 && (buffer[length] & 0xc0) === 0x80) length--;
      reason = buffer.subarray(0, length).toString('utf8');
    }
    if (this._readyState === CONNECTING && !this._isServer) {
      // The native side aborts the handshake and reports
      // "WebSocket was closed before the connection was established".
      this._native.close(code, reason);
      return;
    }
    // Data requested before `close` goes out ahead of the close frame.
    this._flush();
    this._readyState = CLOSING;
    this._native.close(code, reason);
  }

  terminate() {
    if (this._readyState === CLOSED) return;
    const outbox = this._outbox;
    this._outbox = [];
    this._outboxBytes = 0;
    this._failSent(outbox, new WebSocketError('WebSocket was closed before the data could be sent', 'WS_ERR_SEND_ABORTED'));
    this._native.terminate();
  }

  pause() {
    if (this._readyState !== OPEN) throw new WebSocketError('WebSocket is not open', 'WS_ERR_NOT_OPEN');
    this._paused = true;
  }

  resume() {
    if (this._readyState !== OPEN) throw new WebSocketError('WebSocket is not open', 'WS_ERR_NOT_OPEN');
    this._paused = false;
    const queued = this._queue;
    this._queue = [];
    for (const { data, binary } of queued) this.emit('message', data, binary);
  }

  ping(data, mask, callback) {
    if (typeof data === 'function') { callback = data; data = mask = undefined; }
    else if (typeof mask === 'function') { callback = mask; mask = undefined; }
    if (data !== undefined && typeof data !== 'string' && !Buffer.isBuffer(data) && !(data instanceof ArrayBuffer) && !ArrayBuffer.isView(data)) {
      throw new TypeError('The "data" argument must be of type string, Buffer, ArrayBuffer or ArrayBufferView');
    }
    this._control('ping', data, mask, callback);
  }

  pong(data, mask, callback) {
    if (typeof data === 'function') { callback = data; data = mask = undefined; }
    else if (typeof mask === 'function') { callback = mask; mask = undefined; }
    if (data !== undefined && typeof data !== 'string' && !Buffer.isBuffer(data) && !(data instanceof ArrayBuffer) && !ArrayBuffer.isView(data)) {
      throw new TypeError('The "data" argument must be of type string, Buffer, ArrayBuffer or ArrayBufferView');
    }
    this._control('pong', data, mask, callback);
  }

  _control(kind, data, mask, callback) {
    if (this._readyState !== OPEN) {
      if (typeof callback === 'function') process.nextTick(callback, notOpenError(this._readyState));
      return;
    }
    const payload = data === undefined ? undefined : typeof data === 'string' ? Buffer.from(data) : toBuffer(data);
    if (payload && payload.length > 125) {
      throw new RangeError('The data size must not be greater than 125 bytes');
    }
    let callbackId = 0;
    if (typeof callback === 'function') {
      callbackId = this._nextCallbackId++;
      this._sentCallbacks.set(callbackId, callback);
    }
    // Control frames follow the data requested before them.
    this._flush();
    let written;
    try {
      written = this._native[kind](payload, callbackId);
    } catch (err) {
      if (callbackId !== 0) this._sentCallbacks.delete(callbackId);
      throw err;
    }
    if (written && callbackId !== 0) {
      const callback = this._sentCallbacks.get(callbackId);
      this._sentCallbacks.delete(callbackId);
      if (callback) process.nextTick(callback);
    }
  }

  /** Called by the native addon with `(err, event)`. */
  _onNativeEvent(err, event) {
    try {
      if (err) {
        this._emitError(err);
        return;
      }
      switch (event.kind) {
        case 'open':
          this._readyState = OPEN;
          this._protocol = this._native.protocol || '';
          this._extensions = this._native.extensions || '';
          this.emit('open');
          break;
        case 'messages': {
          // All payloads arrive in one buffer; each message is a view of it.
          const { data: all, offsets, binary } = event.messages;
          const count = binary.length;
          const arraybuffer = this._binaryType === 'arraybuffer';
          for (let i = 0; i < count; i++) {
            const start = offsets[i];
            const end = offsets[i + 1];
            const isBinary = binary[i] !== 0;
            let data = all.subarray(start, end);
            if (arraybuffer && isBinary) data = all.buffer.slice(all.byteOffset + start, all.byteOffset + end);
            if (this._paused) this._queue.push({ data, binary: isBinary });
            else this.emit('message', data, isBinary);
          }
          this._reportConsumed(count, all.length);
          break;
        }
        case 'ping':
          this.emit('ping', event.data);
          this._reportConsumed(1, event.data.length);
          break;
        case 'pong':
          this.emit('pong', event.data);
          this._reportConsumed(1, event.data.length);
          break;
        case 'sent': {
          const error = event.ok ? undefined : new WebSocketError(event.error.message, 'WS_ERR_SEND_ABORTED');
          for (const id of event.ids) {
            const callback = this._sentCallbacks.get(id);
            if (callback) {
              this._sentCallbacks.delete(id);
              callback(error);
            }
          }
          break;
        }
        case 'redirect':
          this._url = event.url;
          this.emit('redirect', event.url, { method: 'GET', path: new URL(event.url).pathname });
          break;
        case 'unexpected-response': {
          const headers = {};
          for (const { name, value } of event.headers || []) {
            if (headers[name] === undefined) headers[name] = value;
            else headers[name] = [].concat(headers[name], value);
          }
          this.emit('unexpected-response', { method: 'GET', headers: {} }, {
            statusCode: event.code,
            statusMessage: STATUS_MESSAGES[event.code] || '',
            headers,
            httpVersion: '1.1',
          });
          break;
        }
        case 'error':
          if (event.error.code === 'WS_ERR_UNEXPECTED_RESPONSE' && this.listenerCount('unexpected-response') > 0) break;
          this._emitError(new WebSocketError(event.error.message, event.error.code));
          break;
        case 'close': {
          this._closeCode = event.code;
          this._closeReason = event.reason;
          this._readyState = CLOSED;
          // Frames requested but not written yet are gone with the
          // connection; their callbacks fail like the queued ones.
          this._outbox = [];
          this._outboxBytes = 0;
          for (const callback of this._sentCallbacks.values()) callback(notOpenError(CLOSED));
          this._sentCallbacks.clear();
          if (event.error) this._emitError(new WebSocketError(event.error.message, event.error.code));
          if (this._abortListener) {
            this._signal.removeEventListener('abort', this._abortListener);
            this._abortListener = null;
          }
          this.emit('close', this._closeCode, this._closeReason);
          break;
        }
        default:
          throw new WebSocketError(`Unknown native event "${event.kind}"`, 'SWS_ERR_PROTOCOL');
      }
      // Frames the handlers requested are written before this call
      // returns, so replies leave with the smallest possible delay.
      if (this._outbox.length !== 0) this._flush();
    } catch (error) {
      this._emitError(error);
    }
  }

  _emitError(err) {
    if (this._abortListener) {
      this._signal.removeEventListener('abort', this._abortListener);
      this._abortListener = null;
    }
    this.emit('error', err);
  }

  _adopt(id, callback) {
    this._binaryType = 'nodebuffer';
    this._readyState = OPEN;
    this._sentCallbacks = new Map();
    this._nextCallbackId = 1;
    this._closeCode = null;
    this._closeReason = null;
    this._paused = false;
    this._queue = [];
    this._outbox = [];
    this._outboxBytes = 0;
    this._flushScheduled = false;
    this._native = getNative().NativeWebSocket.adopt(id, callback);
  }

}

WebSocket.CONNECTING = CONNECTING;
WebSocket.OPEN = OPEN;
WebSocket.CLOSING = CLOSING;
WebSocket.CLOSED = CLOSED;

// `addEventListener` delivers MessageEvent-like objects, like `ws`.
const LISTENER_WRAPPERS = Symbol('sws.listenerWrappers');

function wrap(type, listener) {
  const wrapped = type === 'message'
    ? (data, isBinary) => listener({ data, type: 'message', target: this })
    : type === 'close'
      ? (code, reason) => listener({ wasClean: code === 1000 || code === 1005, code, reason, target: this })
      : type === 'open'
        ? () => listener({ type: 'open', target: this })
        : type === 'error'
          ? (err) => listener({ error: err, message: err.message, type: 'error', target: this })
          : type === 'ping' || type === 'pong'
            ? (data) => listener({ data, type, target: this })
            : listener;
  if (!this[LISTENER_WRAPPERS]) this[LISTENER_WRAPPERS] = new Map();
  if (!this[LISTENER_WRAPPERS].has(listener)) this[LISTENER_WRAPPERS].set(listener, new Map());
  this[LISTENER_WRAPPERS].get(listener).set(type, wrapped);
  return wrapped;
}

WebSocket.prototype.addEventListener = function addEventListener(type, listener, options) {
  if (typeof listener !== 'function') return;
  const wrapped = wrap.call(this, type, listener);
  if (options && options.once) this.once(type, wrapped);
  else this.on(type, wrapped);
};

WebSocket.prototype.removeEventListener = function removeEventListener(type, listener) {
  if (typeof listener !== 'function') return;
  const wrappers = this[LISTENER_WRAPPERS];
  const byType = wrappers && wrappers.get(listener);
  const wrapped = byType && byType.get(type);
  if (wrapped) {
    this.removeListener(type, wrapped);
    byType.delete(type);
  }
};

module.exports = { WebSocket, ADOPT, CONNECTING, OPEN, CLOSING, CLOSED, isData, toBuffer };
