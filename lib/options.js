'use strict';

const { WebSocketError } = require('./errors');

const DEFAULT_HANDSHAKE_TIMEOUT = 30_000;

const CLIENT_TLS_SUPPORTED = new Set(['ca', 'rejectUnauthorized']);
const CLIENT_TLS_UNSUPPORTED = [
  'cert', 'key', 'pfx', 'passphrase', 'ciphers', 'servername', 'minVersion', 'maxVersion',
  'sigalgs', 'ALPNProtocols', 'honorCipherOrder', 'ecdhCurve', 'session', 'checkServerIdentity',
];
const CLIENT_UNSUPPORTED = [
  'agent', 'createConnection', 'socket', 'protocolVersion', 'generateMask', 'finishRequest',
  'maxBufferedChunks',
];
// Read by `ws` from the options of an `http(s).request` call.
const REQUEST_OPTIONS = ['host', 'port', 'path', 'servername', 'checkServerIdentity'];
// Accepted for compatibility with `ws` 8.18+: SWS never emits `message`,
// `ping` or `pong` synchronously, which is what `false` asks for.
const SYNC_EVENTS = 'allowSynchronousEvents';
// Options `ws` reads with the same meaning SWS gives them.
const CONNECTION_LIMITS = ['autoPong', 'maxPendingAutoPongs', 'maxFragments', 'closeTimeout'];

function fail(option, reason) {
  throw new WebSocketError(`speedywebsockets does not support the "${option}" option${reason ? `: ${reason}` : ''}`, 'WS_ERR_UNSUPPORTED_OPTION');
}

function checkUnknown(options, supported, where) {
  for (const key of Object.keys(options)) {
    if (options[key] === undefined) continue;
    if (!supported.has(key)) {
      throw new WebSocketError(`Unknown ${where} option "${key}"`, 'WS_ERR_UNKNOWN_OPTION');
    }
  }
}

function headerList(headers) {
  const list = [];
  if (!headers) return list;
  for (const [name, value] of Object.entries(headers)) {
    if (Array.isArray(value)) {
      for (const item of value) list.push({ name, value: String(item) });
    } else {
      list.push({ name, value: String(value) });
    }
  }
  return list;
}

function deflateOptions(value, role) {
  if (!value) return undefined;
  if (value === true) return {};
  if (typeof value !== 'object') {
    throw new WebSocketError('perMessageDeflate must be a boolean or an object', 'WS_ERR_INVALID_OPTIONS');
  }
  if ('concurrencyLimit' in value) {
    // `ws` uses it to bound parallel zlib jobs; SWS compresses on the runtime
    // threads and has no equivalent knob.
    fail('perMessageDeflate.concurrencyLimit', 'compression runs on the native runtime without a concurrency limit');
  }
  const supported = new Set([
    'threshold', 'clientNoContextTakeover', 'serverNoContextTakeover',
    'clientMaxWindowBits', 'serverMaxWindowBits',
  ]);
  checkUnknown(value, supported, 'perMessageDeflate');
  return {
    threshold: value.threshold,
    clientNoContextTakeover: value.clientNoContextTakeover,
    serverNoContextTakeover: value.serverNoContextTakeover,
    clientMaxWindowBits: value.clientMaxWindowBits,
    serverMaxWindowBits: value.serverMaxWindowBits,
  };
}

function boolOrUndefined(value, name) {
  if (value === undefined) return undefined;
  if (typeof value !== 'boolean') throw new WebSocketError(`"${name}" must be a boolean`, 'WS_ERR_INVALID_OPTIONS');
  return value;
}

function numberOrUndefined(value, name, { min = 0, integer = true } = {}) {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || Number.isNaN(value) || (integer && !Number.isInteger(value)) || value < min) {
    throw new WebSocketError(`"${name}" must be ${integer ? 'an integer' : 'a number'} >= ${min}`, 'WS_ERR_INVALID_OPTIONS');
  }
  return value;
}

/** Translates the `ws` client options into the native option object. */
function clientOptions(options, protocols) {
  const supported = new Set([
    'followRedirects', 'maxRedirects', 'maxPayload', 'perMessageDeflate', 'protocols', 'headers',
    'handshakeTimeout', 'localAddress', 'family', 'skipUTF8Validation', 'auth', 'origin',
    ...CONNECTION_LIMITS, SYNC_EVENTS,
    // SWS extensions
    'proxy', 'writeBufferLimit', 'writeTimeout', 'idleTimeout', 'heartbeatInterval', 'heartbeatTimeout', 'signal',
  ]);
  for (const name of CLIENT_TLS_SUPPORTED) supported.add(name);
  for (const name of [...CLIENT_TLS_UNSUPPORTED, ...CLIENT_UNSUPPORTED]) {
    if (options[name] !== undefined) fail(name);
  }
  for (const name of REQUEST_OPTIONS) {
    if (options[name] !== undefined) supported.add(name);
  }
  checkUnknown(options, supported, 'client');
  for (const name of REQUEST_OPTIONS) {
    if (options[name] !== undefined) fail(name, 'set these on the URL, or use "headers" and "signal"');
  }
  boolOrUndefined(options[SYNC_EVENTS], SYNC_EVENTS);
  const ca = options.ca === undefined ? [] : [].concat(options.ca).map((item) => (Buffer.isBuffer(item) ? item.toString('utf8') : String(item)));
  return {
    headers: headerList(options.headers),
    protocols: (protocols || []).map(String),
    perMessageDeflate: deflateOptions(options.perMessageDeflate, 'client'),
    handshakeTimeout: options.handshakeTimeout === undefined ? DEFAULT_HANDSHAKE_TIMEOUT : options.handshakeTimeout,
    followRedirects: options.followRedirects === true,
    maxRedirects: options.maxRedirects,
    tls: { ca, rejectUnauthorized: options.rejectUnauthorized },
    proxy: typeof options.proxy === 'string' ? options.proxy : undefined,
    localAddress: options.localAddress,
    family: options.family,
    maxPayload: options.maxPayload,
    skipUtf8Validation: options.skipUTF8Validation === true,
    autoPong: boolOrUndefined(options.autoPong, 'autoPong'),
    maxPendingAutoPongs: numberOrUndefined(options.maxPendingAutoPongs, 'maxPendingAutoPongs'),
    maxFragments: numberOrUndefined(options.maxFragments, 'maxFragments', { min: 1 }),
    closeTimeout: numberOrUndefined(options.closeTimeout, 'closeTimeout'),
    auth: options.auth,
    origin: options.origin,
    writeBufferLimit: options.writeBufferLimit,
    writeTimeout: options.writeTimeout,
    idleTimeout: options.idleTimeout,
    heartbeatInterval: options.heartbeatInterval,
    heartbeatTimeout: options.heartbeatTimeout,
  };
}

/** Translates the `ws` server options into the native option object. */
function serverOptions(options) {
  const supported = new Set([
    'host', 'port', 'backlog', 'server', 'noServer', 'path', 'maxPayload', 'perMessageDeflate',
    'skipUTF8Validation', 'clientTracking', 'verifyClient', 'handleProtocols', 'headers',
    ...CONNECTION_LIMITS, SYNC_EVENTS,
    // SWS extensions
    'maxConnections', 'maxPendingHandshakes', 'handshakeTimeout', 'maxHeaderSize', 'tls',
    'idleTimeout', 'heartbeatInterval', 'heartbeatTimeout', 'writeBufferLimit', 'writeTimeout',
  ]);
  if (options.WebSocket !== undefined) fail('WebSocket', 'connections always use the speedywebsockets WebSocket class');
  checkUnknown(options, supported, 'server');
  boolOrUndefined(options[SYNC_EVENTS], SYNC_EVENTS);
  if (options.server && options.port !== undefined) {
    throw new WebSocketError('The "port" option cannot be used together with "server"', 'WS_ERR_INVALID_OPTIONS');
  }
  if (options.noServer && (options.port !== undefined || options.server)) {
    throw new WebSocketError('The "noServer" option cannot be used together with "port" or "server"', 'WS_ERR_INVALID_OPTIONS');
  }
  if (!options.noServer && !options.server && typeof options.port !== 'number') {
    throw new WebSocketError('One of the "port", "server" or "noServer" options must be specified', 'WS_ERR_INVALID_OPTIONS');
  }
  // The upgrade modes take over the file descriptor of the HTTP client
  // socket, which Node.js does not expose on Windows.
  if ((options.noServer || options.server) && process.platform === 'win32') {
    throw new WebSocketError(
      'The "server" and "noServer" options are not supported on Windows: they take over the file descriptor of the HTTP client socket, which Node.js does not expose there. Use the standalone server ("port" option) instead.',
      'WS_ERR_UNSUPPORTED_OPTION'
    );
  }
  const standalone = !options.noServer && !options.server;
  const tls = options.tls;
  if (tls) {
    if (typeof tls.key !== 'string' || typeof tls.cert !== 'string') {
      throw new WebSocketError('"tls" requires PEM encoded "key" and "cert" strings', 'WS_ERR_INVALID_OPTIONS');
    }
    if (!standalone) throw new WebSocketError('The "tls" option is only available with the standalone server (port)', 'WS_ERR_INVALID_OPTIONS');
  }
  return {
    host: options.host,
    port: standalone ? options.port : undefined,
    backlog: options.backlog,
    path: typeof options.path === 'string' ? options.path : undefined,
    maxPayload: options.maxPayload,
    perMessageDeflate: deflateOptions(options.perMessageDeflate, 'server'),
    maxConnections: options.maxConnections,
    maxPendingHandshakes: options.maxPendingHandshakes,
    handshakeTimeout: options.handshakeTimeout,
    maxHeaderSize: options.maxHeaderSize,
    headers: headerList(options.headers),
    tls: tls ? { key: tls.key, cert: tls.cert } : undefined,
    skipUtf8Validation: options.skipUTF8Validation === true,
    autoPong: boolOrUndefined(options.autoPong, 'autoPong'),
    maxPendingAutoPongs: numberOrUndefined(options.maxPendingAutoPongs, 'maxPendingAutoPongs'),
    maxFragments: numberOrUndefined(options.maxFragments, 'maxFragments', { min: 1 }),
    closeTimeout: numberOrUndefined(options.closeTimeout, 'closeTimeout'),
    idleTimeout: options.idleTimeout,
    heartbeatInterval: options.heartbeatInterval,
    heartbeatTimeout: options.heartbeatTimeout,
    writeBufferLimit: options.writeBufferLimit,
    writeTimeout: options.writeTimeout,
  };
}

module.exports = { clientOptions, serverOptions, headerList };
