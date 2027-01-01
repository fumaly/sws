/// <reference types="node" />

import { EventEmitter } from 'events';
import { Duplex, DuplexOptions } from 'stream';
import type { IncomingMessage, Server as HttpServer, ServerOptions as HttpServerOptions } from 'http';

/** Payload of a text or binary message. */
export type RawData = Buffer | ArrayBuffer;

/** Data accepted by `WebSocket.prototype.send`. */
export type WebSocketData = string | Buffer | ArrayBuffer | ArrayBufferView;

export interface SecureContextOptions {
  /** PEM encoded CA certificates to trust in addition to the bundled roots. */
  ca?: string | string[] | Buffer | Buffer[];
  /** Disable server certificate validation. Insecure; for testing only. */
  rejectUnauthorized?: boolean;
}

export interface PerMessageDeflateOptions {
  /** Messages smaller than this many bytes are sent uncompressed. Default: 1024. */
  threshold?: number;
  clientNoContextTakeover?: boolean;
  serverNoContextTakeover?: boolean;
  /** 9-15 */
  clientMaxWindowBits?: number;
  /** 9-15 */
  serverMaxWindowBits?: number;
}

/** Options shared by `WebSocket` and `WebSocketServer`. */
export interface CommonOptions {
  /** Maximum received message size in bytes. Default: 104857600 (100 MiB). */
  maxPayload?: number;
  /** Enable `permessage-deflate`. Disabled by default. */
  perMessageDeflate?: boolean | PerMessageDeflateOptions;
  /** Skip UTF-8 validation of text messages. Only use with trusted peers. */
  skipUTF8Validation?: boolean;
  /** Maximum bytes buffered for sending per connection. Default: 67108864 (64 MiB). */
  writeBufferLimit?: number;
  /** Close the connection when a write stays pending for this long. Default: 30000. */
  writeTimeout?: number;
  /** Close idle connections (code 1001) after this many ms of silence. Disabled by default. */
  idleTimeout?: number;
  /** Send a heartbeat ping every N ms. Disabled by default. */
  heartbeatInterval?: number;
  /** Drop the connection when no heartbeat answer arrives within this many ms. */
  heartbeatTimeout?: number;
  /** Answer pings with pongs automatically. Default: true. */
  autoPong?: boolean;
  /** Automatic pongs that may wait to be written before further pings are left unanswered. Default: 60. */
  maxPendingAutoPongs?: number;
  /** Maximum number of frames in one message. Default: 1000000 (`ws`: 16384). */
  maxFragments?: number;
  /** Milliseconds to wait for the peer's close frame after `close()`. Default: 30000. */
  closeTimeout?: number;
  /** Accepted for compatibility with `ws`; SWS never emits events synchronously either way. */
  allowSynchronousEvents?: boolean;
}

/** `request` argument of the `unexpected-response` event: a plain object, not an `http.ClientRequest`. */
export interface UnexpectedRequest {
  method: string;
  headers: { [key: string]: string | string[] | undefined };
}

/** `response` argument of the `unexpected-response` event: a plain object with the response status and headers. */
export interface UnexpectedResponse {
  statusCode: number;
  statusMessage: string;
  headers: { [key: string]: string | string[] | undefined };
  httpVersion: string;
}

export interface ClientOptions extends CommonOptions {
  headers?: { [key: string]: string } | { [key: string]: string[] };
  followRedirects?: boolean;
  maxRedirects?: number;
  /** Overall limit for the opening handshake in ms. Default: 30000. */
  handshakeTimeout?: number;
  localAddress?: string;
  family?: 4 | 6;
  /** `user:password` sent as a basic Authorization header. */
  auth?: string;
  origin?: string;
  /** `AbortSignal` that terminates the connection when aborted. */
  signal?: AbortSignal;
  /** HTTP CONNECT proxy, e.g. `http://user:pass@proxy.example.com:8080`. (SWS extension) */
  proxy?: string;
}

export interface WebSocketInitOptions extends ClientOptions, SecureContextOptions {}

export type VerifyClientCallbackSync = (info: { origin: string; secure: boolean; req: IncomingMessage }) => boolean;
export type VerifyClientCallbackAsync = (
  info: { origin: string; secure: boolean; req: IncomingMessage },
  cb: (result: boolean, code?: number, message?: string, headers?: { [key: string]: string }) => void
) => void;

export interface ServerOptions extends CommonOptions {
  host?: string;
  port?: number;
  backlog?: number;
  /** Attach to an existing `http.Server` and handle its `upgrade` events. */
  server?: HttpServer;
  /** Handle upgrades manually through `handleUpgrade()`. */
  noServer?: boolean;
  /** Exact path or regular expression the request path must match. */
  path?: string | RegExp;
  clientTracking?: boolean;
  verifyClient?: VerifyClientCallbackSync | VerifyClientCallbackAsync;
  handleProtocols?: (protocols: string[], request: IncomingMessage) => string | false;
  headers?: { [key: string]: string } | { [key: string]: string[] };
  /** Maximum number of simultaneously accepted connections. 0 = unlimited. (SWS extension) */
  maxConnections?: number;
  /** Maximum number of connections still completing their handshake. Default: 1024. (SWS extension) */
  maxPendingHandshakes?: number;
  /** Time allowed for a client to send its HTTP request head in ms. Default: 10000. (SWS extension) */
  handshakeTimeout?: number;
  /** Maximum HTTP request head size in bytes. Default: 16384. (SWS extension) */
  maxHeaderSize?: number;
  /** Terminate TLS in the standalone server with PEM encoded material. (SWS extension) */
  tls?: { key: string; cert: string };
}

export interface SendOptions {
  binary?: boolean;
  compress?: boolean;
  fin?: boolean;
  mask?: boolean;
}

export interface MessageEventLike { data: RawData; type: 'message'; target: WebSocket }
export interface CloseEventLike { wasClean: boolean; code: number; reason: Buffer; target: WebSocket }
export interface ErrorEventLike { error: Error; message: string; type: 'error'; target: WebSocket }
export interface EventLike { type: string; target: WebSocket }
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export type EventListener = (event: any) => void;

export declare class WebSocket extends EventEmitter {
  static readonly CONNECTING: 0;
  static readonly OPEN: 1;
  static readonly CLOSING: 2;
  static readonly CLOSED: 3;
  readonly CONNECTING: 0;
  readonly OPEN: 1;
  readonly CLOSING: 2;
  readonly CLOSED: 3;

  constructor(address: string | URL, options?: WebSocketInitOptions);
  constructor(address: string | URL, protocols?: string | string[], options?: WebSocketInitOptions);

  readonly readyState: number;
  readonly url: string;
  readonly protocol: string;
  readonly extensions: string;
  readonly bufferedAmount: number;
  readonly isPaused: boolean;
  binaryType: 'nodebuffer' | 'arraybuffer';
  /** The `IncomingMessage` of the handshake for server-side connections. */
  upgradeReq?: IncomingMessage;

  send(data: WebSocketData, options?: SendOptions, callback?: (err?: Error) => void): void;
  close(code?: number, data?: string | Buffer): void;
  terminate(): void;
  ping(data?: WebSocketData, mask?: boolean, callback?: (err?: Error) => void): void;
  pong(data?: WebSocketData, mask?: boolean, callback?: (err?: Error) => void): void;
  pause(): void;
  resume(): void;

  on(event: 'open', listener: () => void): this;
  on(event: 'message', listener: (data: RawData, isBinary: boolean) => void): this;
  on(event: 'close', listener: (code: number, reason: Buffer) => void): this;
  on(event: 'error', listener: (err: Error) => void): this;
  on(event: 'ping' | 'pong', listener: (data: Buffer) => void): this;
  on(event: 'unexpected-response', listener: (request: UnexpectedRequest, response: UnexpectedResponse) => void): this;
  on(event: 'redirect', listener: (url: string, request: UnexpectedRequest & { path: string }) => void): this;
  on(event: string, listener: (...args: any[]) => void): this;
  once(event: 'open', listener: () => void): this;
  once(event: 'message', listener: (data: RawData, isBinary: boolean) => void): this;
  once(event: 'close', listener: (code: number, reason: Buffer) => void): this;
  once(event: 'error', listener: (err: Error) => void): this;
  once(event: 'ping' | 'pong', listener: (data: Buffer) => void): this;
  once(event: string, listener: (...args: any[]) => void): this;
  addEventListener(type: 'open' | 'message' | 'close' | 'error' | 'ping' | 'pong', listener: EventListener, options?: { once?: boolean }): void;
  removeEventListener(type: 'open' | 'message' | 'close' | 'error' | 'ping' | 'pong', listener: EventListener): void;
}

export declare class WebSocketServer extends EventEmitter {
  constructor(options: ServerOptions, callback?: (this: WebSocketServer, socket: WebSocket, request: IncomingMessage) => void);
  constructor(options: ServerOptions & HttpServerOptions);

  readonly options: ServerOptions;
  /** Connected clients. `null` when `clientTracking` is disabled. */
  clients: Set<WebSocket> | null;

  close(cb?: (err?: Error) => void): void;
  address(): { address: string; family: string; port: number } | null;
  handleUpgrade(req: IncomingMessage, socket: import('net').Socket, head: Buffer, cb?: (ws: WebSocket, req: IncomingMessage) => void): void;
  shouldHandle(req: IncomingMessage): boolean;
  handleProtocols(protocols: string[], request: IncomingMessage): string | false;
  /** Sends `data` to every tracked client in a single native call. (SWS extension) */
  broadcast(data: WebSocketData, options?: { binary?: boolean; compress?: boolean }): number;

  on(event: 'connection', listener: (this: WebSocketServer, socket: WebSocket, request: IncomingMessage) => void): this;
  on(event: 'close', listener: () => void): this;
  on(event: 'error', listener: (err: Error) => void): this;
  on(event: 'headers', listener: (headers: string[], request: IncomingMessage) => void): this;
  on(event: 'listening', listener: () => void): this;
  on(event: 'wsClientError', listener: (err: Error, socket: import('net').Socket, request: IncomingMessage) => void): this;
  on(event: string, listener: (...args: any[]) => void): this;
}

export declare function createWebSocketStream(ws: WebSocket, options?: DuplexOptions): Duplex;

/** Base class of errors emitted by this module. */
export declare class WebSocketError extends Error {
  constructor(message: string, code: string);
  code: string;
}

declare const sws: {
  WebSocket: typeof WebSocket;
  WebSocketServer: typeof WebSocketServer;
  Server: typeof WebSocketServer;
  createWebSocketStream: typeof createWebSocketStream;
  WebSocketError: typeof WebSocketError;
  CONNECTING: 0;
  OPEN: 1;
  CLOSING: 2;
  CLOSED: 3;
};

export default sws;
