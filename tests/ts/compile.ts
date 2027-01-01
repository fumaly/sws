// Compile-time check of the TypeScript declarations.
import SWS, { WebSocket, WebSocketServer, createWebSocketStream, WebSocketError, RawData, ClientOptions, ServerOptions } from '../..';
import * as ns from '../..';

const options: ClientOptions = { perMessageDeflate: { threshold: 512 }, headers: { Authorization: 'Bearer x' }, handshakeTimeout: 5000, signal: new AbortController().signal };
const ws: WebSocket = new WebSocket('wss://example.com', ['proto'], options);
const state: number = WebSocket.OPEN;
const ws2: WebSocket = new SWS.WebSocket(new URL('ws://example.com'));
ws.binaryType = 'arraybuffer';
ws.send('text', { binary: false, compress: true }, (err?: Error) => console.log(err?.message));
ws.send(Buffer.from('x'));
ws.close(1000, 'done');
ws.ping('data', true, (err?: Error) => void err);
ws.pong(Buffer.alloc(1));
ws.pause();
ws.resume();
const amount: number = ws.bufferedAmount;
const url: string = ws.url;
const protocol: string = ws.protocol;
const extensions: string = ws.extensions;
ws.on('open', () => {});
ws.on('message', (data: RawData, isBinary: boolean) => console.log(data, isBinary));
ws.on('close', (code: number, reason: Buffer) => {});
ws.on('error', (err: Error) => {});
ws.on('ping', (data: Buffer) => {});
ws.addEventListener('message', (event: { data: RawData }) => console.log(event.data));
ws.removeEventListener('message', () => {});
ws.terminate();

const serverOptions: ServerOptions = { port: 0, host: '127.0.0.1', perMessageDeflate: false, maxPayload: 1024, verifyClient: (info: { origin: string; secure: boolean }) => info.origin === 'x', handleProtocols: (protocols) => protocols[0], path: /\/ws/ };
const wss: WebSocketServer = new WebSocketServer(serverOptions, (socket: WebSocket, request: import('http').IncomingMessage) => {
  socket.send('hi', { binary: false });
});
const wss2: WebSocketServer = new WebSocketServer({ noServer: true });
wss.on('listening', () => console.log(wss.address()));
wss.on('connection', (socket, request) => console.log(request.url));
wss.on('close', () => {});
wss.on('error', (err: Error) => {});
wss.on('headers', (headers: string[]) => {});
wss.on('wsClientError', (err: Error) => {});
for (const client of wss.clients ?? []) client.close(1000);
wss.handleUpgrade(null as any, null as any, Buffer.alloc(0), (socket) => socket.terminate());
wss.close((err?: Error) => {});
wss.shouldHandle(null as any);
const recipients: number = wss.broadcast('hello', { binary: false });

const stream = createWebSocketStream(ws);
stream.write('x');
stream.on('data', (chunk: Buffer) => console.log(chunk));

const errorClass: WebSocketError = new WebSocketError('message', 'CODE');
const code: string = errorClass.code;
const esm: typeof WebSocket = ns.WebSocket;
const def: typeof WebSocket = SWS.WebSocket;
// Options and events added for ws 8.18+ compatibility.
const tuned = new WebSocket('ws://127.0.0.1:1', {
  autoPong: false, maxPendingAutoPongs: 0, maxFragments: 1024, closeTimeout: 5000, allowSynchronousEvents: false,
});
tuned.on('unexpected-response', (request, response) => console.log(request.method, response.statusCode, response.headers));
tuned.on('redirect', (next: string, request) => console.log(next, request.path));
const tunedServer = new WebSocketServer({ port: 0, autoPong: true, maxFragments: 2048, closeTimeout: 1000 });
console.log(state, amount, url, protocol, extensions, recipients, code, esm, def, tunedServer);
