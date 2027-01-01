# SWS (Speedy WebSockets)

A WebSocket client and server for Node.js with a protocol engine written in
Rust. It implements RFC 6455 and RFC 7692 (permessage-deflate) and follows the
API of [`ws`](https://github.com/websockets/ws), so most `ws` code needs one
line changed:

```diff
- const WebSocket = require('ws');
+ const WebSocket = require('speedywebsockets');
```

```js
const { WebSocket, WebSocketServer } = require('speedywebsockets');

const wss = new WebSocketServer({ port: 8080 });
wss.on('connection', (ws) => {
  ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary }));
});

const ws = new WebSocket('ws://127.0.0.1:8080', { perMessageDeflate: true });
ws.on('open', () => ws.send('hello'));
ws.on('message', (data) => console.log(data.toString()));
```

## Features

- Framing, masking, UTF-8 validation, fragmentation, compression, the close
  handshake, and socket I/O all run in Rust. JavaScript only sees complete
  messages.
- Incoming messages are delivered in batches of up to 256 per buffer. Small
  outgoing frames are written from the calling thread at the end of the
  JavaScript turn, without waking the engine.
- Each connection has a payload limit, a write buffer limit, and a write
  timeout, plus optional idle and heartbeat timeouts. Queues are bounded, so a
  slow peer gets backpressure instead of growing memory.
- TLS certificates are validated by default, against the Mozilla root store
  plus your `ca` option.
- Panics in the engine are caught and reported as connection errors.
- The test suite runs against the Autobahn fuzzing suite and against `ws`.
- TypeScript declarations are hand-written and checked in CI against the test
  suite's TypeScript sources.

## Installation

```sh
npm install speedywebsockets
```

Prebuilt binaries are published for x86_64 Linux (glibc and musl/Alpine). No
Rust toolchain or C compiler is needed. Other platforms are listed in
[docs/PLATFORMS.md](docs/PLATFORMS.md).

## Documentation

- [Installation](docs/INSTALLATION.md)
- [Quick start](docs/QUICKSTART.md)
- [Client guide](docs/CLIENT.md)
- [Server guide](docs/SERVER.md)
- [API reference](docs/API.md)
- [Configuration reference](docs/CONFIGURATION.md)
- [Migrating from `ws`](docs/MIGRATION.md)
- [Compatibility report](docs/COMPATIBILITY.md)
- [Benchmarks](docs/BENCHMARKS.md)
- [Platform support](docs/PLATFORMS.md)
- [Security](docs/SECURITY.md)
- [Contributing](CONTRIBUTING.md)
- [Autobahn results](autobahn/README.md)

## Development

```sh
cargo test --workspace          # Rust unit and integration tests
npm install && npm test         # JavaScript API, interop and reliability tests
npm run test:ts                 # TypeScript declarations compile
npm run test:install            # publish to a local registry, install, run CJS/ESM/TS
npm run build:release           # build the native addon
npm run bench                   # benchmark against ws
```

## License

MIT