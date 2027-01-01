# Installation

```sh
npm install speedywebsockets
```

The package is pure JavaScript plus one prebuilt native addon. The addon for
your platform is installed automatically as an optional dependency named
`speedywebsockets-<platform-triple>` (for example
`speedywebsockets-linux-x64-gnu`). npm, pnpm, Yarn and Bun pick the matching
package from the `os`, `cpu` and `libc` fields, so only one binary is
downloaded.

For 0.1.0 two platform packages are published: `speedywebsockets-linux-x64-gnu`
(x86_64 Linux with glibc: Debian, Ubuntu, RHEL, Fedora and the like) and
`speedywebsockets-linux-x64-musl` (x86_64 Linux with musl: Alpine). On every
other platform `require('speedywebsockets')` throws an error with the code
`SWS_ERR_NATIVE_BINDING_NOT_FOUND` that names the missing package; see
[PLATFORMS.md](PLATFORMS.md) for the status of each target (Linux ARM64
binaries exist but were not tested on hardware, so they are not published)
and how to build the addon yourself.

Requirements: Node.js 18 or newer. Installing needs no Rust toolchain and no
C compiler, and nothing is downloaded apart from the npm packages.

If the optional dependency was skipped (for example with `npm install
--no-optional`), requiring the package fails with the same
`SWS_ERR_NATIVE_BINDING_NOT_FOUND` error.

When a file named `sws.<platform-triple>.node` is present in the package
directory (a local build), it is loaded instead of the platform package.

## Verifying the installation

```sh
node -e "
const { WebSocketServer, WebSocket } = require('speedywebsockets');
const wss = new WebSocketServer({ port: 0 }, (ws) => ws.on('message', (data) => ws.send(data)));
wss.on('listening', () => {
  const ws = new WebSocket('ws://127.0.0.1:' + wss.address().port);
  ws.on('message', (data) => { console.log('echo:', data.toString()); wss.close(); });
  ws.on('open', () => ws.send('hello'));
});
"
```

## Building from source

```sh
git clone https://github.com/fumaly/sws
cd sws
npm install
npm run build:release
```

This requires Rust 1.88 or newer. No C compiler is needed on the platforms
listed in [PLATFORMS.md](PLATFORMS.md): the TLS library (`ring`) ships
prebuilt code for them and every other dependency is pure Rust. The result is
`sws.<platform-triple>.node` in the package root, which the loader prefers
over the platform package.
