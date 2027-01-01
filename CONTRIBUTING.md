# Contributing

Thanks for helping improve SWS.

## Development setup

Building requires Rust 1.88 or newer (the exact minimum is the `rust-version`
in `Cargo.toml` and is checked by CI) and Node.js 18 or newer for the test
suite. No C compiler is needed: every dependency, including the TLS and
compression libraries, is pure Rust or ships prebuilt.

```sh
git clone https://github.com/fumaly/sws
cd sws
npm install            # installs ws (for interop tests), TypeScript and the napi-rs CLI
npm run build          # builds the addon and copies it next to the package
```

## Layout

| Crate | Responsibility |
|---|---|
| `crates/sws-codec` | Frame headers, masking, UTF-8 and close payload validation. |
| `crates/sws-compression` | permessage-deflate negotiation and deflate contexts. |
| `crates/sws-transport` | TCP/TLS streams, HTTP upgrade parsing and building, CONNECT proxies. |
| `crates/sws-core` | Connection state machine: framing rules, fragmentation, close handshake, limits, heartbeat. |
| `crates/sws-client` | Client handshake, redirects, proxies, subprotocols. |
| `crates/sws-server` | Standalone listener, external upgrades, decisions. |
| `crates/sws-node` | N-API classes and the event bridge. |
| `lib/` | JavaScript API (`WebSocket`, `WebSocketServer`). |

## Checks before opening a pull request

```sh
cargo fmt --all
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
npm test               # includes interop tests against ws
npm run test:ts
```

Protocol changes should come with an Autobahn run (`npm run autobahn`) when
the fuzzing tools are available; see `autobahn/README.md`. `npm run bench`
writes the comparison against `ws` to `bench/results/`.

`npm run test:install` checks the packaging: it publishes the root package
and its platform packages to a registry that runs inside the script, installs
them into an empty directory without install scripts, and runs CommonJS,
ESM and TypeScript programs against the installation. It needs a built
addon (`npm run build:release`) and the platform list in `package.json`.

## Releasing

Releases are cut by pushing a `v*` tag; `.github/workflows/release.yml`
builds every target, runs the test suite on each target the runner can
execute, and publishes. Only those tested targets are listed in the
package's `optionalDependencies` (`scripts/platform-packages.js` keeps that
list in sync with the binaries that exist), so an npm install never resolves
to a package that was not tested. Cross-compiled binaries are attached to the
GitHub release until they have been tested on their platform.

Publishing authenticates with the `NPM_TOKEN` secret when it is set and
otherwise with npm Trusted Publishing; both produce provenance.

Keep the public API compatible with `ws` unless the change is documented in
`docs/MIGRATION.md` and `docs/COMPATIBILITY.md`.
