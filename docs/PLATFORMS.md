# Platform support

`speedywebsockets` ships as a pure JavaScript package plus prebuilt native
addons (`speedywebsockets-<triple>`). Installing it needs no Rust toolchain,
no C compiler and no network access beyond the npm registry: every
dependency, including TLS and compression, is pure Rust.

## Targets

The package's `optionalDependencies` lists exactly the targets whose
binaries were built **and passed the complete JavaScript test suite as a
runtime test**; `scripts/platform-packages.js` keeps that list in sync
from the binaries present and `npm publish` refuses to run otherwise.

| Package | Target | Status for 0.1.0 |
|---|---|---|
| `speedywebsockets-linux-x64-gnu` | `x86_64-unknown-linux-gnu` | **Built and tested.** Built with Rust 1.101.0 on x86_64 Linux (glibc 2.41). Passed the complete JavaScript suite (75 tests) on Node.js 18.20.8, 20.20.2, 22.24.0 and 24.24.0, all 517 Autobahn cases in four configurations (0 failures) and the benchmarks. Advertised. |
| `speedywebsockets-linux-x64-musl` | `x86_64-unknown-linux-musl` | **Built and tested.** Cross-compiled with `cargo-zigbuild` (zig 0.13). The complete JavaScript suite (75 tests) passed with this binary under Node.js 20.15.1 inside an Alpine 3.20 user space (musl, no glibc); installing the published package from a registry and loading it there was verified as well (see the implementation report). Advertised. |
| `speedywebsockets-linux-arm64-musl` | `aarch64-unknown-linux-musl` | **Built, runtime-tested under emulation only.** Cross-compiled with `cargo-zigbuild`. The suite was run with the binary under qemu-user (aarch64 Alpine, Node.js 20.15.1): see the table below. Not advertised in 0.1.0 because no arm64 hardware was available and the emulator crashed Node.js itself on one case. The binary is in the source archive under `npm/linux-arm64-musl/`. |
| `speedywebsockets-linux-arm64-gnu` | `aarch64-unknown-linux-gnu` | **Built, not runtime-tested.** Cross-compiled with `cargo-zigbuild`; no arm64 glibc user space was available to run it. Not advertised; binary in the source archive under `npm/linux-arm64-gnu/`. |
| `speedywebsockets-darwin-x64` | `x86_64-apple-darwin` | Not built. Needs a macOS runner. |
| `speedywebsockets-darwin-arm64` | `aarch64-apple-darwin` | Not built. Needs a macOS runner. |
| `speedywebsockets-win32-x64-msvc` | `x86_64-pc-windows-msvc` | Not built. Needs a Windows runner. |
| `speedywebsockets-win32-arm64-msvc` | `aarch64-pc-windows-msvc` | Not built. Needs a Windows runner. |

### Emulated arm64 run (qemu-user 10.0.13, aarch64 Alpine 3.20, Node.js 20.15.1)

| Run | Result |
|---|---|
| Complete suite, 75 tests | The run ends with a `SIGILL` crash inside Node.js's own code while it executes the test "messages of 16,385 fragments are accepted by default"; the addon itself reports no failure before that. (An earlier run also hit an order-dependent assertion in another test, since corrected.) |
| Same workload with the pure JavaScript `ws` library instead of SWS | Node.js crashed with the same `Illegal instruction`, which makes this an emulator/Node.js limitation rather than an SWS defect; the case passes natively on x86_64. |
| Complete suite with that one case marked skipped | **75 tests: 74 passed, 0 failed, 1 skipped** (57.3 s). |

On a platform without an advertised binary the loader throws
`SWS_ERR_NATIVE_BINDING_NOT_FOUND` instead of failing later. To use SWS on
such a platform today, clone the repository and run `npm run build:release`
(native build) or `npm run build:release:target --target <rust-target>`
(cross build through zig), which places the addon next to the package.

## Requirements

- Node.js 18 or newer. N-API 8 is used, so the same binary loads on every
  supported Node.js release.
- Linux binaries are specific to the C library: the loader picks the `gnu`
  or `musl` package from `process.report` (`glibcVersionRuntime`).

## Limitations by platform

- The `server` and `noServer` server modes take over the client socket's
  file descriptor and work on Unix only. On Windows use the standalone
  server (`port` option), which works everywhere.
- Direct writes from the JavaScript thread (see
  [CONFIGURATION.md](CONFIGURATION.md)) are used for plain TCP connections;
  TLS connections always write through the engine.
- TLS in the standalone server accepts PEM encoded `key` and `cert` strings
  and uses the bundled Mozilla root store (webpki-roots); the system
  certificate store is not consulted.
