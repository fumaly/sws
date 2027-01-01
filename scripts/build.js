#!/usr/bin/env node
'use strict';

// Builds the native addon with Cargo and copies it next to the package as
// `sws.<platform-triple>.node`, the name the loader looks for first.
//
//   node scripts/build.js [--release] [--target <rust-target>]
//
// Cross targets (anything but the host) are built with `cargo-zigbuild`
// when it is installed, which needs no cross toolchain beyond zig. Set
// CARGO to override the cargo command.

const { spawnSync } = require('child_process');
const { copyFileSync, existsSync, mkdirSync } = require('fs');
const { join } = require('path');
const { detectTriple } = require('../lib/loader');

const root = join(__dirname, '..');
const args = process.argv.slice(2);
const release = args.includes('--release');
const targetIndex = args.indexOf('--target');
const target = targetIndex === -1 ? process.env.SWS_TARGET : args[targetIndex + 1];

// Rust target triple -> npm platform triple.
const PLATFORM_TRIPLES = {
  'x86_64-unknown-linux-gnu': 'linux-x64-gnu',
  'x86_64-unknown-linux-musl': 'linux-x64-musl',
  'aarch64-unknown-linux-gnu': 'linux-arm64-gnu',
  'aarch64-unknown-linux-musl': 'linux-arm64-musl',
  'x86_64-apple-darwin': 'darwin-x64',
  'aarch64-apple-darwin': 'darwin-arm64',
  'x86_64-pc-windows-msvc': 'win32-x64-msvc',
  'aarch64-pc-windows-msvc': 'win32-arm64-msvc',
};

const hostTriple = detectTriple();
const triple = target ? PLATFORM_TRIPLES[target] : hostTriple;
if (!triple) {
  console.error(`sws: unknown target "${target}"; known: ${Object.keys(PLATFORM_TRIPLES).join(', ')}`);
  process.exit(1);
}
const cross = !!target && target !== Object.keys(PLATFORM_TRIPLES).find((key) => PLATFORM_TRIPLES[key] === hostTriple);

const targetDir = join(root, 'target', release ? 'release' : 'debug');
const candidates = [
  join(targetDir, 'sws_node.so'),
  join(targetDir, 'libsws_node.so'),
  join(targetDir, 'sws_node.dylib'),
  join(targetDir, 'libsws_node.dylib'),
  join(targetDir, 'sws_node.dll'),
];

function command(name) {
  const found = spawnSync('sh', ['-c', `command -v ${name}`], { encoding: 'utf8' });
  return found.status === 0 ? found.stdout.trim() : null;
}

let cargo = process.env.CARGO || 'cargo';
if (!process.env.CARGO && cross) {
  const zigbuild = command('cargo-zigbuild');
  if (!zigbuild) {
    console.error('sws: cross builds need cargo-zigbuild (cargo install cargo-zigbuild) and zig');
    process.exit(1);
  }
  cargo = 'cargo-zigbuild';
}

function build() {
  const buildArgs = cargo.endsWith('zigbuild')
    ? ['zigbuild', '-p', 'sws-node', '--package', 'sws-node']
    : ['build', '-p', 'sws-node', '--package', 'sws-node'];
  if (release) buildArgs.push('--release');
  if (target) buildArgs.push('--target', target);
  const env = { ...process.env };
  // The musl targets default to static linking, with which no shared
  // object can be produced; the addon links musl's libc dynamically.
  if (target && target.endsWith('-musl') && !env.RUSTFLAGS) {
    env.RUSTFLAGS = '-C target-feature=-crt-static';
  }
  const result = spawnSync(cargo, buildArgs, { stdio: 'inherit', env });
  if (result.status !== 0) process.exit(result.status || 1);
}

build();
// Cargo puts cross builds in `target/<triple>/<profile>`; cargo-zigbuild
// in `target/<triple>/<profile>`. Accept either.
const dirs = target
  ? [join(targetDir, target), join(root, 'target', target, release ? 'release' : 'debug')]
  : [targetDir];
const artifact = dirs
  .flatMap((dir) => candidates.map((file) => join(dir, file.replace(targetDir, ''))))
  .find((file) => existsSync(file));
if (!artifact) {
  console.error('sws: could not find the built addon in', dirs.join(' or '));
  process.exit(1);
}
const output = join(root, `sws.${triple}.node`);
copyFileSync(artifact, output);
console.log(`sws: wrote ${output}`);

// The same binary is what the platform package `speedywebsockets-<triple>`
// ships. Keeping it under npm/<triple>/ lets the packaging scripts and the
// release workflow work from one place.
const platformDir = join(root, 'npm', triple);
mkdirSync(platformDir, { recursive: true });
copyFileSync(artifact, join(platformDir, `speedywebsockets.${triple}.node`));
console.log(`sws: wrote ${join(platformDir, `speedywebsockets.${triple}.node`)}`);
