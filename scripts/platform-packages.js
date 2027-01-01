#!/usr/bin/env node
'use strict';

// Manages the prebuilt platform packages under npm/<triple>/ and the
// `optionalDependencies` entry of the root package, which is the list of
// targets the release advertises. Only targets with a binary in
// npm/<triple>/ can be advertised, so a release cannot announce a platform
// package that does not exist.
//
//   node scripts/platform-packages.js                       write the manifests; advertise every target with a binary
//   node scripts/platform-packages.js --targets a,b          advertise exactly these (fails if a binary is missing)
//   node scripts/platform-packages.js --check               verify every advertised target has a binary, change nothing
//
// A binary that exists but is not advertised (cross-compiled, not yet
// tested on its platform) is reported but is not an error: the release
// workflow advertises exactly the targets that passed the runtime tests.

const fs = require('fs');
const path = require('path');

const root = path.join(__dirname, '..');
const packagePath = path.join(root, 'package.json');
const pkg = require(packagePath);

// Every target the release workflow knows how to build. A target is only
// advertised once its binary exists (see the modes above).
const KNOWN_TARGETS = {
  'linux-x64-gnu': { os: 'linux', cpu: 'x64', libc: 'glibc' },
  'linux-x64-musl': { os: 'linux', cpu: 'x64', libc: 'musl' },
  'linux-arm64-gnu': { os: 'linux', cpu: 'arm64', libc: 'glibc' },
  'linux-arm64-musl': { os: 'linux', cpu: 'arm64', libc: 'musl' },
  'darwin-x64': { os: 'darwin', cpu: 'x64' },
  'darwin-arm64': { os: 'darwin', cpu: 'arm64' },
  'win32-x64-msvc': { os: 'win32', cpu: 'x64' },
  'win32-arm64-msvc': { os: 'win32', cpu: 'arm64' },
};

const args = process.argv.slice(2);
const mode = args.includes('--check') ? 'check' : 'write';
const targetsFlag = args.indexOf('--targets');
const binaryName = (triple) => `speedywebsockets.${triple}.node`;
const binaryPath = (triple) => path.join(root, 'npm', triple, binaryName(triple));

const built = Object.keys(KNOWN_TARGETS).filter((triple) => fs.existsSync(binaryPath(triple)));
let targets = built;
if (targetsFlag !== -1) {
  const requested = (args[targetsFlag + 1] || '').split(',').map((value) => value.trim()).filter(Boolean);
  const unknown = requested.filter((triple) => !KNOWN_TARGETS[triple]);
  const missing = requested.filter((triple) => !fs.existsSync(binaryPath(triple)));
  if (unknown.length || missing.length) {
    console.error(`speedywebsockets: cannot advertise ${[...new Set([...unknown, ...missing])].join(', ')} (unknown target or no binary in npm/<triple>/)`);
    process.exit(1);
  }
  targets = requested;
}

const advertised = Object.keys(pkg.optionalDependencies || {}).map((name) => name.replace(/^speedywebsockets-/, ''));
if (mode === 'check') {
  const stale = advertised.filter((triple) => !built.includes(triple));
  if (stale.length) {
    console.error(`speedywebsockets: optionalDependencies advertises ${stale.join(', ')} but npm/<triple>/ has no binary for it`);
    console.error('Run: node scripts/platform-packages.js --targets <tested targets>');
    process.exit(1);
  }
  const unlisted = built.filter((triple) => !advertised.includes(triple));
  if (unlisted.length) console.log(`speedywebsockets: built but not advertised (not runtime tested): ${unlisted.join(', ')}`);
  console.log(`speedywebsockets: optionalDependencies advertises ${advertised.length} target(s), each with a binary: ${advertised.join(', ') || 'none'}`);
  process.exit(0);
}

for (const triple of built) {
  const meta = KNOWN_TARGETS[triple];
  const manifest = {
    name: `speedywebsockets-${triple}`,
    version: pkg.version,
    description: `Speedy WebSockets (SWS) native addon for ${triple}`,
    license: pkg.license,
    repository: pkg.repository,
    main: binaryName(triple),
    files: [binaryName(triple)],
    os: [meta.os],
    cpu: [meta.cpu],
    engines: { node: pkg.engines.node },
  };
  if (meta.libc) manifest.libc = [meta.libc];
  fs.writeFileSync(path.join(root, 'npm', triple, 'package.json'), `${JSON.stringify(manifest, null, 2)}\n`);
}

pkg.optionalDependencies = Object.fromEntries(targets.map((triple) => [`speedywebsockets-${triple}`, pkg.version]));
fs.writeFileSync(packagePath, `${JSON.stringify(pkg, null, 2)}\n`);
console.log(`speedywebsockets: ${built.length} platform package manifest(s) written, ${targets.length} advertised: ${targets.join(', ') || 'none'}`);
