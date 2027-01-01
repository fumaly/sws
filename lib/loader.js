'use strict';

const { existsSync } = require('fs');
const { join } = require('path');

/**
 * Detects the platform triple of the running process, matching the names
 * used by the prebuilt `speedywebsockets-<triple>` packages.
 */
function detectTriple() {
  const platform = process.platform;
  const arch = process.arch;
  if (platform === 'linux') {
    return `linux-${arch}-${isMusl() ? 'musl' : 'gnu'}`;
  }
  if (platform === 'darwin') return `darwin-${arch}`;
  if (platform === 'win32') return `win32-${arch}-msvc`;
  throw new Error(`speedywebsockets does not support platform ${platform}`);
}

function isMusl() {
  // `process.report` is available on all supported Node.js versions and
  // reports the running glibc version on every architecture.
  try {
    const report = process.report?.getReport?.();
    if (report && report.header) {
      return !report.header.glibcVersionRuntime;
    }
  } catch {
    // Fall through to the conservative check below.
  }
  // Without a report, look for the dynamic loader of either C library.
  const arch = process.arch;
  const muslLoader = { x64: '/lib/ld-musl-x86_64.so.1', arm64: '/lib/ld-musl-aarch64.so.1' }[arch];
  const glibcLoader = { x64: '/lib/ld-linux-x86-64.so.2', arm64: '/lib/ld-linux-aarch64.so.1' }[arch];
  if (!muslLoader || !glibcLoader) return false;
  return existsSync(muslLoader) || !existsSync(glibcLoader);
}

/**
 * Loads the native addon: a local build first, then the optional platform
 * package. Throws a descriptive error when neither is available so that a
 * missing prebuilt binary never looks like a runtime bug.
 */
function loadNative() {
  const triple = detectTriple();
  const local = join(__dirname, '..', `sws.${triple}.node`);
  if (existsSync(local)) return require(local);
  const packageName = `speedywebsockets-${triple}`;
  try {
    return require(packageName);
  } catch (err) {
    if (err.code !== 'MODULE_NOT_FOUND') throw err;
    const missing = new Error(
      `speedywebsockets could not load its native addon for ${triple}. ` +
        `Install the optional dependency "${packageName}" (npm install --include=optional) ` +
        'or build it locally with "npm run build".'
    );
    missing.code = 'SWS_ERR_NATIVE_BINDING_NOT_FOUND';
    throw missing;
  }
}

let cached;
function getNative() {
  if (!cached) cached = loadNative();
  return cached;
}

module.exports = { detectTriple, getNative, loadNative };
