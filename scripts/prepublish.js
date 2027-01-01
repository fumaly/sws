#!/usr/bin/env node
'use strict';

// Runs before `npm publish`: makes sure the package only advertises platform
// packages whose binaries exist, and that at least one does. The list of
// advertised targets is maintained by scripts/platform-packages.js.
// Set SWS_SKIP_PREPUBLISH=1 to bypass for local tooling.

const { spawnSync } = require('child_process');
const path = require('path');

if (process.env.SWS_SKIP_PREPUBLISH === '1') process.exit(0);
const root = path.join(__dirname, '..');
const result = spawnSync(process.execPath, [path.join(__dirname, 'platform-packages.js'), '--check'], { stdio: 'inherit', cwd: root });
if (result.status !== 0) process.exit(result.status || 1);
const pkg = require(path.join(root, 'package.json'));
const targets = Object.keys(pkg.optionalDependencies || {});
if (targets.length === 0) {
  console.error('speedywebsockets: no platform package is advertised; build at least one target (npm run build:release)');
  process.exit(1);
}
for (const name of targets) {
  const triple = name.replace(/^speedywebsockets-/, '');
  if (pkg.optionalDependencies[name] !== pkg.version) {
    console.error(`speedywebsockets: ${name} is pinned to ${pkg.optionalDependencies[name]} but the package is ${pkg.version}`);
    process.exit(1);
  }
  if (!require('fs').existsSync(path.join(root, 'npm', triple, `speedywebsockets.${triple}.node`))) {
    console.error(`speedywebsockets: npm/${triple}/speedywebsockets.${triple}.node is missing`);
    process.exit(1);
  }
}
console.log(`speedywebsockets: ${targets.length} platform package(s) ready: ${targets.join(', ')}`);
