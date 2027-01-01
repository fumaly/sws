'use strict';

// Runs every `*.test.js` file in this directory with the built-in test
// runner. The file list is expanded here because no shell expands a glob on
// Windows, and only Node.js 21 and newer expand one themselves.

const { readdirSync } = require('node:fs');
const { join } = require('node:path');
const { spawnSync } = require('node:child_process');

const [major, minor] = process.versions.node.split('.').map(Number);
// `--test-timeout` exists since Node.js 20.11 and 21.2: a test that waits
// for an event that never arrives must fail instead of running for hours.
const hasTestTimeout = (major === 20 && minor >= 11) || major === 21 && minor >= 2 || major > 21;

const files = readdirSync(__dirname)
  .filter((name) => name.endsWith('.test.js'))
  .sort()
  .map((name) => join(__dirname, name));

const args = ['--test'];
if (hasTestTimeout) args.push('--test-timeout=120000');
args.push(...files);

const { status } = spawnSync(process.execPath, args, { stdio: 'inherit' });
process.exit(status === null ? 1 : status);
