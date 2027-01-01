'use strict';

// Summarizes an Autobahn report index (index.json) into pass/fail counts.
const fs = require('fs');
const path = require('path');
const file = process.argv[2];
const index = JSON.parse(fs.readFileSync(file, 'utf8'));
const counts = {};
const failures = [];
for (const [file, cases] of Object.entries(index)) {
  for (const [caseName, result] of Object.entries(cases)) {
    counts[result.behavior] = (counts[result.behavior] || 0) + 1;
    if (result.behavior === 'FAILED' || result.behavior === 'ERROR') failures.push(`${caseName} (${file})`);
  }
}
console.log(JSON.stringify({ file: path.basename(path.dirname(file)), counts, failures }, null, 2));
// Exit non-zero when any case failed, so CI stops on protocol errors.
if (failures.length) process.exitCode = 1;
