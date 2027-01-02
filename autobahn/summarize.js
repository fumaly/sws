'use strict';

// Summarizes an Autobahn report index (index.json) into pass/fail counts.
const fs = require('fs');
const path = require('path');

const file = process.argv[2];
const suite = path.basename(path.dirname(file));

if (!fs.existsSync(file)) {
  // A suite that died before it wrote a report has no verdict, so it must not
  // read as green. Name the suite instead of throwing ENOENT from readFileSync.
  console.error(`${suite}: no report at ${file}, the suite did not finish`);
  process.exitCode = 1;
} else {
  const index = JSON.parse(fs.readFileSync(file, 'utf8'));
  const counts = {};
  const failures = [];
  for (const [agent, cases] of Object.entries(index)) {
    for (const [caseName, result] of Object.entries(cases)) {
      counts[result.behavior] = (counts[result.behavior] || 0) + 1;
      if (result.behavior === 'FAILED' || result.behavior === 'ERROR') failures.push(`${caseName} (${agent})`);
    }
  }
  console.log(JSON.stringify({ file: suite, counts, failures }, null, 2));
  // Exit non-zero when any case failed, so CI stops on protocol errors.
  if (failures.length) process.exitCode = 1;
}
