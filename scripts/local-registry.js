#!/usr/bin/env node
'use strict';

// A minimal npm registry for validating the published packages without
// touching the real registry. It implements just enough of the registry
// API for `npm publish` and `npm install`: a package document, tarball
// downloads and the publish endpoint. Nothing is persisted.
//
//   node scripts/local-registry.js check                 everything below in one go (used by `npm run test:install`)
//   node scripts/local-registry.js serve [--port 4873]  keep a registry running for manual experiments
//   node scripts/local-registry.js publish [--registry URL]
//   node scripts/local-registry.js install [--registry URL] [--os linux --cpu x64 --libc glibc]
//
// `publish` publishes the root package and every platform package listed in
// its optionalDependencies. `install` creates an empty directory, installs
// the package from the registry (npm picks the optional dependency that
// matches the platform) and runs a CommonJS, an ESM and a TypeScript
// program against it. The install needs no toolchain and runs no install
// scripts.

const { createHash } = require('crypto');
const { spawn } = require('child_process');
const { mkdtempSync, rmSync, writeFileSync, mkdirSync, existsSync } = require('fs');
const http = require('http');
const os = require('os');
const path = require('path');

const root = path.join(__dirname, '..');

function arg(name, fallback) {
  const args = process.argv.slice(2);
  const index = args.indexOf(`--${name}`);
  return index === -1 ? fallback : args[index + 1];
}

const mode = process.argv[2];
const port = Number(arg('port', '4873'));
const registry = arg('registry', `http://127.0.0.1:${port}/`);

// Runs a child process to completion. The calls are asynchronous so that
// the registry server in this process can answer while npm runs.
function run(command, args, options = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { stdio: 'inherit', ...options });
    child.on('error', reject);
    child.on('close', (code, signal) => (code === 0 ? resolve() : reject(new Error(`${command} ${args[0]} ${args[1] || ''} failed (${signal || code})`))));
  });
}

function serve(listenPort, registry) {
  const packages = new Map();
  // Known once the server listens; tarball URLs in the package documents
  // point back to this server.
  let base = registry;
  const json = (res, status, body) => {
    res.writeHead(status, { 'content-type': 'application/json' });
    res.end(JSON.stringify(body));
  };
  const server = http.createServer((req, res) => {
    const url = new URL(req.url, `http://${req.headers.host || '127.0.0.1'}/`);
    const parts = url.pathname.split('/').filter(Boolean);
    // Tarball: /<name>/-/<name>-<version>.tgz
    if (parts.length === 3 && parts[1] === '-' && parts[2].endsWith('.tgz')) {
      const pkg = packages.get(parts[0]);
      const file = pkg && pkg.tarballs.get(parts[2]);
      if (!file) return json(res, 404, { error: 'not found' });
      res.writeHead(200, { 'content-type': 'application/octet-stream', 'content-length': file.length });
      return res.end(file);
    }
    // Publish: PUT /<name>
    if (req.method === 'PUT' && parts.length === 1) {
      let body = '';
      req.on('data', (chunk) => { body += chunk; });
      req.on('end', () => {
        const doc = JSON.parse(body);
        const name = doc.name;
        const versions = doc.versions || {};
        const pkg = packages.get(name) || { versions: {}, tarballs: new Map(), 'dist-tags': {} };
        for (const [version, manifest] of Object.entries(versions)) {
          const attachment = doc._attachments[`${name}-${version}.tgz`];
          const data = Buffer.from(attachment.data, 'base64');
          pkg.tarballs.set(`${name}-${version}.tgz`, data);
          pkg.versions[version] = {
            ...manifest,
            _id: `${name}@${version}`,
            dist: {
              tarball: `${base}${name}/-/${name}-${version}.tgz`,
              shasum: createHash('sha1').update(data).digest('hex'),
              integrity: `sha512-${createHash('sha512').update(data).digest('base64')}`,
            },
          };
        }
        for (const [tag, version] of Object.entries(doc['dist-tags'] || { latest: Object.keys(versions).pop() })) {
          pkg['dist-tags'][tag] = version;
        }
        packages.set(name, pkg);
        console.log(`registry: published ${name}@${Object.keys(versions).join(', ')}`);
        json(res, 200, { ok: true, id: name, rev: `1-${Date.now()}` });
      });
      return undefined;
    }
    // Package document: GET /<name>
    if (req.method === 'GET' && parts.length === 1) {
      const pkg = packages.get(parts[0]);
      if (!pkg) return json(res, 404, { error: 'not found' });
      return json(res, 200, {
        _id: parts[0],
        name: parts[0],
        'dist-tags': pkg['dist-tags'],
        versions: pkg.versions,
        time: { created: new Date().toISOString(), modified: new Date().toISOString() },
      });
    }
    return json(res, 404, { error: 'not found', reason: `unsupported request ${req.method} ${url.pathname}` });
  });
  return new Promise((resolve) => {
    server.listen(listenPort, '127.0.0.1', () => {
      base = `http://127.0.0.1:${server.address().port}/`;
      resolve({ server, registry: base });
    });
  });
}

async function publish(registry) {
  const pkg = require(path.join(root, 'package.json'));
  const targets = Object.keys(pkg.optionalDependencies || {});
  if (!targets.length) {
    console.error('local-registry: no platform package is advertised');
    process.exit(1);
  }
  // npm insists on credentials before it sends anything; the registry
  // accepts any token, so a throw-away one keeps the real ~/.npmrc untouched.
  const dir = mkdtempSync(path.join(os.tmpdir(), 'sws-registry-'));
  const npmrc = path.join(dir, 'npmrc');
  writeFileSync(npmrc, `${registry.replace(/^https?:/, '')}:_authToken=local-registry\n`);
  const env = { ...process.env, NPM_CONFIG_USERCONFIG: npmrc };
  const args = ['publish', '--registry', registry, '--access', 'public'];
  for (const name of targets) {
    const triple = name.replace(/^speedywebsockets-/, '');
    await run('npm', args, { cwd: path.join(root, 'npm', triple), env });
  }
  await run('npm', args, { cwd: root, env });
  rmSync(dir, { recursive: true, force: true });
}

async function install(registry, platform = {}) {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'sws-install-'));
  const pkg = require(path.join(root, 'package.json'));
  const npmFlags = ['--registry', registry, '--no-audit', '--no-fund', '--ignore-scripts'];
  for (const key of ['os', 'cpu', 'libc']) {
    if (platform[key]) npmFlags.push(`--${key}`, platform[key]);
  }
  console.log(`local-registry: installing speedywebsockets@${pkg.version} into ${dir}`);
  await run('npm', ['init', '-y'], { cwd: dir, stdio: 'ignore' });
  await run('npm', ['install', `speedywebsockets@${pkg.version}`, ...npmFlags], { cwd: dir });
  const expected = Object.keys(pkg.optionalDependencies || {}).filter((name) => existsSync(path.join(dir, 'node_modules', name)));
  console.log(`local-registry: platform packages installed: ${expected.join(', ') || 'none'}`);

  const program = `
const SWS = require('speedywebsockets');
const wss = new SWS.WebSocketServer({ port: 0 }, (ws) => ws.on('message', (data, isBinary) => ws.send(data, { binary: isBinary })));
wss.on('listening', () => {
  const ws = new SWS.WebSocket('ws://127.0.0.1:' + wss.address().port);
  const done = (err) => { if (err) { console.error(err); process.exit(1); } wss.close(() => console.log('round trip ok')); };
  ws.on('error', done);
  ws.on('message', (data) => { if (data.toString() !== 'hello') done(new Error('wrong echo: ' + data)); else ws.close(1000); });
  ws.on('close', (code) => done(code === 1000 ? null : new Error('close code ' + code)));
  ws.on('open', () => ws.send('hello'));
});
`;
  writeFileSync(path.join(dir, 'cjs.cjs'), program);
  writeFileSync(path.join(dir, 'esm.mjs'), program.replace("const SWS = require('speedywebsockets');", "import SWS from 'speedywebsockets';"));
  const typescript = path.join(root, 'node_modules', 'typescript', 'bin', 'tsc');
  if (existsSync(typescript)) {
    mkdirSync(path.join(dir, 'ts'));
    // The program is written against the declarations only; its JavaScript
    // output runs against the installed package.
    writeFileSync(path.join(dir, 'ts', 'ts.ts'), [
      "import { WebSocket, WebSocketServer } from 'speedywebsockets';",
      'const wss: WebSocketServer = new WebSocketServer({ port: 0 }, (ws: WebSocket) => {',
      "  ws.on('message', (data: Buffer, isBinary: boolean) => ws.send(data, { binary: isBinary }));",
      '});',
      "wss.on('listening', () => {",
      "  const address = wss.address();",
      "  if (address === null || typeof address === 'string') throw new Error('no listening address');",
      "  const ws: WebSocket = new WebSocket('ws://127.0.0.1:' + address.port);",
      "  ws.on('error', (err: Error) => { console.error(err); process.exit(1); });",
      "  ws.on('message', (data: Buffer) => ws.close(data.toString() === 'hello' ? 1000 : 1002));",
      "  ws.on('close', (code: number) => wss.close(() => { if (code !== 1000) process.exit(1); console.log('typescript ok'); }));",
      "  ws.on('open', () => ws.send('hello'));",
      '});',
      '',
    ].join('\n'));
    writeFileSync(path.join(dir, 'ts', 'tsconfig.json'), JSON.stringify({
      compilerOptions: {
        strict: true, esModuleInterop: true, module: 'node16', moduleResolution: 'node16', target: 'es2022',
        outDir: '../out', rootDir: '..', types: ['node'], typeRoots: [path.join(root, 'node_modules', '@types')],
      },
      include: ['*.ts'],
    }));
    await run(process.execPath, [typescript, '-p', path.join(dir, 'ts')], { cwd: dir });
    await run(process.execPath, [path.join(dir, 'out', 'ts', 'ts.js')], { cwd: dir });
  } else {
    console.log('local-registry: TypeScript not installed, skipping the TypeScript check');
  }
  await run(process.execPath, [path.join(dir, 'cjs.cjs')], { cwd: dir });
  console.log('commonjs ok');
  await run(process.execPath, [path.join(dir, 'esm.mjs')], { cwd: dir });
  console.log('esm ok');
  rmSync(dir, { recursive: true, force: true });
}

async function check() {
  const { server, registry: url } = await serve(0, '');
  try {
    await publish(url);
    await install(url);
  } finally {
    server.close();
  }
}

if (mode === 'serve') serve(port, registry).then(({ registry: url }) => console.log(`registry: listening on ${url}`));
else if (mode === 'publish') publish(registry).catch((err) => { console.error(err.message); process.exit(1); });
else if (mode === 'install') {
  const platform = {};
  for (const key of ['os', 'cpu', 'libc']) {
    const value = arg(key, null);
    if (value) platform[key] = value;
  }
  install(registry, platform).catch((err) => { console.error(err.message); process.exit(1); });
} else if (mode === 'check') check().catch((err) => { console.error(err.message); process.exit(1); });
else {
  console.error('usage: node scripts/local-registry.js check|serve|publish|install [--port 4873] [--registry URL] [--os .. --cpu .. --libc ..]');
  process.exit(2);
}
