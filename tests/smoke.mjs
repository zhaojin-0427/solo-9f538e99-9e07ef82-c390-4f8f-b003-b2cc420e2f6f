// End-to-end smoke test: start the server on a temp dir, exercise the API.
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'timing-smoke-'));
const port = 18080 + Math.floor(Math.random() * 500);
const child = spawn(process.execPath, [new URL('../src/main.js', import.meta.url).pathname], {
  env: { ...process.env, DATA_DIR: dir, PORT: String(port) },
  stdio: ['ignore', 'pipe', 'pipe'],
});
child.stderr.on('data', (d) => process.stderr.write(d));
const base = `http://127.0.0.1:${port}`;
async function waitReady() {
  for (let i = 0; i < 100; i++) {
    try { const r = await fetch(`${base}/health`); if (r.ok) return; } catch { /* retry */ }
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error('server did not become ready');
}
async function call(method, p, body) {
  const r = await fetch(base + p, { method, headers: { 'content-type': 'application/json' }, body: body === undefined ? undefined : JSON.stringify(body) });
  const j = await r.json().catch(() => ({}));
  return { status: r.status, body: j };
}
const assert = (c, m) => { if (!c) { console.error('FAIL:', m); process.exitCode = 1; } else console.log('ok -', m); };
let failures = 0;
function eq(a, b, m) { if (JSON.stringify(a) !== JSON.stringify(b)) { failures++; console.error('FAIL:', m, 'got', JSON.stringify(a), 'want', JSON.stringify(b)); } else console.log('ok -', m); }

try {
  await waitReady();
  eq((await call('POST', '/points/CP1/readings', { readId: 'r1', bib: 7, ts: 1000 })).status, 201, 'first report 201');
  eq((await call('POST', '/points/CP1/readings', { readId: 'r1', bib: 7, ts: 1000 })).status, 200, 'identical retransmit 200');
  eq((await call('POST', '/points/CP1/readings', { readId: 'r1', bib: 7, ts: 2000 })).status, 409, 'same id different content 409');
  eq((await call('POST', '/points/CP1/readings', { readId: 'r2', bib: 7, ts: 900 })).status, 201, 'earlier late report 201');
  let r = await call('GET', '/points/CP1/results/7');
  eq(r.body.result?.readId, 'r2', 'earliest reading wins');
  eq((await call('POST', '/points/CP1/readings/r2/void')).status, 200, 'void 200');
  r = await call('GET', '/points/CP1/results/7');
  eq(r.body.result?.readId, 'r1', 'void promotes next earliest');
  eq((await call('POST', '/points/CP1/readings/r3/void')).status, 404, 'void unknown 404');
  eq((await call('POST', '/points/CP1/readings', { readId: 'r0', bib: 7, ts: 800 })).status, 201, 'late earlier report after void');
  r = await call('GET', '/points/CP1/results/7');
  eq(r.body.result?.readId, 'r0', 'late earlier report replaces score');
  await call('POST', '/points/CP2/readings', { readId: 's1', bib: 7, ts: 1800 });
  r = await call('GET', '/athletes/7/segment?from=CP1&to=CP2');
  eq(r.body.ms, 1000, 'segment = to - from winner');

  eq((await call('POST', '/points/CP1/seal')).status, 200, 'seal 200');
  eq((await call('POST', '/points/CP1/readings', { readId: 'r9', bib: 7, ts: 500 })).status, 409, 'report after seal 409');
  eq((await call('POST', '/points/CP1/readings/r1/void')).status, 409, 'void after seal 409');
  eq((await call('POST', '/points/CP1/seal')).status, 200, 'seal idempotent');
  eq((await call('POST', '/points/CP1/compact')).status, 200, 'compact 200');
  r = await call('GET', '/points/CP1/results/7');
  eq(r.body.result?.readId, 'r0', 'results survive compaction');

  // restart: everything acknowledged is still there
  child.kill('SIGKILL');
  await new Promise((res) => child.on('exit', res));
  const child2 = spawn(process.execPath, [new URL('../src/main.js', import.meta.url).pathname], {
    env: { ...process.env, DATA_DIR: dir, PORT: String(port) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child2.stderr.on('data', (d) => process.stderr.write(d));
  await waitReady();
  r = await call('GET', '/points/CP1/results/7');
  eq(r.body.result?.readId, 'r0', 'compacted result survives SIGKILL restart');
  eq((await call('POST', '/points/CP1/readings', { readId: 'r10', bib: 7, ts: 100 })).status, 409, 'seal survives restart');
  eq((await call('POST', '/points/CP2/readings', { readId: 's2', bib: 8, ts: 1900 })).status, 201, 'live point still accepts after restart');
  r = await call('GET', '/points/CP2/results');
  eq(r.body.count, 2, 'live point recovered both readings');
  child2.kill('SIGKILL');
  await new Promise((res) => child2.on('exit', res));
} finally {
  try { child.kill('SIGKILL'); } catch { /* ignore */ }
  fs.rmSync(dir, { recursive: true, force: true });
}
if (failures) { console.error(`${failures} assertions failed`); process.exit(1); }
console.log('smoke: all assertions passed');
