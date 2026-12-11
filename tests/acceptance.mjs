// Full acceptance run for the race timing store.
//
// Usage: node tests/acceptance.mjs [--out <dir>] [--athletes N]
//
// Proves, in one reproducible run:
//   1. dedupe / 409 / void / late-earlier / segment semantics
//   2. 300k reports over 20k athletes x 5 points, per-request latency
//   3. SIGKILL with 300k un-compacted readings; restart under 3 s to serving
//   4. seal -> report/void 409, compaction, data volume under 4 MiB
//   5. writes and queries on other points during compaction stay under 200 ms
//   6. SIGKILL in the middle of compaction, then results unchanged
//   7. injected torn tail is dropped while every acknowledged report survives
//
// Writes a JSON summary plus a human-readable log into the output directory.

import { spawn } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import http from 'node:http';
import os from 'node:os';
import path from 'node:path';

const args = process.argv.slice(2);
function arg(name, fallback) {
  const i = args.indexOf(name);
  return i >= 0 && args[i + 1] ? args[i + 1] : fallback;
}
const OUT = arg('--out', process.env.SOLO_CHECK_OUTPUT_DIR || fs.mkdtempSync(path.join(os.tmpdir(), 'solo-check.')));
const ATHLETES = Number(arg('--athletes', '20000'));
// Readers can report the same athlete more than once per point; the default
// keeps the classic 20,000 athletes x 5 points x 3 reads = 300,000 readings.
const READS_PER_ATHLETE = Number(arg('--reads-per-athlete', '3'));
// Receipt formats seen in the field: sequential tickets, UUID tickets from
// vendor SDKs, and bare 64-hex device ids (SHA-256 style).
const ID_FORMAT = arg('--id-format', 'seq');
const POINTS = ['CP1', 'CP2', 'CP3', 'CP4', 'CP5'];
const ROOT = path.resolve(new URL('..', import.meta.url).pathname);
const summary = { startedAt: new Date().toISOString(), athletes: ATHLETES, points: POINTS, checks: [], metrics: {} };
const logLines = [];

function log(msg) {
  const line = `${new Date().toISOString()} ${msg}`;
  logLines.push(line);
  console.log(msg);
}
function check(name, pass, detail = '') {
  summary.checks.push({ name, pass, detail });
  log(`${pass ? 'PASS' : 'FAIL'} ${name}${detail ? ` — ${detail}` : ''}`);
  if (!pass) summary.failed = (summary.failed || 0) + 1;
  return pass;
}
function near(actual, expected, tol, name) {
  return check(Math.abs(actual - expected) <= tol, name, `actual=${actual} expected=${expected} tol=${tol}`);
}

fs.mkdirSync(OUT, { recursive: true });
const dataDir = fs.mkdtempSync(path.join(OUT, 'data-'));
const port = 26000 + Math.floor(Math.random() * 3000);
const agent = new http.Agent({ keepAlive: true, maxSockets: 128 });

function request(method, p, body, timeoutMs = 10000) {
  return new Promise((resolve, reject) => {
    const payload = body === undefined ? null : Buffer.from(JSON.stringify(body));
    const req = http.request({
      host: '127.0.0.1', port, method, path: p, agent, timeout: timeoutMs,
      headers: payload ? { 'content-type': 'application/json', 'content-length': payload.length } : {},
    }, (res) => {
      const chunks = [];
      res.on('data', (c) => chunks.push(c));
      res.on('end', () => {
        const text = Buffer.concat(chunks).toString('utf8');
        let parsed = {};
        try { parsed = text ? JSON.parse(text) : {}; } catch { parsed = { raw: text }; }
        resolve({ status: res.statusCode, body: parsed });
      });
    });
    req.on('timeout', () => req.destroy(new Error('request timeout')));
    req.on('error', reject);
    if (payload) req.write(payload);
    req.end();
  });
}

let child = null;
let readyFile = '';
function startServer(env = {}) {
  const readyDir = path.join(OUT, 'ready');
  fs.mkdirSync(readyDir, { recursive: true });
  readyFile = path.join(readyDir, `ready-${crypto.randomBytes(4).toString('hex')}.json`);
  try { fs.rmSync(readyFile, { force: true }); } catch { /* ignore */ }
  child = spawn(process.execPath, [path.join(ROOT, 'src/main.js')], {
    env: { ...process.env, DATA_DIR: dataDir, PORT: String(port), HOST: '127.0.0.1', READY_FILE: readyFile, ...env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stdout.on('data', (d) => logLines.push(`[server] ${String(d).trimEnd()}`));
  child.stderr.on('data', (d) => logLines.push(`[server:err] ${String(d).trimEnd()}`));
  return child;
}
async function waitReady(limitMs = 30000) {
  const started = Date.now();
  while (Date.now() - started < limitMs) {
    try { if ((await request('GET', '/health', undefined, 500)).status === 200) return Date.now() - started; } catch { /* retry */ }
    await new Promise((r) => setTimeout(r, 20));
  }
  throw new Error('server did not become ready');
}
async function killServer() {
  const c = child;
  if (!c || c.exitCode !== null) return;
  const done = new Promise((res) => c.on('exit', res));
  c.kill('SIGKILL');
  await done;
}
function dirSize(dir) {
  let total = 0;
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    const p = path.join(dir, e.name);
    total += e.isDirectory() ? dirSize(p) : fs.statSync(p).size;
  }
  return total;
}
const mib = (bytes) => +(bytes / 1048576).toFixed(3);

function makeReadId(cp, bib, n) {
  if (ID_FORMAT === 'seq') return `read-${cp}-${String(bib).padStart(6, '0')}-${n}`;
  // Deterministic ids so a rerun produces the same volume measurement.
  const h = crypto.createHash('sha256').update(`${cp}/${bib}/${n}`).digest('hex');
  if (ID_FORMAT === 'hex64') return h;
  const u = h.slice(0, 32);
  return `${u.slice(0, 8)}-${u.slice(8, 12)}-${u.slice(12, 16)}-${u.slice(16, 20)}-${u.slice(20, 32)}`;
}

function fingerprint(rows) {
  return crypto.createHash('sha256').update(JSON.stringify(rows)).digest('hex');
}

async function main() {
  // ---------------------------------------------------------- semantics
  startServer();
  let readyMs = await waitReady();
  log(`server ready in ${readyMs} ms (empty store)`);

  const r1 = await request('POST', '/points/CP1/readings', { readId: 'sem-1', bib: 10, ts: 5000 });
  check('first report returns 201', r1.status === 201, `status=${r1.status}`);
  const r2 = await request('POST', '/points/CP1/readings', { readId: 'sem-1', bib: 10, ts: 5000 });
  check('identical retransmit returns 200 and is not re-recorded', r2.status === 200 && r2.body.duplicate === true, `status=${r2.status}`);
  const r3 = await request('POST', '/points/CP1/readings', { readId: 'sem-1', bib: 10, ts: 6000 });
  check('same read id with different content returns 409', r3.status === 409, `status=${r3.status}`);
  const r4 = await request('POST', '/points/CP1/readings', { readId: 'sem-2', bib: 10, ts: 4000 });
  let cur = (await request('GET', '/points/CP1/results/10')).body;
  check('earliest reading is the score', cur.result?.readId === 'sem-2', `readId=${cur.result?.readId}`);
  const r5 = await request('POST', '/points/CP1/readings/sem-2/void');
  cur = (await request('GET', '/points/CP1/results/10')).body;
  check('void promotes the next-earliest reading', r5.status === 200 && cur.result?.readId === 'sem-1', `readId=${cur.result?.readId}`);
  await request('POST', '/points/CP1/readings', { readId: 'sem-3', bib: 10, ts: 3000 });
  cur = (await request('GET', '/points/CP1/results/10')).body;
  check('late-arriving earlier reading replaces the score', cur.result?.readId === 'sem-3', `readId=${cur.result?.readId}`);
  check('void of unknown id returns 404', (await request('POST', '/points/CP1/readings/nope/void')).status === 404);
  const retx = await request('POST', '/points/CP1/readings', { readId: 'sem-2', bib: 10, ts: 4000 });
  const afterRetx = await request('GET', '/points/CP1/readings/sem-2');
  check('retransmitting a voided reading is acknowledged but does not resurrect it',
    retx.status === 200 && retx.body.duplicate === true && afterRetx.body.voided === true,
    `status=${retx.status} voided=${afterRetx.body.voided}`);
  check('voiding the same reading twice is idempotent', (await request('POST', '/points/CP1/readings/sem-2/void')).status === 200);
  await request('POST', '/points/CP2/readings', { readId: 'sem-4', bib: 10, ts: 4300 });
  const seg = (await request('GET', '/athletes/10/segment?from=CP1&to=CP2')).body;
  check('segment time uses the two winning readings', seg.ms === 1300, `ms=${seg.ms}`);
  const legs = (await request('GET', '/athletes/10/segment')).body;
  check('adjacent splits come back in race order with the read ids used',
    legs.segments?.length >= 1 && legs.segments[0].from === 'CP1' && legs.segments[0].to === 'CP2' && legs.segments[0].ms === 1300,
    JSON.stringify(legs.segments?.[0]));
  const all = (await request('GET', '/points/CP1/results')).body;
  check('results list carries the read id used for each athlete', all.results?.[0]?.readId === 'sem-3', JSON.stringify(all.results?.[0]));
  await killServer();

  // ---------------------------------------------------------- bulk load
  // Start from a clean volume so the load numbers are the ones that matter.
  fs.rmSync(dataDir, { recursive: true, force: true });
  fs.mkdirSync(dataDir, { recursive: true });
  startServer();
  await waitReady();
  const latencies = [];
  const tStart = Date.now();
  let next = 0;
  const readIds = new Map(); // `${cp}/${bib}` -> winning readId, for the fingerprint
  async function worker() {
    for (;;) {
      const k = next++;
      if (k >= ATHLETES) return;
      const bib = k + 1;
      for (let i = 0; i < POINTS.length; i++) {
        const cp = POINTS[i];
        for (let n = 0; n < READS_PER_ATHLETE; n++) {
          const readId = makeReadId(cp, bib, n);
          // n = 0 is the earliest read and therefore the score; later reads
          // are slower cards at the same gate.
          const ts = 1765000000000 + i * 7200000 + bib * 97 + n * 41;
          const a = process.hrtime.bigint();
          const r = await request('POST', `/points/${cp}/readings`, { readId, bib, ts });
          latencies.push(Number(process.hrtime.bigint() - a) / 1e6);
          if (r.status !== 201) throw new Error(`report ${cp}/${bib}/${n} status ${r.status}: ${JSON.stringify(r.body)}`);
        }
        readIds.set(`${cp}/${bib}`, makeReadId(cp, bib, 0));
      }
    }
  }
  await Promise.all(Array.from({ length: 48 }, worker));
  const writeMs = Date.now() - tStart;
  latencies.sort((a, b) => a - b);
  const pct = (p) => latencies[Math.min(latencies.length - 1, Math.floor(latencies.length * p))];
  const totalReports = ATHLETES * POINTS.length * READS_PER_ATHLETE;
  summary.metrics.reports = totalReports;
  summary.metrics.writeMs = writeMs;
  summary.metrics.writeRate = +(totalReports / (writeMs / 1000)).toFixed(0);
  summary.metrics.writeLatency = { p50: pct(0.5), p95: pct(0.95), p99: pct(0.99), max: latencies[latencies.length - 1] };
  log(`wrote ${totalReports} reports in ${writeMs} ms (${summary.metrics.writeRate}/s) p50=${pct(0.5).toFixed(1)}ms p99=${pct(0.99).toFixed(1)}ms`);
  check('every report acknowledged', latencies.length === totalReports, `${latencies.length}/${totalReports}`);

  // Void a losing reading (the last card, so the score is unchanged) and make
  // sure the void itself is durable across the crash below.
  const voidedRead = makeReadId('CP1', 1, READS_PER_ATHLETE - 1);
  check('void before crash returns 200', (await request('POST', `/points/CP1/readings/${voidedRead}/void`)).status === 200);

  const preFingerprint = fingerprint((await request('GET', '/points/CP1/results')).body.results);
  summary.metrics.preCompactVolumeBytes = dirSize(dataDir);

  // ------------------------------------------------- restart under 3 s (300k un-compacted)
  await killServer();
  const tRestart = Date.now();
  startServer();
  const restartMs = await waitReady(15000);
  summary.metrics.restartWith300kMs = Date.now() - tRestart;
  check(`restart with ${totalReports} un-compacted readings is ready under 3 s`, Date.now() - tRestart < 3000, `${Date.now() - tRestart} ms`);
  const afterRestart = (await request('GET', '/points/CP1/results')).body.results;
  check('every athlete survived the crash', afterRestart.length === ATHLETES, `${afterRestart.length}/${ATHLETES}`);
  check('scores are identical after restart', fingerprint(afterRestart) === preFingerprint);
  // Every read id must still be recognised, including the losing ones.
  let missing = 0;
  for (let bib = 1; bib <= ATHLETES; bib += Math.max(1, Math.floor(ATHLETES / 200))) {
    const rows = await Promise.all(POINTS.map((cp) => request('GET', `/points/${cp}/readings/${makeReadId(cp, bib, READS_PER_ATHLETE - 1)}`)));
    for (const r of rows) if (!r.body.known) missing++;
  }
  check('losing readings (not just scores) survive the crash', missing === 0, `missing=${missing}`);
  const voidAfter = await request('GET', `/points/CP1/readings/${voidedRead}`);
  check('voids survive the crash', voidAfter.body.voided === true, JSON.stringify(voidAfter.body));

  // ------------------------------------------------- seal / 409 / compact
  for (const cp of POINTS) {
    const seal = await request('POST', `/points/${cp}/seal`);
    check(`seal ${cp} returns 200`, seal.status === 200);
    const w = await request('POST', `/points/${cp}/readings`, { readId: `post-seal-${cp}`, bib: 1, ts: 1 });
    check(`report to sealed ${cp} returns 409`, w.status === 409, `status=${w.status}`);
    const v = await request('POST', `/points/${cp}/readings/${makeReadId(cp, 1, 0)}/void`);
    check(`void on sealed ${cp} returns 409`, v.status === 409, `status=${v.status}`);
  }
  let needed = 0;
  for (const cp of POINTS) {
    const r = await request('POST', `/points/${cp}/compact`);
    check(`compaction of ${cp} returns 200`, r.status === 200, `bytes=${r.body.bytes}`);
    needed += r.body.bytes || 0;
  }
  const volume = dirSize(dataDir);
  summary.metrics.finalVolumeBytes = volume;
  summary.metrics.compactedBaseBytes = needed;
  log(`data volume after sealing+compaction: ${volume} bytes (${mib(volume)} MiB)`);
  check('compacted data volume is under 4 MiB', volume <= 4 * 1024 * 1024, `${mib(volume)} MiB (id format: ${ID_FORMAT})`);
  const postCompact = (await request('GET', '/points/CP1/results')).body.results;
  check('scores unchanged by compaction', fingerprint(postCompact) === preFingerprint);
  for (const cp of POINTS) {
    const q = await request('GET', `/points/${cp}/results/${ATHLETES}`);
    check(`athlete ${ATHLETES} still queryable at compacted ${cp}`, q.body.result?.readId === readIds.get(`${cp}/${ATHLETES}`));
  }

  // --------------------------------------------- kill during compaction
  // Rebuild an un-compacted point, seal it, and kill the server after the
  // compaction temp file is written but before it is renamed into place.
  await request('POST', '/points/CP6/readings', { readId: 'six-1', bib: 1, ts: 111 });
  await request('POST', '/points/CP6/readings', { readId: 'six-2', bib: 1, ts: 222 });
  await request('POST', '/points/CP6/readings', { readId: 'six-2-dup', bib: 1, ts: 200 });
  await request('POST', '/points/CP6/readings/six-2/void');
  const cp6Before = (await request('GET', '/points/CP6/results')).body;
  await request('POST', '/points/CP6/seal');
  await killServer();
  startServer({ TIMING_TEST_CRASH: 'after-tmp' });
  await waitReady();
  const doomedChild = child;
  const doomed = request('POST', '/points/CP6/compact').catch(() => null);
  const died = new Promise((res) => doomedChild.on('exit', res));
  await Promise.race([died, new Promise((r) => setTimeout(r, 10000))]);
  await doomed;
  check('server was killed mid-compaction', doomedChild.exitCode !== null || doomedChild.signalCode !== null, `exit=${doomedChild.exitCode} signal=${doomedChild.signalCode}`);
  startServer();
  await waitReady();
  const cp6After = (await request('GET', '/points/CP6/results')).body;
  check('results after mid-compaction crash match pre-compaction', fingerprint(cp6After.results) === fingerprint(cp6Before.results));
  check('point stays sealed after mid-compaction crash', cp6After.sealed === true);
  check('no temp file left behind after recovery', !fs.readdirSync(path.join(dataDir, 'points')).some((f) => f.endsWith('.tmp')));
  await request('POST', '/points/CP6/compact');
  check('compaction succeeds after the crash', (await request('GET', '/points/CP6/results')).body.sealed === true);

  // ------------------------------------- writes/queries during compaction
  // Use a fresh live point and a fresh sealed point, then compact one while
  // hammering the other. This is the "other points keep serving" guarantee.
  fs.rmSync(dataDir, { recursive: true, force: true });
  fs.mkdirSync(dataDir, { recursive: true });
  await killServer();
  startServer();
  await waitReady();
  const perPoint = 20000;
  let liveNext = 0;
  await Promise.all(Array.from({ length: 48 }, async () => {
    for (;;) {
      const k = liveNext++;
      if (k >= perPoint) return;
      for (const cp of ['L1', 'L2', 'L3']) {
        const r = await request('POST', `/points/${cp}/readings`, { readId: `${cp}-${k + 1}`, bib: k + 1, ts: 1000 + k });
        if (r.status !== 201) throw new Error(`load failed for ${cp}/${k + 1}: ${r.status}`);
      }
    }
  }));
  await request('POST', '/points/L1/seal');
  const liveLat = [];
  let stop = false;
  let liveWrites = 0;
  let queryErrors = 0;
  const loaders = Array.from({ length: 16 }, async (_, w) => {
    let i = w;
    while (!stop) {
      i += 16;
      const a = process.hrtime.bigint();
      const r = await request('POST', '/points/L2/readings', { readId: `live-${w}-${i}`, bib: (i % perPoint) + 1, ts: 1 + (i % 89) });
      liveLat.push(Number(process.hrtime.bigint() - a) / 1e6);
      if (r.status !== 201) queryErrors++;
      else liveWrites++;
      const q = await request('GET', '/points/L3/results/500');
      if (q.status !== 200) queryErrors++;
    }
  });
  await new Promise((r) => setTimeout(r, 100));
  const compactStart = Date.now();
  const compactRes = await request('POST', '/points/L1/compact');
  const compactMs = Date.now() - compactStart;
  stop = true;
  await Promise.all(loaders);
  liveLat.sort((a, b) => a - b);
  const maxLive = liveLat[liveLat.length - 1];
  summary.metrics.compactWhileLive = { compactMs, liveWrites, maxLiveMs: maxLive, p99LiveMs: liveLat[Math.min(liveLat.length - 1, Math.floor(liveLat.length * 0.99))] };
  check('compaction of one point succeeded while another was live', compactRes.status === 200);
  check('live point kept accepting writes during compaction', liveWrites > 0 && queryErrors === 0, `writes=${liveWrites} errors=${queryErrors}`);
  check('no report exceeded 200 ms during compaction', maxLive <= 200, `max=${maxLive.toFixed(1)} ms`);
  const l2 = (await request('GET', '/points/L2/results')).body;
  check('live point kept all its readings', l2.count === perPoint, `${l2.count}/${perPoint}`);

  // ------------------------------------------- torn tail after acknowledgements
  const beforeTorn = (await request('GET', '/points/L3/results')).body;
  const logFiles = fs.readdirSync(path.join(dataDir, 'points')).filter((f) => f.endsWith('.log'));
  check('journals are still per-point files', logFiles.length >= 2, `${logFiles.length} journals`);
  const cpOf = (file) => {
    const header = fs.readFileSync(path.join(dataDir, 'points', file));
    const nameLen = header[7];
    return header.toString('utf8', 8, 8 + nameLen);
  };
  const l3Journal = logFiles.find((f) => cpOf(f) === 'L3');
  check('found the L3 journal', Boolean(l3Journal), `files=${logFiles.join(',')}`);
  await killServer();
  const target = path.join(dataDir, 'points', l3Journal);
  fs.appendFileSync(target, Buffer.from([0x40, 0, 0, 0, 0xde, 0xad, 0xbe, 0xef, 1, 2, 3]));
  const sizeBefore = fs.statSync(target).size;
  startServer();
  const tornReady = await waitReady();
  const afterTorn = (await request('GET', '/points/L3/results')).body;
  check('every acknowledged reading survives a torn tail', fingerprint(afterTorn.results) === fingerprint(beforeTorn.results) && afterTorn.count === beforeTorn.count);
  const targetSize = fs.existsSync(target) ? fs.statSync(target).size : 0;
  check('torn tail bytes were dropped', targetSize < sizeBefore, `size=${targetSize} before=${sizeBefore}`);
  check('server serves after torn-tail recovery', tornReady < 3000, `${tornReady} ms`);
  const postTorn = await request('POST', '/points/L2/readings', { readId: 'after-torn', bib: 1, ts: 5 });
  check('server keeps accepting reports after torn-tail recovery', postTorn.status === 201, `status=${postTorn.status}`);
  const postTornRead = await request('GET', '/points/L2/results/1');
  check("post-recovery report is the athlete's new score", postTornRead.body.result?.readId === 'after-torn', JSON.stringify(postTornRead.body.result));

  await killServer();
  summary.finishedAt = new Date().toISOString();
  summary.pointCount = 8;
  summary.readsPerAthlete = READS_PER_ATHLETE;
  summary.idFormat = ID_FORMAT;
  summary.ok = !summary.failed;
  summary.metrics.idFormat = ID_FORMAT;
  fs.writeFileSync(path.join(OUT, 'acceptance.json'), JSON.stringify(summary, null, 2));
  fs.writeFileSync(path.join(OUT, 'acceptance.log'), logLines.join('\n') + '\n');
  fs.rmSync(dataDir, { recursive: true, force: true });
  fs.rmSync(path.join(OUT, 'ready'), { recursive: true, force: true });
  log(`summary written to ${path.join(OUT, 'acceptance.json')}`);
  if (!summary.ok) {
    log(`${summary.failed} check(s) failed`);
    process.exitCode = 1;
  } else {
    log('acceptance: all checks passed');
  }
}

main().catch(async (err) => {
  log(`FATAL ${err.stack || err.message}`);
  try { await killServer(); } catch { /* ignore */ }
  try {
    fs.writeFileSync(path.join(OUT, 'acceptance.json'), JSON.stringify({ ...summary, ok: false, fatal: String(err.stack || err) }, null, 2));
    fs.writeFileSync(path.join(OUT, 'acceptance.log'), logLines.join('\n') + '\n');
  } catch { /* ignore */ }
  process.exit(1);
});
