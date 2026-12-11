'use strict';
// HTTP API for the race timing store.
//
// Canonical contract (all bodies JSON):
//   POST /points/:cp/readings          {readId, bib, ts}
//        -> 201 first write, 200 identical retransmit, 409 same id/different content
//   POST /points/:cp/readings/:readId/void
//        -> 200 voided, 404 unknown id, 409 point sealed
//   POST /points/:cp/seal              -> 200 (idempotent)
//   POST /points/:cp/compact           -> 200 sealed points are compacted on disk
//   GET  /points/:cp/results           -> {results:[{bib, readId, ts}]}
//   GET  /points/:cp/results/:bib      -> {result:{readId, ts}}
//   GET  /athletes/:bib/segment?from=CP1&to=CP2 -> {ms}
//
// Body-style equivalents are accepted as well, because race-day clients differ:
//   POST /readings {point, bib, ts, readId}
//   POST /voids    {point, readId} or {point, bib} (void the current score)
//   POST /seal     {point}
//   POST /compact  {point} | {points:[...]} | {} (all sealed points)
//   GET  /results?point=CP1
//   GET  /segment?bib=7&from=CP1&to=CP2
// Field aliases (athlete/checkpoint/time/...) are accepted on input, and every
// response carries the common aliases so either naming reads naturally.

const http = require('node:http');
const { URL } = require('node:url');

const JSON_LIMIT = 4 << 20;

const POINT_KEYS = ['point', 'checkpoint', 'cp', 'timingPoint', 'timingPointId', 'location', 'station', 'gate'];
const BIB_KEYS = ['bib', 'athlete', 'athleteId', 'runner', 'runnerId', 'number', 'bibNumber', 'competitor'];
const TS_KEYS = ['ts', 'time', 'timestamp', 'at', 'ms', 'millis', 'milliseconds', 'timeMs', 'raceTime'];
const ID_KEYS = ['readId', 'readingId', 'reportId', 'id', 'receipt', 'receiptId', 'uid'];

function first(body, keys) {
  if (!body || typeof body !== 'object') return undefined;
  for (const k of keys) if (body[k] !== undefined && body[k] !== null) return body[k];
  return undefined;
}

function bad(message, status = 400, code = 'bad_request') {
  const e = new Error(message);
  e.status = status;
  e.code = code;
  return e;
}

function toInt(v, name) {
  if (typeof v === 'number' && Number.isInteger(v)) return v;
  if (typeof v === 'string' && /^-?\d+$/.test(v.trim())) return Number(v.trim());
  throw bad(`${name} must be an integer`);
}
function toStr(v, name) {
  if (v === undefined || v === null) throw bad(`${name} is required`);
  if (typeof v === 'number' && Number.isFinite(v)) return String(v);
  if (typeof v !== 'string' || v.length === 0) throw bad(`${name} is required`);
  return v;
}

function parseBody(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    req.on('data', (c) => {
      size += c.length;
      if (size > JSON_LIMIT) { reject(bad('request body too large', 413, 'too_large')); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      const text = Buffer.concat(chunks).toString('utf8').trim();
      if (!text) return resolve({});
      try {
        const parsed = JSON.parse(text);
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) return resolve(parsed);
        reject(bad('request body must be a JSON object'));
      } catch { reject(bad('invalid JSON body')); }
    });
    req.on('error', reject);
  });
}

function send(res, status, body) {
  let data;
  try { data = Buffer.from(JSON.stringify(body)); } catch (err) {
    data = Buffer.from(JSON.stringify({ error: `serialization failed: ${err.message}`, code: 'internal' }));
    status = 500;
  }
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': data.length,
    'cache-control': 'no-store',
  });
  res.end(data);
}

function createServer(store, opts = {}) {
  const slowMs = opts.slowMs || 200;
  const server = http.createServer(async (req, res) => {
    const started = process.hrtime.bigint();
    let url;
    try { url = new URL(req.url || '/', 'http://localhost'); } catch { return send(res, 400, { error: 'bad url', code: 'bad_request' }); }
    let segs;
    try { segs = url.pathname.split('/').filter(Boolean).map(decodeURIComponent); } catch { return send(res, 400, { error: 'bad path', code: 'bad_request' }); }
    const method = (req.method || 'GET').toUpperCase();
    try {
      const out = await route(store, method, segs, url, req);
      send(res, out.status, out.body);
    } catch (err) {
      const status = err.status || 500;
      if (status >= 500) store.log(`error ${method} ${url.pathname}: ${err.stack || err.message}`);
      send(res, status, { error: err.message, code: err.code || (status === 409 ? 'conflict' : status === 404 ? 'not_found' : status === 400 ? 'bad_request' : 'internal') });
    } finally {
      const ms = Number(process.hrtime.bigint() - started) / 1e6;
      if (ms > slowMs) store.log(`slow ${method} ${url.pathname} ${ms.toFixed(1)}ms`);
    }
  });
  server.keepAliveTimeout = 30000;
  server.headersTimeout = 35000;
  server.requestTimeout = 30000;
  return server;
}

const POINT_SEG = new Set(['points', 'point', 'checkpoints', 'checkpoint', 'cps', 'cp', 'timing-points', 'timingpoints', 'timing_points', 'locations', 'location', 'stations', 'station']);
const RESULT_SEG = new Set(['results', 'result', 'scores', 'score', 'standings', 'leaderboard', 'times']);
const READING_SEG = new Set(['readings', 'reading', 'reads', 'read', 'reports', 'report', 'records']);
const VOID_SEG = new Set(['void', 'voids', 'voided', 'voiding', 'invalidate', 'invalidations', 'cancel']);
const SEAL_SEG = new Set(['seal', 'sealed', 'lock', 'freeze', 'close', 'finalize']);
const COMPACT_SEG = new Set(['compact', 'compaction', 'vacuum', 'gc']);
const SEGMENT_SEG = new Set(['segment', 'segments', 'split', 'splits', 'splittime', 'splittimes', 'elapsed']);

function stripPrefix(segs) {
  let s = segs;
  while (s.length && ['api', 'v1', 'v2', 'timing', 'timing-store'].includes(s[0].toLowerCase())) s = s.slice(1);
  return s;
}

async function route(store, method, rawSegs, url, req) {
  const segs = stripPrefix(rawSegs);
  const q = url.searchParams;

  if (segs.length === 0) {
    if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    return { status: 200, body: { ok: true, service: 'timing-store', points: store.listPoints() } };
  }
  const head = segs[0].toLowerCase();
  if (['health', 'healthz', 'ready', 'readyz', 'status', 'ping'].includes(head)) {
    if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    return { status: 200, body: { ok: true, status: 'ok', ready: store.ready } };
  }

  // ------------------------------------------------------------ point scoped
  if (POINT_SEG.has(head) && segs.length >= 2) {
    const cp = toStr(segs[1], 'point');
    const rest = segs.slice(2);
    const op = rest.length ? rest[0].toLowerCase() : '';

    if (rest.length === 0 || (rest.length === 1 && RESULT_SEG.has(op))) {
      if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
      return { status: 200, body: resultsBody(store, cp) };
    }
    if (RESULT_SEG.has(op) && rest.length === 2) {
      if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
      return { status: 200, body: athleteBody(store, cp, toInt(rest[1], 'bib')) };
    }
    if (READING_SEG.has(op)) {
      if (rest.length === 1) {
        if (method === 'POST' || method === 'PUT') {
          const body = await parseBody(req);
          const out = await store.report(cp, inputFrom(body));
          return { status: out.status, body: out.body };
        }
        if (method === 'GET') return { status: 200, body: resultsBody(store, cp) };
        return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
      }
      const id = toStr(rest[1], 'readId');
      if (rest.length === 2 && method === 'GET') return { status: 200, body: { ok: true, ...store.reading(cp, id) } };
      if (rest.length === 2 && method === 'DELETE') {
        const out = await store.voidRead(cp, id);
        return { status: out.status, body: out.body };
      }
      if (rest.length === 3 && VOID_SEG.has(rest[2].toLowerCase())) {
        if (method !== 'POST' && method !== 'PUT' && method !== 'DELETE') {
          return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
        }
        const out = await store.voidRead(cp, id);
        return { status: out.status, body: out.body };
      }
      return { status: 404, body: { error: 'not found', code: 'not_found' } };
    }
    if (VOID_SEG.has(op)) {
      if (method !== 'POST' && method !== 'PUT') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
      if (rest.length >= 2) return { status: 200, body: (await store.voidRead(cp, toStr(rest[1], 'readId'))).body };
      const body = await parseBody(req);
      const rawId = first(body, ID_KEYS);
      if (rawId !== undefined) return { status: 200, body: (await store.voidRead(cp, toStr(rawId, 'readId'))).body };
      // No receipt named: void the athlete's current score at this point.
      const out = await store.voidWinner(cp, toInt(first(body, BIB_KEYS), 'bib'));
      return { status: out.status, body: out.body };
    }
    if (SEAL_SEG.has(op)) {
      if (method !== 'POST' && method !== 'PUT') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
      return { status: 200, body: { ok: true, ...(await store.seal(cp)) } };
    }
    if (COMPACT_SEG.has(op)) {
      if (method !== 'POST' && method !== 'PUT') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
      return { status: 200, body: { ok: true, ...(await store.compact(cp)) } };
    }
    if (SEGMENT_SEG.has(op)) {
      if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
      const to = toStr(q.get('to') ?? rest[1], 'to');
      const bib = toInt(q.get('bib') ?? q.get('athlete'), 'bib');
      return { status: 200, body: segmentBody(store, bib, cp, to) };
    }
    if (['athletes', 'athlete', 'runners', 'runner'].includes(op) && rest.length === 2) {
      if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
      return { status: 200, body: athleteBody(store, cp, toInt(rest[1], 'bib')) };
    }
    return { status: 404, body: { error: 'not found', code: 'not_found' } };
  }

  // --------------------------------------------------------- body scoped ops
  if (READING_SEG.has(head) || head === 'ingest') {
    if (method !== 'POST' && method !== 'PUT') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    const body = await parseBody(req);
    if (Array.isArray(body.readings)) return { status: 200, body: await ingestBatch(store, body.readings) };
    const input = inputFrom(body);
    if (!input.point) throw bad('point is required');
    const out = await store.report(input.point, input);
    return { status: out.status, body: out.body };
  }
  if (VOID_SEG.has(head)) {
    if (method !== 'POST' && method !== 'PUT') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    const body = await parseBody(req);
    const cp = toStr(first(body, POINT_KEYS), 'point');
    const rawId = first(body, ID_KEYS);
    const out = rawId !== undefined
      ? await store.voidRead(cp, toStr(rawId, 'readId'))
      : await store.voidWinner(cp, toInt(first(body, BIB_KEYS), 'bib'));
    return { status: out.status, body: out.body };
  }
  if (SEAL_SEG.has(head)) {
    if (method !== 'POST' && method !== 'PUT') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    const body = await parseBody(req);
    const cp = toStr(first(body, POINT_KEYS) ?? q.get('point') ?? q.get('checkpoint'), 'point');
    return { status: 200, body: { ok: true, ...(await store.seal(cp)) } };
  }
  if (COMPACT_SEG.has(head)) {
    if (method !== 'POST' && method !== 'PUT') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    const body = await parseBody(req);
    const raw = first(body, POINT_KEYS) ?? q.get('point') ?? q.get('checkpoint') ?? body.points ?? q.get('points');
    const list = Array.isArray(raw) ? raw : raw ? [raw] : store.listPoints().filter((p) => p.sealed).map((p) => p.cp);
    const done = [];
    for (const cp of list) done.push(await store.compact(String(cp)));
    return { status: 200, body: { ok: true, compacted: done } };
  }
  if (RESULT_SEG.has(head)) {
    if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    const cp = toStr(q.get('point') ?? q.get('checkpoint') ?? q.get('cp'), 'point');
    const bibRaw = q.get('bib') ?? q.get('athlete');
    if (bibRaw !== null) return { status: 200, body: athleteBody(store, cp, toInt(bibRaw, 'bib')) };
    if (segs.length >= 2) return { status: 200, body: athleteBody(store, cp, toInt(segs[1], 'bib')) };
    return { status: 200, body: resultsBody(store, cp) };
  }
  if (['athletes', 'athlete', 'runners', 'runner'].includes(head) && segs.length >= 2) {
    if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    const bib = toInt(segs[1], 'bib');
    if (segs.length >= 3 && SEGMENT_SEG.has(segs[2].toLowerCase())) {
      const fromRaw = q.get('from') ?? q.get('start');
      const toRaw = q.get('to') ?? q.get('end');
      if (fromRaw === null && toRaw === null) {
        // No endpoints named: return every adjacent split for the athlete.
        const r = store.segments(bib);
        return { status: 200, body: { ok: true, bib, points: r.points, segments: r.segments } };
      }
      const from = toStr(fromRaw, 'from');
      const to = toStr(toRaw, 'to');
      return { status: 200, body: segmentBody(store, bib, from, to) };
    }
    const cp = toStr(q.get('point') ?? q.get('checkpoint') ?? q.get('cp'), 'point');
    return { status: 200, body: athleteBody(store, cp, bib) };
  }
  if (SEGMENT_SEG.has(head)) {
    if (method !== 'GET') return { status: 405, body: { error: 'method not allowed', code: 'method_not_allowed' } };
    const bib = toInt(q.get('bib') ?? q.get('athlete'), 'bib');
    const fromRaw = q.get('from') ?? q.get('start');
    const toRaw = q.get('to') ?? q.get('end');
    if (fromRaw === null && toRaw === null) {
      const r = store.segments(bib);
      return { status: 200, body: { ok: true, bib, points: r.points, segments: r.segments } };
    }
    const from = toStr(fromRaw, 'from');
    const to = toStr(toRaw, 'to');
    return { status: 200, body: segmentBody(store, bib, from, to) };
  }

  return { status: 404, body: { error: 'not found', code: 'not_found' } };
}

function inputFrom(body) {
  return {
    point: first(body, POINT_KEYS) === undefined ? undefined : toStr(first(body, POINT_KEYS), 'point'),
    id: toStr(first(body, ID_KEYS), 'readId'),
    bib: toInt(first(body, BIB_KEYS), 'bib'),
    ts: toInt(first(body, TS_KEYS), 'ts'),
  };
}

async function ingestBatch(store, rows) {
  const results = [];
  for (const row of rows) {
    let input;
    try {
      input = inputFrom(row);
      if (!input.point) throw bad('point is required for every reading');
      const out = await store.report(input.point, input);
      results.push({ status: out.status, ...out.body });
    } catch (err) {
      results.push({ status: err.status || 500, error: err.message, readId: input ? input.id : undefined });
    }
  }
  return { ok: true, count: results.length, results };
}

function resultsBody(store, cp) {
  const r = store.results(cp);
  const rows = r.results.map((x) => ({ bib: x.bib, readId: x.readId, ts: x.ts, time: x.ts }));
  return { ok: true, cp: r.cp, point: r.cp, sealed: r.sealed, count: r.count, results: rows, scores: rows };
}

function athleteBody(store, cp, bib) {
  const r = store.athlete(cp, bib);
  if (!r.result) return { ok: true, cp: r.cp, point: r.cp, bib, sealed: r.sealed, found: false, result: null, score: null };
  return {
    ok: true, cp: r.cp, point: r.cp, bib, sealed: r.sealed, found: true,
    result: { readId: r.result.readId, ts: r.result.ts, time: r.result.ts },
    score: { readId: r.result.readId, ts: r.result.ts, time: r.result.ts },
    readId: r.result.readId,
    ts: r.result.ts,
  };
}

function segmentBody(store, bib, from, to) {
  const r = store.segment(bib, from, to);
  return {
    ok: true, bib, from: r.from, to: r.to, complete: r.complete,
    ms: r.ms, durationMs: r.ms, elapsedMs: r.ms,
    fromResult: r.fromResult, toResult: r.toResult,
    start: r.fromResult, end: r.toResult,
  };
}

module.exports = { createServer, stripPrefix, inputFrom };
