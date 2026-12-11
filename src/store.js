'use strict';
// Durable timing store.
//
// Directory layout under dataDir:
//   state.json                sealed set + base file names (atomic rename)
//   points/<hash>.log         segment journal for one timing point
//   points/<hash>.base        compacted snapshot of one sealed point
//   points/<hash>.tmp         in-progress compaction output (discarded on boot)
//
// Crash guarantees:
//   * every acknowledged report/void is fsynced before the HTTP reply
//   * a torn tail (partial frame, bad CRC, or a frame whose bytes never made
//     it) is truncated away on recovery
//   * compaction writes a temp file, fsyncs it, then atomically renames it
//     into place and records it in state.json; a crash before the rename
//     leaves the journal intact, a crash after it leaves the base intact
//
// Sealing is recorded in state.json *before* the seal reply, so a crash can
// never resurrect writes to a sealed point.

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const crypto = require('node:crypto');
const { Writer, Reader } = require('./codec');
const { SegmentJournal, readSegment, truncateFile, segmentPath } = require('./segment');
const { encodeBase, decodeBase } = require('./snapshot');
const { TimingPoint, Conflict, NotFound } = require('./point');

const REC_REPORT = 1;
const REC_VOID = 2;
const REC_SEAL = 3;

function encodeReport({ id, bib, ts }) {
  const w = new Writer();
  w.u8(REC_REPORT).str(id).u32(bib).varint(ts);
  return w.buffer();
}
function encodeVoid(id) {
  const w = new Writer();
  w.u8(REC_VOID).str(id);
  return w.buffer();
}
function encodeSealed() {
  const w = new Writer();
  w.u8(REC_SEAL);
  return w.buffer();
}

function decodeRecord(body) {
  const r = new Reader(body);
  const type = r.u8();
  if (type === REC_REPORT) return { type, id: r.str(), bib: r.u32(), ts: r.varint() };
  if (type === REC_VOID) return { type, id: r.str() };
  if (type === REC_SEAL) return { type };
  return { type: 0 };
}

function hashName(cp) {
  return crypto.createHash('sha1').update(String(cp), 'utf8').digest('hex').slice(0, 20);
}

function fmtPoint(s) { return JSON.stringify(String(s)); }

class Store {
  constructor(dataDir, log = () => {}) {
    this.dir = dataDir;
    this.pointsDir = path.join(dataDir, 'points');
    this.log = log;
    this.points = new Map(); // canonical cp string -> TimingPoint
    this.state = { sealed: [], bases: {} }; // cp -> base filename
    this.journals = new Map(); // cp -> SegmentJournal
    this.compactions = new Map();
    // A receipt number identifies one reading of the race: (point, bib, ts).
    // The index outlives compaction, so a receipt is still recognised after
    // its point has been sealed and compacted.
    this.idIndex = new Map(); // id -> {cp, bib, ts}
    this.ready = false;
  }

  _ensure(cp) {
    const key = fmtPoint(cp);
    let p = this.points.get(key);
    if (!p) {
      p = new TimingPoint(cp);
      p.key = key;
      p.file = segmentPath(this.pointsDir, key);
      this.points.set(key, p);
    }
    return p;
  }

  // ---------------------------------------------------------------- recover
  async open() {
    await fsp.mkdir(this.pointsDir, { recursive: true });
    await this._loadState();
    const files = await fsp.readdir(this.pointsDir);
    const logs = files.filter((f) => f.endsWith('.log'));
    const bases = files.filter((f) => f.endsWith('.base'));
    const tmps = files.filter((f) => f.endsWith('.tmp'));

    // Leftover compaction output is never authoritative: either the rename
    // completed (base present) or the journal still holds every reading.
    for (const f of tmps) await fsp.rm(path.join(this.pointsDir, f), { force: true });

    // Load every base, whether or not state.json names it. A base is only
    // ever written for a sealed point, so adopting an orphan (crash between
    // rename and state save) is safe and keeps the volume small.
    const cpBases = new Map();
    for (const f of bases) {
      const full = path.join(this.pointsDir, f);
      try {
        const buf = await fsp.readFile(full);
        const { header, entries } = decodeBase(buf);
        const cp = typeof header.checkpoint === 'string' ? header.checkpoint : this._cpFromStateForBase(f);
        if (cp === null || cp === undefined) throw new Error('base file is not named by state.json');
        cpBases.set(cp, { file: full, name: f, header, entries, bytes: buf.length });
      } catch (err) {
        this.log(`recovery: unreadable base ${f}: ${err.message}; leaving it in place`);
      }
    }

    let replayed = 0;
    for (const f of logs) {
      const full = path.join(this.pointsDir, f);
      const seg = readSegment(full);
      if (seg.bad) { this.log(`recovery: unreadable journal ${f}; leaving it in place`); continue; }
      const size = (await fsp.stat(full)).size;
      if (seg.goodEnd < size) {
        truncateFile(full, seg.goodEnd);
        this.log(`recovery: truncated ${size - seg.goodEnd} bytes of torn tail in ${f}`);
      }
      if (cpBases.has(seg.cp)) {
        // The checkpoint supersedes this journal; dropping it reclaims space.
        await fsp.rm(full, { force: true });
        continue;
      }
      const p = this._ensure(seg.cp);
      p.file = full;
      for (const body of seg.records) {
        let rec;
        try { rec = decodeRecord(body); } catch { continue; }
        if (rec.type === REC_REPORT) {
          if (!p.byId.has(rec.id)) {
            p.applyReport(rec);
            this.idIndex.set(rec.id, { cp: p.cp, bib: rec.bib, ts: rec.ts });
          }
          replayed++;
        }
        else if (rec.type === REC_VOID) { p.applyVoid(rec.id); replayed++; }
        else if (rec.type === REC_SEAL) { p.sealed = true; }
      }
    }

    for (const [cp, b] of cpBases) {
      const p = this._ensure(cp);
      p.installBase(b.entries, b.header);
      for (const e of b.entries) {
        if (!this.idIndex.has(e.id)) this.idIndex.set(e.id, { cp: p.cp, bib: e.bib, ts: e.ts });
      }
      p.sealed = true;
      p.baseFile = b.file;
      p.baseBytes = b.bytes;
      p.file = segmentPath(this.pointsDir, p.key);
      if (this.state.bases[p.cp] !== b.name) {
        this.state.bases[p.cp] = b.name;
        this._stateDirty = true;
      }
    }
    for (const cp of this.state.sealed) {
      const p = this._ensure(cp);
      p.sealed = true;
    }
    for (const p of this.points.values()) {
      if (!p.sealed) this._journalFor(p);
    }
    if (this._stateDirty) { this._stateDirty = false; await this._saveState(); }
    this.ready = true;
    this.log(`recovery: ${this.points.size} timing points, ${replayed} records replayed, ${cpBases.size} compacted`);
    return this;
  }

  _cpFromStateForBase(name) {
    for (const [cp, file] of Object.entries(this.state.bases)) {
      if (file === name) return cp;
    }
    return null;
  }

  async _loadState() {
    const file = path.join(this.dir, 'state.json');
    try {
      const raw = await fsp.readFile(file, 'utf8');
      const s = JSON.parse(raw);
      this.state = { sealed: Array.isArray(s.sealed) ? s.sealed : [], bases: s.bases || {} };
    } catch (err) {
      if (err.code !== 'ENOENT') this.log(`recovery: state.json unreadable (${err.message}); rebuilding`);
      this.state = { sealed: [], bases: {} };
    }
  }

  // Serialized: two points can seal or compact at the same time, and both need
  // to update state.json. Chaining the writes keeps each snapshot complete and
  // avoids two renames racing over one temp file.
  _saveState() {
    const next = (this._saveChain || Promise.resolve()).then(() => this._writeState());
    this._saveChain = next.catch(() => {});
    return next;
  }

  async _writeState() {
    const file = path.join(this.dir, 'state.json');
    const tmp = `${file}.${process.pid}.tmp`;
    const fd = await fsp.open(tmp, 'w');
    try {
      await fd.writeFile(JSON.stringify(this.state));
      await fd.sync();
    } finally {
      await fd.close();
    }
    await fsp.rename(tmp, file);
    await this._fsyncDir(this.dir);
  }

  async _fsyncDir(dir) {
    let h;
    try { h = await fsp.open(dir, 'r'); await h.sync(); } catch { /* not supported everywhere */ } finally { if (h) await h.close(); }
  }

  _journalFor(p) {
    let j = this.journals.get(p.key);
    if (!j) {
      j = new SegmentJournal(p.file, p.cp);
      this.journals.set(p.key, j);
    }
    return j;
  }

  // ---------------------------------------------------------------- writes
  async report(cp, input) {
    const p = this._ensure(cp);
    const j = p.sealed ? null : this._journalFor(p);
    // Same-point duplicate (200) or same-point conflict (409); sealed 409 too.
    const prior = p.checkReport(input);
    if (prior) {
      const w = p.winner(prior.bib);
      return { status: 200, body: this._reportBody(p, prior, w, true) };
    }
    // A receipt number already spent is only acceptable when the
    // retransmission carries exactly the same reading: same point, athlete and
    // timestamp. Anything else under that number is a conflict.
    const seen = this.idIndex.get(input.id);
    if (seen) {
      if (seen.cp === p.cp && seen.bib === input.bib && seen.ts === input.ts) {
        return { status: 200, body: this._reportBody(p, { id: input.id, bib: input.bib, ts: input.ts }, p.winner(input.bib), true) };
      }
      throw new Conflict(`read id ${input.id} was already recorded with different content`);
    }
    p.applyReport(input);
    this.idIndex.set(input.id, { cp: p.cp, bib: input.bib, ts: input.ts });
    const rec = p.byId.get(input.id);
    try {
      await j.append(encodeReport(input));
    } catch (err) {
      p.rollbackReport(input.id);
      this.idIndex.delete(input.id);
      // A seal racing this report closes the journal underneath it; that is a
      // conflict, not a server fault.
      if (p.sealed) throw new Conflict(`timing point ${p.cp} is sealed`);
      throw err;
    }
    const w = p.winner(rec.bib);
    return { status: 201, body: this._reportBody(p, rec, w, false) };
  }

  _reportBody(p, rec, winner, dup) {
    return {
      ok: true,
      cp: p.cp,
      readId: rec.id,
      bib: rec.bib,
      ts: rec.ts,
      duplicate: dup,
      best: winner ? { readId: winner.id, ts: winner.ts } : null,
    };
  }

  async voidRead(cp, id) {
    const p = this._ensure(cp);
    const j = p.sealed ? null : this._journalFor(p);
    const rec = p.checkVoid(id);
    const already = rec.voided;
    if (!already) {
      p.applyVoid(id);
      try {
        await j.append(encodeVoid(id));
      } catch (err) {
        rec.voided = false;
        if (p.sealed) throw new Conflict(`timing point ${p.cp} is sealed`);
        throw err;
      }
    }
    const w = p.winner(rec.bib);
    return {
      status: 200,
      body: {
        ok: true, cp: p.cp, readId: rec.id, bib: rec.bib, voided: true, duplicate: already,
        best: w ? { readId: w.id, ts: w.ts } : null,
      },
    };
  }

  async seal(cp) {
    const p = this._ensure(cp);
    // Concurrent seals of the same point share the first one's result.
    if (p.sealPromise) return p.sealPromise;
    if (p.sealed) return { already: true, cp: p.cp };
    p.sealPromise = this._seal(p).finally(() => { p.sealPromise = null; });
    return p.sealPromise;
  }

  async _seal(p) {
    // Flip the in-memory flag synchronously: any report or void that starts
    // after this line gets its 409 without waiting for disk. Reports already
    // in flight queued their journal record before this point, so journal
    // order stays "reports..., seal".
    p.sealed = true;
    if (!this.state.sealed.includes(p.cp)) this.state.sealed.push(p.cp);
    try {
      // Persist the seal *before* acknowledging it. A crash right after this
      // point leaves the point sealed at startup, never half-open.
      await this._saveState();
      const j = this.journals.get(p.key);
      if (j) {
        await j.append(encodeSealed());
        await j.close();
        this.journals.delete(p.key);
      }
    } catch (err) {
      p.sealed = false;
      this.state.sealed = this.state.sealed.filter((x) => x !== p.cp);
      throw err;
    }
    return { already: false, cp: p.cp };
  }

  // ---------------------------------------------------------------- compact
  compact(cp) {
    const p = this._ensure(cp);
    if (!p.sealed) {
      const e = new Error(`timing point ${cp} must be sealed before compaction`);
      e.status = 409;
      throw e;
    }
    if (p.baseFile) return Promise.resolve({ already: true, cp: p.cp, bytes: p.baseBytes });
    if (this.compactions.has(p.key)) return this.compactions.get(p.key);
    const job = this._doCompact(p).finally(() => this.compactions.delete(p.key));
    this.compactions.set(p.key, job);
    return job;
  }

  async _doCompact(p) {
    const t0 = Date.now();
    const entries = p.checkpoint();
    // Encode with quality 9: for 20k winners per point this lands near 0.4 MiB
    // and keeps the event loop responsive for the other points.
    const { buffer, header } = await encodeBase(p.cp, entries);
    const baseName = `${hashName(p.key)}.base`;
    const tmp = path.join(this.pointsDir, `${hashName(p.key)}.tmp`);
    const dst = path.join(this.pointsDir, baseName);
    const fd = await fsp.open(tmp, 'w');
    try {
      await fd.writeFile(buffer);
      await fd.sync();
    } finally {
      await fd.close();
    }
    if (process.env.TIMING_TEST_CRASH === 'after-tmp') {
      // Fault injection for the mid-compaction crash test only.
      process.kill(process.pid, 'SIGKILL');
    }
    await fsp.rename(tmp, dst);
    // Make the rename durable before the journal is unlinked. If we crash
    // between the two, recovery finds both files, trusts the base (it holds
    // every winner), and drops the journal.
    await this._fsyncDir(this.pointsDir);
    this.state.bases[p.cp] = baseName;
    await this._saveState();
    p.installBase(header.count ? entries : [], header);
    p.baseFile = dst;
    p.baseBytes = buffer.length;
    const j = this.journals.get(p.key);
    if (j) { await j.close(); this.journals.delete(p.key); }
    await fsp.rm(p.file, { force: true });
    await this._fsyncDir(this.pointsDir);
    return { cp: p.cp, bytes: buffer.length, entries: header.count, ms: Date.now() - t0 };
  }

  listPoints() {
    return [...this.points.values()].map((p) => ({
      cp: p.cp,
      sealed: p.sealed,
      readings: p.base ? p.base.size : p.byId.size,
      compacted: Boolean(p.baseFile),
      bytes: p.baseFile ? p.baseBytes : undefined,
    }));
  }

  // ---------------------------------------------------------------- reads
  results(cp) {
    const p = this.points.get(fmtPoint(cp));
    if (!p) return { cp, results: [] };
    const rows = [];
    if (p.base) {
      for (const w of p.base.values()) rows.push({ bib: w.bib, readId: w.id, ts: w.ts });
    } else {
      for (const [bib, h] of p.heaps) {
        const w = h.peekLive();
        if (w) rows.push({ bib, readId: w.id, ts: w.ts });
      }
    }
    rows.sort((a, b) => a.bib - b.bib);
    return { cp: p.cp, sealed: p.sealed, count: rows.length, results: rows };
  }

  athlete(cp, bib) {
    const p = this.points.get(fmtPoint(cp));
    if (!p) return { cp, bib, result: null };
    const w = p.winner(bib);
    return {
      cp: p.cp,
      bib,
      sealed: p.sealed,
      result: w ? { readId: w.id, ts: w.ts } : null,
    };
  }

  reading(cp, id) {
    const p = this.points.get(fmtPoint(cp));
    if (!p) return { cp, readId: id, known: false };
    const rec = p.byId.get(id);
    if (rec) return { cp: p.cp, readId: id, known: true, retained: true, bib: rec.bib, ts: rec.ts, voided: rec.voided };
    // Compaction keeps only the winning reading of each athlete. The receipt is
    // still recognised (dedupe stays correct) but its payload may be gone.
    const seen = this.idIndex.get(id);
    if (seen && seen.cp === p.cp) {
      const retained = Boolean(p.baseIds && p.baseIds.has(id));
      return { cp: p.cp, readId: id, known: true, retained, bib: seen.bib, ts: seen.ts, voided: retained ? false : null, compacted: true };
    }
    return { cp: p.cp, readId: id, known: false, retained: false };
  }

  // Void without naming a receipt: the referee points at the athlete and the
  // current score (the earliest live read) is the misread to drop.
  async voidWinner(cp, bib) {
    const p = this._ensure(cp);
    if (p.sealed) throw new Conflict(`timing point ${p.cp} is sealed`);
    const w = p.winner(bib);
    if (!w) throw new NotFound(`athlete ${bib} has no reading at ${p.cp}`);
    return this.voidRead(cp, w.id);
  }

  // Every adjacent pair for one athlete, ordered by the winning reading time.
  // The point order is derived from the race itself (winner timestamps), so no
  // separate course configuration is needed.
  segments(bib) {
    const legs = [];
    for (const p of this.points.values()) {
      const w = p.winner(bib);
      if (w) legs.push({ cp: p.cp, readId: w.id, ts: w.ts });
    }
    legs.sort((a, b) => a.ts - b.ts || (a.cp < b.cp ? -1 : a.cp > b.cp ? 1 : 0));
    const segments = [];
    for (let i = 1; i < legs.length; i++) {
      segments.push({
        from: legs[i - 1].cp, to: legs[i].cp,
        fromReadId: legs[i - 1].readId, toReadId: legs[i].readId,
        fromTs: legs[i - 1].ts, toTs: legs[i].ts,
        ms: legs[i].ts - legs[i - 1].ts,
      });
    }
    return { bib, points: legs, segments };
  }

  // Segment time between two points: winner at `to` minus winner at `from`.
  segment(bib, from, to) {
    const a = this.athlete(from, bib);
    const b = this.athlete(to, bib);
    if (!a.result || !b.result) {
      return { bib, from, to, complete: false, fromResult: a.result, toResult: b.result, ms: null };
    }
    return {
      bib, from, to, complete: true,
      fromResult: a.result, toResult: b.result,
      ms: b.result.ts - a.result.ts,
    };
  }

  // Graceful shutdown: queue a seal-free flush of what is still pending. Requests that
  // were already answered are unaffected; queued-but-unanswered ones either
  // complete here or are retried by the client.
  async close() {
    const journals = [...this.journals.values()];
    this.journals.clear();
    await Promise.all(journals.map((j) => j.close().catch(() => {})));
  }
}

module.exports = { Store, encodeReport, encodeVoid, decodeRecord, REC_REPORT, REC_VOID };
