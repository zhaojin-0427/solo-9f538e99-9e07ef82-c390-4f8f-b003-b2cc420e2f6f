'use strict';
// Fully in-memory timing point: dedupe, conflict detection, idempotent voids,
// earliest-live-reading selection, and lookup of the snapshot used for
// queries. Persistence lives in store.js, which wraps this with a journal.

const { MinHeap } = require('./heap');

class Conflict extends Error {
  constructor(message) { super(message); this.status = 409; this.code = 'conflict'; }
}
class NotFound extends Error {
  constructor(message) { super(message); this.status = 404; this.code = 'not_found'; }
}

class TimingPoint {
  constructor(cp) {
    this.cp = cp;
    this.sealed = false;
    this.byId = new Map(); // id -> {id,bib,ts,voided}
    this.heaps = new Map(); // bib -> MinHeap
    this.reportCount = 0; // doubles as the arrival sequence for equal ts
    this.base = null; // Map(bib -> winner) after compaction
    this.baseIds = null; // Set(readId) for O(1) lookup of retained winners
    this.baseHeader = null;
  }

  heap(bib) {
    let h = this.heaps.get(bib);
    if (!h) { h = new MinHeap(); this.heaps.set(bib, h); }
    return h;
  }

  winner(bib) {
    if (this.base) {
      const b = this.base.get(bib);
      if (b) return b;
    }
    const h = this.heaps.get(bib);
    return h ? h.peekLive() : null;
  }

  // Validate without mutating. Returns the existing record on an exact
  // duplicate, or null when the report is new.
  checkReport({ id, bib, ts }) {
    if (this.sealed) throw new Conflict(`timing point ${this.cp} is sealed`);
    const prior = this.byId.get(id);
    if (prior) {
      if (prior.bib === bib && prior.ts === ts) return prior;
      throw new Conflict(`read id ${id} was already recorded with different content`);
    }
    return null;
  }

  applyReport({ id, bib, ts }) {
    const prior = this.byId.get(id);
    if (prior) return prior;
    // seq orders equal timestamps by arrival; a late equal-ts report does not
    // displace the one already held.
    const rec = { id, bib, ts, voided: false, seq: this.reportCount++ };
    this.byId.set(id, rec);
    this.heap(bib).push(rec);
    return rec;
  }

  checkVoid(id) {
    if (this.sealed) throw new Conflict(`timing point ${this.cp} is sealed`);
    const rec = this.byId.get(id);
    if (!rec) throw new NotFound(`unknown read id ${id}`);
    return rec;
  }

  // Undo an optimistic in-memory report after a failed journal write.
  rollbackReport(id) {
    const rec = this.byId.get(id);
    if (!rec) return;
    rec.voided = true; // lazy removal from the heap
    this.byId.delete(id);
  }

  applyVoid(id) {
    const rec = this.byId.get(id);
    if (!rec) return false;
    if (!rec.voided) rec.voided = true;
    return true;
  }

  checkpoint() {
    // Copy of every athlete's current live winner, used by the compactor.
    const out = [];
    const bibs = new Set(this.heaps.keys());
    if (this.base) for (const b of this.base.keys()) bibs.add(b);
    for (const bib of bibs) {
      const w = this.winner(bib);
      if (w) out.push({ id: w.id, bib, ts: w.ts });
    }
    return out;
  }

  // Replace live state with a compacted snapshot. Only legal on a sealed
  // point: no report or void may arrive afterwards, so dropping losing
  // readings and void flags is observationally lossless.
  installBase(entries, header) {
    const m = new Map();
    for (const e of entries) m.set(e.bib, { id: e.id, bib: e.bib, ts: e.ts, voided: false });
    this.base = m;
    this.baseIds = new Set();
    for (const w of m.values()) this.baseIds.add(w.id);
    this.baseHeader = header;
    this.byId.clear();
    this.heaps.clear();
  }
}

module.exports = { TimingPoint, Conflict, NotFound };
