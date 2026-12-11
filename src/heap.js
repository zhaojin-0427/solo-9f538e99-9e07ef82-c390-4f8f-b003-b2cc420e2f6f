'use strict';
// Min-heap over reading records ordered by (ts, arrival). Voided records are
// marked lazily; peekLive() discards them so the earliest live reading is
// always on top.

class MinHeap {
  constructor() { this.a = []; }
  get size() { return this.a.length; }
  // Earliest timestamp wins; on a tie the reading that arrived first (lower
  // sequence number) stays ahead, so equal timestamps never flap.
  static less(x, y) {
    if (x.ts !== y.ts) return x.ts < y.ts;
    const xs = x.seq === undefined ? Infinity : x.seq;
    const ys = y.seq === undefined ? Infinity : y.seq;
    if (xs !== ys) return xs < ys;
    return x.id < y.id;
  }
  push(v) {
    const a = this.a;
    a.push(v);
    let i = a.length - 1;
    while (i > 0) {
      const p = (i - 1) >> 1;
      if (!MinHeap.less(a[i], a[p])) break;
      const t = a[i]; a[i] = a[p]; a[p] = t;
      i = p;
    }
    return this;
  }
  peekLive() {
    const a = this.a;
    while (a.length && a[0].voided) this._pop();
    return a.length ? a[0] : null;
  }
  popLive() {
    this.peekLive();
    return this._pop();
  }
  _pop() {
    const a = this.a;
    if (a.length === 0) return null;
    const top = a[0];
    const last = a.pop();
    if (a.length) {
      a[0] = last;
      let i = 0;
      for (;;) {
        const l = 2 * i + 1;
        const r = l + 1;
        let m = i;
        if (l < a.length && MinHeap.less(a[l], a[m])) m = l;
        if (r < a.length && MinHeap.less(a[r], a[m])) m = r;
        if (m === i) break;
        const t = a[i]; a[i] = a[m]; a[m] = t;
        i = m;
      }
    }
    return top;
  }
}

module.exports = { MinHeap };
