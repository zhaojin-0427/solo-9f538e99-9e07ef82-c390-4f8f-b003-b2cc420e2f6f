'use strict';
// Segment journals: one append-only, checksummed file per timing point.
//
// File layout:
//   "TCSEG1\n" | varint(len) | checkpoint name
//   then repeated [u32 len][u32 crc32][body]
//
// Keeping one file per point means compacting a sealed point never touches
// the journals of points that are still live: sealing a point and compacting
// it costs the other points nothing (no global lock, no rewrite, no fsync
// storm).
//
// Writes are group-committed: every caller's promise resolves only after an
// fsync covering its record, so an acknowledged reading survives SIGKILL.

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const zlib = require('node:zlib');
const { frame, readU32 } = require('./codec');

const SEG_MAGIC = Buffer.from('TCSEG1\n');

function varint(n) {
  const out = [];
  let v = Math.max(0, Math.floor(n));
  while (v >= 0x80) { out.push((v & 0x7f) | 0x80); v = Math.floor(v / 128); }
  out.push(v);
  return Buffer.from(out);
}

function segmentPath(dir, cp) {
  const crypto = require('node:crypto');
  const h = crypto.createHash('sha1').update(cp, 'utf8').digest('hex').slice(0, 20);
  return path.join(dir, `seg-${h}.log`);
}

class SegmentJournal {
  constructor(file, cp) {
    this.file = file;
    this.cp = cp;
    this.queue = [];
    this.flushing = false;
    this.closed = false;
    fs.mkdirSync(path.dirname(file), { recursive: true });
    const exists = fs.existsSync(file);
    this.fd = fs.openSync(file, 'a+');
    this.handle = { fd: this.fd, write: (buf, off, len) => new Promise((resolve, reject) => {
      fs.write(this.fd, buf, off, len, null, (err, bytesWritten) => (err ? reject(err) : resolve({ bytesWritten })));
    }), sync: () => new Promise((resolve, reject) => fs.fsync(this.fd, (err) => (err ? reject(err) : resolve()))) };
    if (!exists || fs.fstatSync(this.fd).size === 0) {
      const name = Buffer.from(cp, 'utf8');
      fs.writeSync(this.fd, Buffer.concat([SEG_MAGIC, varint(name.length), name]));
      fs.fsyncSync(this.fd);
      // The new directory entry itself must be durable before any report is
      // acknowledged, otherwise a crash could leave an acked record in a file
      // that never made it into the directory.
      try {
        const dfd = fs.openSync(path.dirname(file), 'r');
        try { fs.fsyncSync(dfd); } finally { fs.closeSync(dfd); }
      } catch { /* directory fsync unsupported */ }
    }
  }

  append(body) {
    if (this.closed) return Promise.reject(new Error('journal closed'));
    const data = frame(body);
    const item = { data };
    item.promise = new Promise((resolve, reject) => { item.resolve = resolve; item.reject = reject; });
    this.queue.push(item);
    if (!this.flushing) {
      this.flushing = true;
      setImmediate(() => this._flush());
    }
    return item.promise;
  }

  async _flush() {
    const batch = this.queue;
    this.queue = [];
    if (batch.length === 0) { this.flushing = false; return; }
    const buf = Buffer.concat(batch.map((b) => b.data));
    try {
      let off = 0;
      while (off < buf.length) {
        const { bytesWritten } = await this.handle.write(buf, off, buf.length - off);
        off += bytesWritten;
      }
      await this.handle.sync();
      for (const it of batch) it.resolve();
    } catch (err) {
      for (const it of batch) it.reject(err);
    }
    this.flushing = false;
    if (this.queue.length) { this.flushing = true; setImmediate(() => this._flush()); }
  }

  idle() {
    return new Promise((resolve) => {
      const check = () => (this.queue.length === 0 && !this.flushing ? resolve() : setTimeout(check, 2));
      check();
    });
  }

  async close() {
    if (this.closed) return;
    this.closed = true;
    await this.idle().catch(() => {});
    try { fs.fsyncSync(this.fd); } catch { /* ignore */ }
    try { fs.closeSync(this.fd); } catch { /* ignore */ }
  }
}

// Returns { cp, records, goodEnd, bad } for one segment file.
function readSegment(file) {
  const buf = fs.readFileSync(file);
  if (buf.length < SEG_MAGIC.length || !buf.subarray(0, SEG_MAGIC.length).equals(SEG_MAGIC)) {
    return { cp: null, records: [], goodEnd: 0, bad: true };
  }
  let off = SEG_MAGIC.length;
  let n = 0, mul = 1, b;
  do {
    if (off >= buf.length) return { cp: null, records: [], goodEnd: 0, bad: true };
    b = buf[off++]; n += (b & 0x7f) * mul; mul *= 128;
  } while (b & 0x80);
  if (off + n > buf.length) return { cp: null, records: [], goodEnd: 0, bad: true };
  const cp = buf.toString('utf8', off, off + n);
  off += n;
  const records = [];
  while (off + 8 <= buf.length) {
    const len = readU32(buf, off);
    const crc = readU32(buf, off + 4);
    if (len > 16 * 1024 * 1024) break;
    if (off + 8 + len > buf.length) break;
    const body = buf.subarray(off + 8, off + 8 + len);
    if (zlib.crc32(body) !== crc) break;
    records.push(body);
    off += 8 + len;
  }
  return { cp, records, goodEnd: off, bad: false };
}

function truncateFile(file, goodEnd) {
  try {
    const fd = fs.openSync(file, 'r+');
    fs.ftruncateSync(fd, goodEnd);
    fs.fsyncSync(fd);
    fs.closeSync(fd);
  } catch { /* best effort */ }
}

module.exports = { SegmentJournal, readSegment, truncateFile, segmentPath, SEG_MAGIC };
