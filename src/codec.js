'use strict';
// Small binary helpers: length+crc framing and varints.

const zlib = require('node:zlib');

function u32(n, out, off = 0) { out[off] = n & 0xff; out[off + 1] = (n >>> 8) & 0xff; out[off + 2] = (n >>> 16) & 0xff; out[off + 3] = (n >>> 24) & 0xff; }
function readU32(buf, off) { return (buf[off] | (buf[off + 1] << 8) | (buf[off + 2] << 16) | (buf[off + 3] << 24)) >>> 0; }

class Writer {
  constructor() { this.chunks = []; this.len = 0; }
  bytes(b) { const c = Buffer.from(b); this.chunks.push(c); this.len += c.length; return this; }
  u8(n) { const b = Buffer.allocUnsafe(1); b[0] = n & 0xff; this.chunks.push(b); this.len += 1; return this; }
  u32(n) { const b = Buffer.allocUnsafe(4); u32(n, b); this.chunks.push(b); this.len += 4; return this; }
  varint(n) {
    const b = [];
    let v = Math.max(0, Math.floor(n));
    while (v >= 0x80) { b.push((v & 0x7f) | 0x80); v = Math.floor(v / 128); }
    b.push(v);
    return this.bytes(b);
  }
  str(s) { const b = Buffer.from(String(s), 'utf8'); this.varint(b.length); return this.bytes(b); }
  buffer() { return Buffer.concat(this.chunks, this.len); }
}

class Reader {
  constructor(buf, off = 0, end = buf.length) { this.buf = buf; this.off = off; this.end = end; }
  get eof() { return this.off >= this.end; }
  u8() { if (this.off + 1 > this.end) throw new RangeError('eof'); return this.buf[this.off++]; }
  u32() { if (this.off + 4 > this.end) throw new RangeError('eof'); const v = readU32(this.buf, this.off); this.off += 4; return v; }
  varint() {
    let v = 0, mul = 1, b;
    do { if (this.off >= this.end) throw new RangeError('eof'); b = this.buf[this.off++]; v += (b & 0x7f) * mul; mul *= 128; if (mul > 2 ** 53) throw new RangeError('varint too long'); } while (b & 0x80);
    return v;
  }
  str() { const n = this.varint(); if (this.off + n > this.end) throw new RangeError('eof'); const s = this.buf.toString('utf8', this.off, this.off + n); this.off += n; return s; }
  buffer() { const n = this.varint(); if (this.off + n > this.end) throw new RangeError('eof'); const s = this.buf.subarray(this.off, this.off + n); this.off += n; return s; }
}

// [u32 body length][u32 crc32][body]
function frame(payload) {
  const body = Buffer.from(payload);
  const head = Buffer.allocUnsafe(8);
  u32(body.length, head);
  u32(zlib.crc32(body) >>> 0, head, 4);
  return Buffer.concat([head, body]);
}

module.exports = { Writer, Reader, frame, readU32, u32 };
