'use strict';
// Compacted checkpoint ("base") file for one sealed timing point.
//
// On disk:
//   "TCBASE2\n"
//   frame(header JSON)          one section description per file
//   frame(brotli(payload))      winners, encoded in the chosen layout
//
// Only the winning (earliest, non-voided) reading of every athlete is kept.
// Once a point is sealed neither new reports nor voids are accepted, so
// losing readings and void flags can never affect an answer again. That is
// what lets 5 points x 20k athletes fit comfortably under 4 MiB.
//
// A section is stored in the smaller of:
//   layout 0: ordered by bib   -> zigzag bib delta, ts offset, raw id
//   layout 1: ordered by id    -> front-coded id bytes, bib delta, ts offset
// Hex-shaped ids (UUIDs, bare hex) are packed as bytes rather than text.

const zlib = require('node:zlib');
const { frame, Writer, readU32 } = require('./codec');

const MAGIC = Buffer.from('TCBASE2\n');

function uv(n, out) {
  n = Math.max(0, Math.floor(n));
  while (n >= 0x80) { out.push((n & 0x7f) | 0x80); n = Math.floor(n / 128); }
  out.push(n);
}
function zz(n, out) { n = Math.floor(n); uv(n < 0 ? -n * 2 - 1 : n * 2, out); }

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// Pack ids losslessly where a compact byte form exists:
//   mode 2: canonical lowercase UUID -> 16 bytes
//   mode 1: bare lowercase hex (even length) -> raw bytes
//   mode 0: anything else -> UTF-8 text
// Uppercase or mixed-case hex stays textual so ids read back byte-identical.
function idBytes(id) {
  const s = String(id);
  if (UUID_RE.test(s)) return { mode: 2, buf: Buffer.from(s.replace(/-/g, ''), 'hex') };
  if (s.length >= 8 && s.length % 2 === 0 && /^[0-9a-f]+$/.test(s)) return { mode: 1, buf: Buffer.from(s, 'hex') };
  return { mode: 0, buf: Buffer.from(s, 'utf8') };
}
function idFromBytes(mode, bytes) {
  if (mode === 2) {
    const h = bytes.toString('hex');
    return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
  }
  if (mode === 1) return bytes.toString('hex');
  return bytes.toString('utf8');
}

async function encodeLayout0(entries, t0) {
  const sorted = entries.slice().sort((a, b) => a.bib - b.bib || a.ts - b.ts);
  const out = [];
  let pb = 0, n = 0;
  for (const e of sorted) {
    zz(e.bib - pb, out); pb = e.bib;
    uv(e.ts - t0, out);
    const { mode, buf } = idBytes(e.id);
    out.push(mode);
    uv(buf.length, out);
    for (let i = 0; i < buf.length; i++) out.push(buf[i]);
    if ((++n & 8191) === 0) await new Promise((r) => setImmediate(r));
  }
  return Buffer.from(out);
}

async function encodeLayout1(entries, t0) {
  const sorted = entries.map((e) => ({ e, ...idBytes(e.id) }))
    .sort((x, y) => Buffer.compare(x.buf, y.buf) || x.e.bib - y.e.bib);
  const out = [];
  let pb = 0, n = 0;
  let prev = Buffer.alloc(0);
  for (const { e, mode, buf } of sorted) {
    // Front coding is a byte-prefix trick; the mode byte travels separately.
    let p = 0;
    const max = Math.min(prev.length, buf.length, 255);
    while (p < max && prev[p] === buf[p]) p++;
    out.push(p);
    uv(buf.length - p, out);
    for (let i = p; i < buf.length; i++) out.push(buf[i]);
    prev = buf;
    out.push(mode);
    zz(e.bib - pb, out); pb = e.bib;
    uv(e.ts - t0, out);
    if ((++n & 8191) === 0) await new Promise((r) => setImmediate(r));
  }
  return Buffer.from(out);
}

function decodeSection(payload, h) {
  const entries = [];
  const b = payload;
  let o = 0;
  const u8 = () => { if (o >= b.length) throw new RangeError('eof'); return b[o++]; };
  const uvar = () => {
    let v = 0, m = 1, c;
    do { if (o >= b.length) throw new RangeError('eof'); c = b[o++]; v += (c & 0x7f) * m; m *= 128; } while (c & 0x80);
    return v;
  };
  const zzv = () => { const v = uvar(); return v % 2 === 0 ? v / 2 : -(v + 1) / 2; };
  const take = (n) => { if (o + n > b.length) throw new RangeError('eof'); const s = b.subarray(o, o + n); o += n; return s; };
  let bib = 0;
  if (h.layout === 1) {
    let prev = Buffer.alloc(0);
    for (let i = 0; i < h.count; i++) {
      const p = u8();
      const n = uvar();
      const bytes = Buffer.concat([prev.subarray(0, p), take(n)]);
      prev = bytes;
      const mode = u8();
      bib += zzv();
      entries.push({ id: idFromBytes(mode, bytes), bib, ts: h.t0 + uvar() });
    }
  } else {
    for (let i = 0; i < h.count; i++) {
      bib += zzv();
      const ts = h.t0 + uvar();
      const mode = u8();
      const bytes = take(uvar());
      entries.push({ id: idFromBytes(mode, bytes), bib, ts });
    }
  }
  return entries;
}

async function compress(payload, quality) {
  return new Promise((resolve, reject) => {
    zlib.brotliCompress(payload, {
      params: { [zlib.constants.BROTLI_PARAM_QUALITY]: quality, [zlib.constants.BROTLI_PARAM_LGWIN]: 22 },
    }, (err, out) => (err ? reject(err) : resolve(out)));
  });
}

// entries: [{id, bib, ts}] winners of one point.
async function encodeBase(cp, entries, extra = {}, quality = 9) {
  const t0 = entries.length ? entries.reduce((m, e) => Math.min(m, e.ts), Infinity) : 0;
  // Sort work is chunked too; the two layouts are built sequentially so the
  // event loop keeps servicing reports from other points.
  // Build both layouts and keep whichever compresses smaller. Layout 0 keeps
  // times close together (sorted by bib), layout 1 keeps ids close together;
  // which wins depends on the id format the race actually uses.
  const l0 = await encodeLayout0(entries, t0);
  const l1 = await encodeLayout1(entries, t0);
  const c0 = await compress(l0, quality);
  const c1 = await compress(l1, quality);
  const use = c1.length < c0.length ? { layout: 1, buf: c1 } : { layout: 0, buf: c0 };
  const compressed = use.buf;
  const header = {
    v: 2,
    checkpoint: cp,
    sealed: true,
    layout: use.layout,
    t0,
    count: entries.length,
    payloadBytes: use.layout === 1 ? l1.length : l0.length,
    createdAt: new Date().toISOString(),
    ...extra,
  };
  const w = new Writer();
  w.bytes(MAGIC);
  w.bytes(frame(Buffer.from(JSON.stringify(header), 'utf8')));
  w.bytes(frame(compressed));
  return { buffer: w.buffer(), header };
}

function decodeBase(buf) {
  if (!buf.subarray(0, MAGIC.length).equals(MAGIC)) throw new Error('not a base file');
  let o = MAGIC.length;
  if (buf.length < o + 8) throw new Error('truncated base');
  const hlen = readU32(buf, o);
  o += 8;
  const header = JSON.parse(buf.toString('utf8', o, o + hlen));
  o += hlen;
  const dlen = readU32(buf, o);
  o += 8;
  const compressed = buf.subarray(o, o + dlen);
  if (compressed.length !== dlen) throw new Error('truncated base payload');
  const payload = zlib.brotliDecompressSync(compressed);
  return { header, entries: header.count ? decodeSection(payload, header) : [] };
}

module.exports = { MAGIC, encodeBase, decodeBase, idBytes, idFromBytes };
