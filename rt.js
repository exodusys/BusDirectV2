// Décodeur minimal GTFS-Realtime (TripUpdates) sans dépendance.

function reader(buf) {
  let p = 0;
  const varint = () => {
    let r = 0n, s = 0n, b;
    do { b = buf[p++]; r |= BigInt(b & 0x7f) << s; s += 7n; } while (b & 0x80);
    return r;
  };
  return {
    end: () => p >= buf.length,
    tag: () => { const t = Number(varint()); return [t >> 3, t & 7]; },
    int: () => { let v = varint(); if (v >= 1n << 63n) v -= 1n << 64n; return Number(v); },
    bytes: () => { const l = Number(varint()); const s = buf.subarray(p, p + l); p += l; return s; },
    skip: (w) => { if (w === 0) varint(); else if (w === 1) p += 8; else if (w === 2) { const l = Number(varint()); p += l; } else if (w === 5) p += 4; },
  };
}
const td = new TextDecoder();
const str = (b) => td.decode(b);

function msg(buf, fields) {
  const r = reader(buf), o = {};
  while (!r.end()) {
    const [f, w] = r.tag(), spec = fields[f];
    if (!spec) { r.skip(w); continue; }
    const [name, type, rep] = spec;
    const val = type === 'int' ? r.int() : type === 'str' ? str(r.bytes()) : msg(r.bytes(), type);
    if (rep) (o[name] ||= []).push(val); else o[name] = val;
  }
  return o;
}

const EVENT = { 1: ['delay', 'int'], 2: ['time', 'int'] };
const STU = { 1: ['seq', 'int'], 2: ['arr', EVENT], 3: ['dep', EVENT], 4: ['stopId', 'str'], 5: ['rel', 'int'] };
const TRIP = { 1: ['tripId', 'str'], 3: ['startDate', 'str'], 4: ['rel', 'int'] };
const TU = { 1: ['trip', TRIP], 2: ['stu', STU, true], 5: ['delay', 'int'] };
const ENTITY = { 3: ['tu', TU] };
const FEED = { 2: ['entity', ENTITY, true] };

// Renvoie { tripId: { cancelled, delay, stu:[...] } }
export function decodeTripUpdates(buf) {
  const out = {};
  for (const e of msg(buf, FEED).entity || []) {
    const tu = e.tu; if (!tu || !tu.trip || !tu.trip.tripId) continue;
    out[tu.trip.tripId] = { cancelled: tu.trip.rel === 3, delay: tu.delay, stu: (tu.stu || []).sort((a, b) => (a.seq || 0) - (b.seq || 0)) };
  }
  return out;
}
