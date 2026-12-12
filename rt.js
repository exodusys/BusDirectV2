// Décodeur minimal GTFS-Realtime (TripUpdates) sans dépendance.

function reader(buf) {
  let p = 0;
  // Entiers lus en Number (rapide) ; BigInt seulement pour les valeurs négatives sur 10 octets (avance)
  const varint = () => {
    let r = 0, m = 1, b;
    do { b = buf[p++]; r += (b & 0x7f) * m; m *= 128; } while (b & 0x80);
    return r;
  };
  return {
    end: () => p >= buf.length,
    tag: () => { const t = varint(); return [t >>> 3, t & 7]; },
    int: () => { const p0 = p, v = varint(); if (v < 2 ** 53) return v;
      p = p0; let r = 0n, sh = 0n, b; do { b = buf[p++]; r |= BigInt(b & 0x7f) << sh; sh += 7n; } while (b & 0x80);
      if (r >= 1n << 63n) r -= 1n << 64n; return Number(r); }, // avance / retard négatif (int64)
    bytes: () => { const l = varint(); const s = buf.subarray(p, p + l); p += l; return s; },
    skip: (w) => { if (w === 0) varint(); else if (w === 1) p += 8; else if (w === 2) { const l = varint(); p += l; } else if (w === 5) p += 4; },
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
  // décodage entité par entité (avant : tout le flux décodé d'un coup puis recopié → deux fois la mémoire sur le téléphone)
  const out = {}, r = reader(buf);
  while (!r.end()) {
    const [f, w] = r.tag(); if (f !== 2 || w !== 2) { r.skip(w); continue; }
    const e = msg(r.bytes(), ENTITY), tu = e.tu; if (!tu || !tu.trip || !tu.trip.tripId) continue;
    out[tu.trip.tripId] = { cancelled: tu.trip.rel === 3, delay: tu.delay, stu: (tu.stu || []).sort((a, b) => (a.seq || 0) - (b.seq || 0)) };
  }
  return out;
}

// Téléphone : index des courses du flux (identifiant → position dans le fichier) ; une course n'est décodée que si on la demande
const ENTITY_ID = { 3: ['tu', { 1: ['trip', TRIP] }] };
export function indexTripUpdates(buf) {
  const pos = new Map(), r = reader(buf), done = new Map();
  while (!r.end()) { const [f, w] = r.tag(); if (f !== 2 || w !== 2) { r.skip(w); continue; }
    const b = r.bytes(), e = msg(b, ENTITY_ID), id = e.tu && e.tu.trip && e.tu.trip.tripId; if (id) pos.set(id, b); }
  let byH = null; const hid = (k) => { if (!byH) { byH = new Map(); for (const id of pos.keys()) { const v = tripHash(id); byH.set(String(v % 1099511627776), id); byH.set(String(v), id); } } return byH.get(k); };
  return { size: pos.size, has: (id) => pos.has(String(id).startsWith('#') ? hid(String(id).slice(1)) : id), get(id) { if (String(id).startsWith('#')) { id = hid(String(id).slice(1)); if (!id) return undefined; } if (done.has(id)) return done.get(id); const b = pos.get(id); if (!b) return undefined;
    const tu = msg(b, ENTITY).tu, v = tu ? { cancelled: tu.trip.rel === 3, delay: tu.delay, stu: (tu.stu || []).sort((a, c) => (a.seq || 0) - (c.seq || 0)) } : undefined;
    done.set(id, v); if (done.size > 500) done.delete(done.keys().next().value); return v; } };
}
// Numéro court d'une course (53 bits) : remplace l'identifiant texte dans le moteur du téléphone (moins de mémoire)
export const tripHash = (s) => { let h1 = 0xdeadbeef, h2 = 0x41c6ce57; for (let i = 0; i < s.length; i++) { const c = s.charCodeAt(i); h1 = Math.imul(h1 ^ c, 2654435761); h2 = Math.imul(h2 ^ c, 1597334677); } h1 = Math.imul(h1 ^ (h1 >>> 16), 2246822507) ^ Math.imul(h2 ^ (h2 >>> 13), 3266489909); h2 = Math.imul(h2 ^ (h2 >>> 16), 2246822507) ^ Math.imul(h1 ^ (h1 >>> 13), 3266489909); return 4294967296 * (2097151 & h2) + (h1 >>> 0); };
