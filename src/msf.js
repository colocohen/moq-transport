/**
 * moqt/src/msf.js — the MSF catalog (draft-ietf-moq-msf-02, catalog
 * version "draft-02").
 *
 * The top-level catalog is a track named "catalog" whose objects are
 * JSON: object 0 of each group is a complete catalog, later objects of
 * the group are delta updates, all in Subgroup 0 (MSF § Catalog). It
 * tells a subscriber which tracks exist and how to decode them. A catalog
 * may list other catalogs (packaging "catalog"); followCatalogs() walks
 * them, refusing reference cycles.
 *
 * Parts:
 *   pure        parseCatalogObject / buildCatalog / buildDelta /
 *               applyDelta / validateCatalog / locTrack, names and
 *               namespaces (§ Track namespace, § Mapping catalog strings
 *               to MOQT byte values), variable substitution, MSF URLs,
 *               packagingMetadata, switch points
 *   CatalogPublisher   a TrackPublisher: set() a complete catalog,
 *                      update() with delta operations; fills joiners
 *   CatalogSubscriber  Track objects → the current catalog, in order,
 *                      gzip handled (bounded)
 *   followCatalogs     a catalog and the catalogs it references
 *
 * What is invalid and what is a warning. § 13.1: "A catalog that violates
 * those constraints ... MUST be treated as invalid." So every constraint
 * the draft states as a requirement — a MUST / MUST NOT, a required field
 * (§ 5.2.4.1 and the stricter field definitions it defers to), a field's
 * JSON type, an allowed value, a pairing rule (targetLatency / buffers,
 * the group-wide fields), a forbidden transition (isLive false → true,
 * isComplete removed) — rejects the catalog object: the subscriber keeps
 * the state it had ('error'). Only what the draft says SHOULD, or what
 * cannot be shown to break a MUST from the catalog alone, is a 'warning'
 * and the catalog is used. Building is strict: nothing with either is
 * sent.
 *
 * Extensions (timelines, events, logs, metrics) build on this: unknown
 * fields pass through untouched (a parser MUST ignore fields it does not
 * understand), and their tracks reuse TrackPublisher / gzip the same way.
 */

import EventEmitter from './events.js';
import { TrackPublisher } from './publisher.js';
import { Reorderer } from './reorder.js';
import { PROPERTY, getProperty, parseMoqtUri, parseRenderedName, renderTrackName, normU64 } from './wire.js';
import { LocPublisher, restartGroups } from './loc.js';

// Lookups keyed by catalog strings: own keys only ("constructor",
// "__proto__", "toString" are strings a catalog may hold).
function has(o, k) { return typeof k === 'string' && Object.prototype.hasOwnProperty.call(o, k); }
// o[k] = v that stays an own property even for k "__proto__".
function put(o, k, v) { Object.defineProperty(o, k, { value: v, writable: true, enumerable: true, configurable: true }); }

export var MSF_VERSION = 'draft-02';
// § MSF version: "A subscriber MUST NOT attempt to parse a catalog version
// which it does not understand." draft-01 catalogs read namespaces, track
// identity and delta rules differently, so only draft-02 is understood.
var KNOWN_VERSIONS = { 'draft-02': true };

// draft-ietf-moq-c4m § CAT Token Type: the MOQT Auth Token Type of a CAT
// (the MSF URL's `cat` parameter, an authInfo "cat" value: its Base64).
export var CAT_TOKEN_TYPE = 0x01;

export var CATALOG_TRACK = 'catalog';

// § MSF Properties (application-specific range, no IANA action)
export var MSF_PROPERTY = { COMPRESSION: 0x78, EVENT_TIMELINE_HEADER: 0x7B };
export var MSF_COMPRESSION = { NONE: 0, GZIP: 1 };

export var PACKAGING = {
  LOC: 'loc', MEDIA_TIMELINE: 'mediatimeline', EVENT_TIMELINE: 'eventtimeline',
  MOQLOG: 'moqlog', MOQMETRICS: 'moqmetrics', CATALOG: 'catalog',
};

// § Track role (Table 7). Custom roles are allowed.
export var ROLE = {
  AUDIO_DESCRIPTION: 'audiodescription', VIDEO: 'video', AUDIO: 'audio', MEDIA_TIMELINE: 'mediatimeline',
  EVENT_TIMELINE: 'eventtimeline', CAPTION: 'caption', SUBTITLE: 'subtitle', SIGN_LANGUAGE: 'signlanguage',
  LOG: 'log', METRICS: 'metrics', DATA: 'data',
};

// § LOC to MOQT Stream mapping (packagingMetadata key streamMapping).
export var STREAM_MAPPING = { GROUP: 'group', OBJECT: 'object' };

// § Initialization properties: init data that is immutable over the life
// of the track MUST be a Track property (initRef → 'track-property'); init
// data that might change MUST be an Object property (initRef →
// 'object-property', SHOULD be on the first object of every group). A LOC
// track's init data, as LocPublisher sends it:
//   loc-video         VIDEO_CONFIG, may change (resolution): on every keyframe
//   loc-audio         AUDIO_CONFIG fixed for the track: a Track property
//                     (LocPublisher audioConfigOn 'track', the default — it
//                     refuses a config change mid-track)
//   loc-audio-object  AUDIO_CONFIG that may change: on every object (each
//                     audio chunk is a group's first object; audioConfigOn
//                     'object')
// locTrack() points tracks at these; buildCatalog() adds the entries a
// catalog refers to.
export var LOC_INIT_DATA = {
  'loc-video': { id: 'loc-video', type: 'object-property', data: hexType(PROPERTY.VIDEO_CONFIG) },
  'loc-audio': { id: 'loc-audio', type: 'track-property', data: hexType(PROPERTY.AUDIO_CONFIG) },
  'loc-audio-object': { id: 'loc-audio-object', type: 'object-property', data: hexType(PROPERTY.AUDIO_CONFIG) },
};
var INIT_TYPES = { 'inline': true, 'track-property': true, 'object-property': true };

// "The Track property type in hex notation": '0x0D'.
function hexType(t) { var h = t.toString(16).toUpperCase(); return '0x' + (h.length < 2 ? '0' : '') + h; }

var ROOT_FIELDS = ['version', 'generatedAt', 'isComplete', 'tracks', 'publishTracks', 'deltaUpdate', 'initDataList'];

// § 5.2.4.1 Table 6: what a (packaging, role) pair also requires. "Where
// an individual field definition sets a stricter constraint (e.g.
// Conditional), that constraint wins": see requiredFields().
var REQUIRED = {
  'loc/audio': ['codec', 'bitrate', 'samplerate', 'channelConfig'],
  'loc/video': ['codec', 'bitrate', 'framerate'],
  'loc/audiodescription': ['codec', 'samplerate', 'channelConfig', 'lang'],
  'loc/signlanguage': ['codec', 'framerate'],
  'eventtimeline/eventtimeline': ['eventType'],
};

// § 5.2 Table 4: the JSON type of each track field.
var FIELD_TYPES = {
  namespace: 'string', name: 'string', packaging: 'string', packagingMetadata: 'string', eventType: 'string',
  isLive: 'boolean', targetLatency: 'number', buffers: 'object', role: 'string', label: 'string',
  renderGroup: 'number', altGroup: 'number', initRef: 'string', depends: 'array', template: 'array',
  temporalId: 'number', spatialId: 'number', codec: 'string', mimeType: 'string', framerate: 'number',
  timescale: 'number', bitrate: 'number', avgBitrate: 'number', maxGopDuration: 'number',
  maxGroupDuration: 'number', width: 'number', height: 'number', samplerate: 'number',
  channelConfig: 'string', displayWidth: 'number', displayHeight: 'number', lang: 'string',
  parentName: 'string', parentNamespace: 'string', trackDuration: 'number', connectionURI: 'string',
  encryptionScheme: 'string', cipherSuite: 'string', keyId: 'string', trackBaseKey: 'string',
  authInfo: 'object', accessibility: 'array', accessibleWindowTime: 'number', keyframeSpacing: 'number',
};
// "An integer" / "integer milliseconds" in the field's definition.
var INTEGER_FIELDS = ['renderGroup', 'altGroup', 'trackDuration'];
var CIPHER_SUITES = { 'aes-128-gcm-sha256': true, 'aes-256-gcm-sha512': true, 'aes-128-ctr-hmac-sha256-80': true };

// WebCodecs codec registry (§ 5.2.19's reference) — audio and video codec
// strings, for § 5.2.23 (bitrate: audio and video tracks) and § 5.2.29 /
// 5.2.30 (samplerate, channelConfig: tracks with an audio codec).
var AUDIO_CODEC = /^(?:flac|mp3|mp4a\..+|opus|vorbis|ulaw|alaw|pcm-(?:u8|s16|s24|s32|f32)|ac-3|ec-3)$/;
var VIDEO_CODEC = /^(?:av01\..+|avc[13]\..+|hev1\..+|hvc1\..+|vp8|vp09\..+)$/;

// RFC 5646 § 2.1 (BCP 47) well-formed language tags, case-insensitive.
// Whether the subtags are registered (validity) is not checked here.
var BCP47 = new RegExp('^(?:' +
  '(?:[a-z]{2,3}(?:-[a-z]{3}){0,3}|[a-z]{4}|[a-z]{5,8})' +       // language [-extlang]
  '(?:-[a-z]{4})?' +                                              // -script
  '(?:-(?:[a-z]{2}|[0-9]{3}))?' +                                 // -region
  '(?:-(?:[a-z0-9]{5,8}|[0-9][a-z0-9]{3}))*' +                    // -variant
  '(?:-[0-9a-wyz](?:-[a-z0-9]{2,8})+)*' +                         // -extension
  '(?:-x(?:-[a-z0-9]{1,8})+)?' +                                  // -privateuse
  '|x(?:-[a-z0-9]{1,8})+' +                                       // privateuse
  '|en-gb-oed|i-ami|i-bnn|i-default|i-enochian|i-hak|i-klingon|i-lux|i-mingo|i-navajo|i-pwn|i-tao|i-tay|i-tsu' +
  '|sgn-be-fr|sgn-be-nl|sgn-ch-de|art-lojban|cel-gaulish|no-bok|no-nyn|zh-guoyu|zh-hakka|zh-min|zh-min-nan|zh-xiang' +
  ')$', 'i');

// RFC 4648 § 4 Base64 (padded).
var BASE64 = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}==|[A-Za-z0-9+/]{3}=)?$/;

var TEXT = new TextEncoder();
var UNTEXT = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

// Defaults for what a subscriber is willing to process (§ 13.7).
var MAX_OBJECT_BYTES = 4 * 1024 * 1024;   // decompressed (MUST bound) or plain
var MAX_JSON_DEPTH = 64;
var MAX_TRACKS = 10000;
var MAX_CATALOG_DEPTH = 8;

function MsfError(message) {
  var e = new Error('MSF: ' + message);
  e.name = 'MsfError';
  return e;
}

function copy(v) { return v === undefined ? undefined : JSON.parse(JSON.stringify(v)); }
function isObj(v) { return v !== null && typeof v === 'object' && !Array.isArray(v); }
function typeOf(v) { return Array.isArray(v) ? 'array' : v === null ? 'null' : typeof v; }


// ═══════════════════════════════════════════════════════════════════
//  Names and namespaces (§ 5.2.2, § 5.2.3, § 11.2)
// ═══════════════════════════════════════════════════════════════════
//
// A catalog string's MOQT bytes are its UTF-8 — no normalization, no case
// folding — and names compare as those bytes. A JS string without an
// unpaired surrogate has exactly one UTF-8, so equal strings are equal
// bytes; a name from MOQT (bytes) is compared as bytes, never decoded.
// Internally a Full Track Name is a key of hex bytes.

var LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(^|[^\uD800-\uDBFF])[\uDC00-\uDFFF]/;

/** A naming string's problem under § 11.2.1, or null. (NUL is the producer's MUST NOT, checked apart.) */
function nameProblem(s) {
  if (typeof s !== 'string') return 'is not a string';
  if (!s) return 'is empty';
  if (LONE_SURROGATE.test(s)) return 'has an unpaired surrogate (no UTF-8 for it)';
  return null;
}

/**
 * § 5.2.2: a '/'-delimited catalog namespace → its Track Namespace Fields
 * (strings). Throws for what makes the catalog invalid: not a string,
 * empty, more than 32 fields, an empty field, a field that cannot be
 * mapped to bytes.
 */
export function parseNamespace(s) {
  var bad = namespaceProblem(s);
  if (bad) throw MsfError('namespace ' + JSON.stringify(s) + ' ' + bad);
  return s.split('/');
}

function namespaceProblem(s) {
  if (typeof s !== 'string') return 'is not a string';
  if (!s) return 'is empty';
  var f = s.split('/');
  if (f.length > 32) return 'has more than 32 fields';
  for (var i = 0; i < f.length; i++) {
    if (!f[i]) return 'has an empty field (a leading, trailing or doubled "/")';
    if (LONE_SURROGATE.test(f[i])) return 'has an unpaired surrogate (no UTF-8 for it)';
  }
  return null;
}

/**
 * A Track Namespace (fields: strings or bytes) → the catalog's
 * '/'-delimited string. Throws when the catalog cannot express it: 0 or
 * more than 32 fields, an empty field, a field holding '/', or bytes
 * that are not UTF-8 (§ 11.2.3).
 */
export function formatNamespace(tuple) {
  if (!Array.isArray(tuple) || tuple.length < 1 || tuple.length > 32) throw MsfError('a namespace has 1 to 32 fields');
  return tuple.map(function (f) {
    var s = typeof f === 'string' ? f : utf8(f);
    if (s === null) throw MsfError('a namespace field that is not UTF-8 cannot be written in a catalog');
    if (!s || s.indexOf('/') >= 0) throw MsfError('a namespace field in a catalog is non-empty and holds no "/"');
    if (LONE_SURROGATE.test(s)) throw MsfError('a namespace field has an unpaired surrogate');
    return s;
  }).join('/');
}

function utf8(bytes) {
  try { return UNTEXT.decode(bytes); } catch (e) { return null; }
}

function hex(field) {
  var b = typeof field === 'string' ? TEXT.encode(field) : field;
  var s = '';
  for (var i = 0; i < b.length; i++) s += (b[i] < 16 ? '0' : '') + b[i].toString(16);
  return s;
}

// A namespace given as a tuple (MOQT's form) or a '/'-string (the catalog's).
function toTuple(ns) {
  if (ns === undefined || ns === null) return undefined;
  if (Array.isArray(ns)) return ns;
  return parseNamespace(ns);
}

function tupleKey(tuple) { return tuple === undefined ? '?' : tuple.map(hex).join(','); }

// The Full Track Name key of track entry t, inheriting `inherited` (the
// catalog's namespace tuple; unknown → a key of its own).
function fullKey(name, namespace, inherited) {
  var ns = namespace === undefined ? inherited : parseNamespace(namespace);
  return tupleKey(ns) + '|' + hex(String(name));
}
function trackKey(t, inherited) { return fullKey(t.name, t.namespace, inherited); }

/**
 * The Track Namespace (tuple of strings) a catalog track entry lives in:
 * its own namespace (which replaces, not extends, the inherited one) or
 * the catalog's. Throws on a malformed namespace.
 */
export function trackNamespace(track, catalogNamespace) {
  if (track.namespace !== undefined) return parseNamespace(track.namespace);
  var t = toTuple(catalogNamespace);
  return t === undefined ? undefined : t.slice();
}

/** { namespace, name } to SUBSCRIBE to a catalog track entry. */
export function fullTrackName(track, catalogNamespace) {
  return { namespace: trackNamespace(track, catalogNamespace), name: track.name };
}

/** Does catalog track entry `track` name the MOQT track (namespace, name) — bytes or strings — exactly? */
export function matchesTrack(track, catalogNamespace, namespace, name) {
  var ns = trackNamespace(track, catalogNamespace);
  if (!ns || ns.length !== namespace.length) return false;
  for (var i = 0; i < ns.length; i++) if (hex(ns[i]) !== hex(namespace[i])) return false;
  return hex(track.name) === hex(name);
}


// ═══════════════════════════════════════════════════════════════════
//  packagingMetadata (§ 5.2.5) and the LOC stream mapping (§ 4.1.1)
// ═══════════════════════════════════════════════════════════════════

/**
 * "key1=v1;key2=v2" → { values: { key: value }, problems: [...] }. The
 * first occurrence of a key is used. Keys and values MUST NOT contain
 * whitespace, '=' or ';' — a pair that does is a problem and skipped.
 */
export function parsePackagingMetadata(s) {
  var out = { values: Object.create(null), problems: [] };
  if (s === undefined) return out;
  if (typeof s !== 'string') { out.problems.push('packagingMetadata is not a string'); return out; }
  s.split(';').forEach(function (pair) {
    var m = /^([^\s=;]+)=([^\s=;]+)$/.exec(pair);
    if (!m) { out.problems.push('packagingMetadata pair ' + JSON.stringify(pair) + ' is not key=value (no whitespace, "=" or ";" inside)'); return; }
    if (!Object.prototype.hasOwnProperty.call(out.values, m[1])) out.values[m[1]] = m[2];
  });
  return out;
}

/** { key: value } → "key=value;..." (throws on what § 5.2.5 forbids). */
export function buildPackagingMetadata(values) {
  return Object.keys(values).map(function (k) {
    var v = String(values[k]);
    if (!/^[^\s=;]+$/.test(k) || !/^[^\s=;]+$/.test(v)) throw MsfError('packagingMetadata keys and values hold no whitespace, "=" or ";"');
    return k + '=' + v;
  }).join(';');
}

/**
 * A LOC track's stream mapping: 'group' (also when packagingMetadata or
 * its streamMapping key is absent — MUST be assumed) or 'object'. A value
 * that is neither is returned as is; subscribers here read every mapping.
 */
export function streamMapping(track) {
  var v = parsePackagingMetadata(track && track.packagingMetadata).values.streamMapping;
  return v === undefined ? STREAM_MAPPING.GROUP : v;
}


// ═══════════════════════════════════════════════════════════════════
//  Validation
// ═══════════════════════════════════════════════════════════════════

/**
 * The problems of a complete catalog, as strings: { invalid: [...] (it
 * violates a constraint of the draft: MUST be treated as invalid, § 13.1),
 * problems: [...] (SHOULD-level, or a MUST that the catalog alone cannot
 * show broken: warnings) }. Both empty = valid.
 *   opts.namespace  the catalog track's namespace (tuple or '/'-string):
 *                   tracks without one inherit it
 */
export function checkCatalog(cat, opts) {
  var r = { invalid: [], problems: [] };
  var inv = r.invalid, p = r.problems;
  if (!isObj(cat)) { inv.push('catalog is not a JSON object'); return r; }
  var inherited;
  try { inherited = toTuple(opts && opts.namespace); } catch (e) { inv.push('the catalog\'s own namespace: ' + e.message); return r; }
  if (typeof cat.version !== 'string') inv.push('version (string) is required');
  if (!Array.isArray(cat.tracks)) { inv.push('tracks (array) is required'); return r; }
  if (cat.isComplete !== undefined && cat.isComplete !== true) inv.push('isComplete is true, or omitted (MUST NOT be included if false)');
  if (cat.generatedAt !== undefined && typeof cat.generatedAt !== 'number') inv.push('generatedAt is a number');
  if (cat.deltaUpdate !== undefined) inv.push('a complete catalog carries no deltaUpdate');
  var lists = [['tracks', cat.tracks]];
  if (cat.publishTracks !== undefined) {
    if (!Array.isArray(cat.publishTracks)) inv.push('publishTracks must be an array');
    else lists.push(['publishTracks', cat.publishTracks]);
  }

  // Identity first: names, namespaces, Full Track Name uniqueness (within
  // the catalog: both arrays).
  var all = [], seen = Object.create(null), byName = Object.create(null), renderGroups = Object.create(null);
  lists.forEach(function (l) {
    l[1].forEach(function (t, i) {
      var at = l[0] + '[' + i + ']';
      if (!isObj(t)) { inv.push(at + ' is not an object'); return; }
      var bad = nameProblem(t.name);
      if (bad) { inv.push(at + '.name ' + bad); return; }
      if (t.namespace !== undefined) {
        bad = namespaceProblem(t.namespace);
        if (bad) { inv.push(at + '.namespace ' + JSON.stringify(t.namespace) + ' ' + bad); return; }
      }
      var k = trackKey(t, inherited);
      if (seen[k]) inv.push(at + ': the Full Track Name (namespace, "' + t.name + '") is not unique');
      seen[k] = true;
      byName[hex(t.name)] = (byName[hex(t.name)] || 0) + 1;
      if (typeof t.renderGroup === 'number') renderGroups[t.renderGroup] = true;
      all.push({ t: t, at: at, list: l[0] });
    });
  });

  // § 5.2.15: every dependency resolves.
  all.forEach(function (e) {
    var t = e.t;
    if (t.depends === undefined) return;
    if (!Array.isArray(t.depends)) { inv.push(e.at + '.depends is not an array'); return; }
    t.depends.forEach(function (d, j) {
      var w = e.at + '.depends[' + j + ']';
      if (typeof d === 'string') {
        var bad = nameProblem(d);
        if (bad) { inv.push(w + ' ' + bad); return; }
        if (d.indexOf('\u0000') >= 0) inv.push(w + ' holds U+0000 (MUST NOT, § 11.2.1)');
        var n = (byName[hex(d)] || 0) - (hex(d) === hex(t.name) ? 1 : 0);
        if (n !== 1) inv.push(w + ' "' + d + '" matches ' + n + ' other tracks, not exactly one');
      } else if (typeof d === 'number') {
        if (!renderGroups[d]) inv.push(w + ': no renderGroup ' + d);
      } else inv.push(w + ' is neither a track name (string) nor a renderGroup (number)');
    });
  });

  // § 5.1.7 Initialization Data List.
  var ids = Object.create(null);
  if (cat.initDataList !== undefined) {
    if (!Array.isArray(cat.initDataList)) inv.push('initDataList must be an array');
    else cat.initDataList.forEach(function (d, i) {
      var at = 'initDataList[' + i + ']';
      if (!isObj(d) || typeof d.id !== 'string' || typeof d.type !== 'string' || typeof d.data !== 'string') { inv.push(at + ' needs string id, type and data'); return; }
      if (ids[d.id]) inv.push(at + '.id "' + d.id + '" is not unique');
      ids[d.id] = d;
      if (!has(INIT_TYPES, d.type)) inv.push(at + '.type "' + d.type + '" is not inline, track-property or object-property');
      else if (d.type === 'inline' && !BASE64.test(d.data)) inv.push(at + '.data is Base64 (inline)');
      else if (d.type !== 'inline' && !/^0x[0-9A-Fa-f]+$/.test(d.data)) inv.push(at + '.data is a property type in hex notation');
    });
  }

  // Every track's own fields.
  var groups = { render: Object.create(null), alt: Object.create(null) };
  all.forEach(function (e) {
    var t = e.t, at = e.at;
    checkTrackFields(t, at, inv, e.list);
    if (t.initRef !== undefined && typeof t.initRef === 'string' && !ids[t.initRef]) inv.push(at + '.initRef "' + t.initRef + '" is not in initDataList');
    if (typeof t.renderGroup === 'number') (groups.render[t.renderGroup] = groups.render[t.renderGroup] || []).push(e);
    if (typeof t.altGroup === 'number') (groups.alt[t.altGroup] = groups.alt[t.altGroup] || []).push(e);
  });
  // § 5.2.9 / 5.2.10 / 5.2.45 / 4.3: what tracks of one group share
  // (targetLatency and buffers "MUST be ignored" when isLive is false).
  function same(list, field, what) {
    var first = canon(list[0].t[field]);
    for (var i = 1; i < list.length; i++) {
      if (canon(list[i].t[field]) !== first) { inv.push(what + ': ' + field + ' differs between its tracks (MUST be identical)'); return; }
    }
  }
  Object.keys(groups.render).forEach(function (g) {
    var l = groups.render[g].filter(function (e) { return e.t.isLive !== false; });
    if (l.length > 1) { same(l, 'targetLatency', 'renderGroup ' + g); same(l, 'buffers', 'renderGroup ' + g); }
  });
  Object.keys(groups.alt).forEach(function (g) {
    var l = groups.alt[g];
    if (l.length < 2) return;
    var live = l.filter(function (e) { return e.t.isLive !== false; });
    if (live.length > 1) { same(live, 'targetLatency', 'altGroup ' + g); same(live, 'buffers', 'altGroup ' + g); }
    same(l, 'accessibleWindowTime', 'altGroup ' + g);
    // § 4.3: tracks of an alternate group with dissimilar keyframe
    // intervals MUST all give keyframeSpacing. Two different values given
    // prove the intervals differ; one value given for only some tracks
    // does not (the others may have the same interval).
    var spaced = l.filter(function (e) { return e.t.keyframeSpacing !== undefined; });
    if (spaced.length && spaced.length < l.length) {
      var values = {};
      spaced.forEach(function (e) { values[JSON.stringify(e.t.keyframeSpacing)] = true; });
      if (Object.keys(values).length > 1) inv.push('altGroup ' + g + ': keyframeSpacing differs between tracks, so every track MUST give it (§ 4.3)');
      else p.push('altGroup ' + g + ': keyframeSpacing is given for some tracks only — if their keyframe intervals differ, every track MUST give it (§ 4.3)');
    }
  });
  return r;
}

// A JSON value as text, object keys sorted: equal values, equal text.
function canon(v) {
  if (Array.isArray(v)) return '[' + v.map(canon).join(',') + ']';
  if (isObj(v)) return '{' + Object.keys(v).sort().map(function (k) { return JSON.stringify(k) + ':' + canon(v[k]); }).join(',') + '}';
  return v === undefined ? 'undefined' : JSON.stringify(v);
}

function audioCodec(t) { return typeof t.codec === 'string' && AUDIO_CODEC.test(t.codec); }
function videoCodec(t) { return typeof t.codec === 'string' && VIDEO_CODEC.test(t.codec); }
function audioRole(t) { return t.role === ROLE.AUDIO || t.role === ROLE.AUDIO_DESCRIPTION; }
function videoRole(t) { return t.role === ROLE.VIDEO || t.role === ROLE.SIGN_LANGUAGE; }

// § 5.2.4.1: Table 6's fields for (packaging, role), and the field
// definitions' stricter conditions ("that constraint wins"):
//   codec          tracks with an inherent codec: every LOC track (LOC
//                  carries audio and video), and audio / video roles
//   bitrate        "MUST be specified for audio and video tracks" — roles
//                  audio, audiodescription, video, signlanguage, or an
//                  audio / video codec
//   samplerate,    "MUST accompany tracks for which audio codecs are
//   channelConfig  specified"
// → [[field, why]].
function requiredFields(t) {
  var out = [], got = {};
  function need(f, why) { if (!got[f]) { got[f] = true; out.push([f, why]); } }
  var pr = t.packaging + '/' + t.role;
  if (has(REQUIRED, pr)) REQUIRED[pr].forEach(function (f) { need(f, 'for (' + t.packaging + ', ' + t.role + '), § 5.2.4.1'); });
  if (t.packaging === PACKAGING.LOC || audioRole(t) || videoRole(t)) need('codec', 'for a media track, § 5.2.19');
  if (audioRole(t) || videoRole(t) || audioCodec(t) || videoCodec(t)) need('bitrate', 'for an audio or video track, § 5.2.23');
  if (audioCodec(t)) { need('samplerate', 'with an audio codec, § 5.2.29'); need('channelConfig', 'with an audio codec, § 5.2.30'); }
  return out;
}

function checkTrackFields(t, at, inv, list) {
  if (typeof t.packaging !== 'string') inv.push(at + '.packaging (string) is required');
  if (typeof t.isLive !== 'boolean') inv.push(at + '.isLive (boolean) is required');
  Object.keys(FIELD_TYPES).forEach(function (f) {
    if (t[f] !== undefined && typeOf(t[f]) !== FIELD_TYPES[f]) inv.push(at + '.' + f + ' is a ' + FIELD_TYPES[f] + ', not ' + typeOf(t[f]));
  });
  INTEGER_FIELDS.forEach(function (f) {
    if (typeof t[f] === 'number' && !Number.isInteger(t[f])) inv.push(at + '.' + f + ' is an integer');
  });
  if (t.name.indexOf('\u0000') >= 0 || (typeof t.namespace === 'string' && t.namespace.indexOf('\u0000') >= 0)) inv.push(at + ': a name or namespace holds U+0000 (MUST NOT, § 11.2.1)');
  requiredFields(t).forEach(function (r) {
    if (t[r[0]] === undefined) inv.push(at + '.' + r[0] + ' is required ' + r[1]);
  });
  if ((t.packaging === PACKAGING.EVENT_TIMELINE) !== (t.eventType !== undefined)) {
    inv.push(at + '.eventType is required with, and only with, eventtimeline packaging');
  }
  if (t.packaging === PACKAGING.MEDIA_TIMELINE && t.depends === undefined) inv.push(at + ': a media timeline carries depends');
  if (t.packaging === PACKAGING.MOQLOG && (t.role !== ROLE.LOG || list !== 'publishTracks')) inv.push(at + ': a moqlog track is a publish track with role "log"');
  if (t.packaging === PACKAGING.MOQMETRICS && (t.role !== ROLE.METRICS || list !== 'publishTracks')) inv.push(at + ': a moqmetrics track is a publish track with role "metrics"');
  if (t.targetLatency !== undefined && t.buffers !== undefined) inv.push(at + ': targetLatency and buffers are exclusive');
  if (t.trackDuration !== undefined && t.isLive === true) inv.push(at + ': trackDuration only when isLive is false');
  if (t.parentName !== undefined || t.parentNamespace !== undefined) inv.push(at + ': parentName / parentNamespace only inside a clone or update');
  if (typeof t.lang === 'string' && !BCP47.test(t.lang)) inv.push(at + '.lang "' + t.lang + '" is not a BCP 47 language tag');
  if (t.encryptionScheme === 'moq-secure-objects') {
    if (typeof t.cipherSuite !== 'string') inv.push(at + '.cipherSuite is required with moq-secure-objects');
    else if (!has(CIPHER_SUITES, t.cipherSuite)) inv.push(at + '.cipherSuite "' + t.cipherSuite + '" is not one moq-secure-objects defines');
    if (t.keyId === undefined) inv.push(at + '.keyId is required with moq-secure-objects');
    if (t.trackBaseKey === undefined) inv.push(at + '.trackBaseKey is required with moq-secure-objects');
  }
  if (typeof t.trackBaseKey === 'string' && !BASE64.test(t.trackBaseKey)) inv.push(at + '.trackBaseKey is Base64');
  if (typeof t.connectionURI === 'string' && !/%[^%]*%/.test(t.connectionURI)) {
    try { parseMoqtUri(t.connectionURI); } catch (e) { inv.push(at + '.connectionURI is not a MOQT URI: ' + e.message); }
  }
  if (t.packagingMetadata !== undefined) {
    var pm = parsePackagingMetadata(t.packagingMetadata);
    pm.problems.forEach(function (x) { inv.push(at + ': ' + x); });
    var sm = pm.values.streamMapping;
    if (t.packaging === PACKAGING.LOC && sm !== undefined && sm !== STREAM_MAPPING.GROUP && sm !== STREAM_MAPPING.OBJECT) {
      inv.push(at + ': streamMapping "' + sm + '" is neither group nor object');
    }
  }
  if (isObj(t.buffers)) ['target', 'min', 'max'].forEach(function (k) {
    if (t.buffers[k] !== undefined && typeof t.buffers[k] !== 'number') inv.push(at + '.buffers.' + k + ' is a number');
    else if (k === 'target' && t.buffers[k] !== undefined && !Number.isInteger(t.buffers[k])) inv.push(at + '.buffers.target is in integer milliseconds');
  });
  if (Array.isArray(t.template)) templateProblems(t.template, at, inv);
  if (Array.isArray(t.accessibility)) t.accessibility.forEach(function (a, i) {
    if (!isObj(a) || typeof a.scheme !== 'string' || typeof a.value !== 'string') inv.push(at + '.accessibility[' + i + '] needs string scheme and value');
  });
  // § 5.4.1: '%' only as part of a variable reference.
  percentProblems(t, at, inv);
}

// § 7.4.1: [startMediaTime, deltaMediaTime, startLocation, deltaLocation,
// startWallclock, deltaWallclock] — all six, in that order; Locations are
// arrays of two numbers (§ 7.1.1).
function templateProblems(v, at, inv) {
  function loc(x) { return Array.isArray(x) && x.length === 2 && typeof x[0] === 'number' && typeof x[1] === 'number'; }
  if (v.length !== 6) { inv.push(at + '.template has exactly six values'); return; }
  if (typeof v[0] !== 'number' || typeof v[1] !== 'number' || !loc(v[2]) || !loc(v[3]) || typeof v[4] !== 'number' || typeof v[5] !== 'number') {
    inv.push(at + '.template is [number, number, [number, number], [number, number], number, number]');
  }
}

function percentProblems(v, at, p) {
  if (typeof v === 'string') {
    if (v.replace(/%[^%]*%/g, '').indexOf('%') >= 0) p.push(at + ': a "%" outside a variable reference');
  } else if (Array.isArray(v)) v.forEach(function (x, i) { percentProblems(x, at + '[' + i + ']', p); });
  else if (isObj(v)) Object.keys(v).forEach(function (k) { percentProblems(v[k], at + '.' + k, p); });
}

/** Every problem of a complete catalog (empty = valid): invalid ones first, then the warnings. */
export function validateCatalog(cat, opts) {
  var r = checkCatalog(cat, opts);
  return r.invalid.concat(r.problems);
}

/**
 * What a catalog update may not do to the one before (§ 5.1.3, § 5.2.8):
 * remove isComplete once added, set isLive true after false. Each one
 * makes the new catalog invalid.
 */
export function transitionProblems(prev, next, opts) {
  var p = [];
  if (!prev || !next) return p;
  if (prev.isComplete === true && next.isComplete !== true) p.push('isComplete removed after it was added');
  var inherited = toTuple(opts && opts.namespace), was = Object.create(null);
  (prev.tracks || []).forEach(function (t) { try { was[trackKey(t, inherited)] = t.isLive; } catch (e) { /* invalid before */ } });
  (next.tracks || []).forEach(function (t) {
    try { if (was[trackKey(t, inherited)] === false && t.isLive === true) p.push('track "' + t.name + '": isLive true after false'); } catch (e) { /* reported elsewhere */ }
  });
  return p;
}


// ═══════════════════════════════════════════════════════════════════
//  Parsing
// ═══════════════════════════════════════════════════════════════════

/**
 * Bytes (or a string) of one catalog object, complete or delta (after
 * decompression) → { delta: false, catalog, warnings } |
 * { delta: true, update, warnings }. Throws for what cannot be used:
 * not UTF-8 JSON (or with a byte order mark), nested beyond opts.maxDepth,
 * an unknown version (MUST NOT parse), an invalid catalog (see the
 * header), a malformed delta.
 *   opts.namespace   the catalog track's namespace (see checkCatalog)
 *   opts.variables   { name: value } for § Variable substitution, done
 *                    before validation (§ 13.5)
 *   opts.trustEndpoints  substitute into connectionURI too (SHOULD NOT
 *                    otherwise)
 *   opts.maxDepth / opts.maxTracks   bounds (§ 13.7), defaults 64 / 10000
 */
export function parseCatalogObject(bytes, opts) {
  opts = opts || {};
  var text;
  if (typeof bytes === 'string') text = bytes;
  else {
    if (bytes.length >= 3 && bytes[0] === 0xEF && bytes[1] === 0xBB && bytes[2] === 0xBF) throw MsfError('a catalog does not begin with a byte order mark');
    try { text = UNTEXT.decode(bytes); } catch (e) { throw MsfError('catalog object is not UTF-8'); }
  }
  if (text.charCodeAt(0) === 0xFEFF) throw MsfError('a catalog does not begin with a byte order mark');
  if (jsonDepth(text) > (opts.maxDepth || MAX_JSON_DEPTH)) throw MsfError('catalog object nests deeper than ' + (opts.maxDepth || MAX_JSON_DEPTH));
  var v;
  try { v = JSON.parse(text); }
  catch (e) { throw MsfError('catalog object is not JSON: ' + e.message); }
  if (!isObj(v)) throw MsfError('catalog object is not a JSON object');
  var warnings = [];
  if (opts.variables) {
    var s = substituteVariables(v, opts.variables, opts);
    v = s.value;
    s.unresolved.forEach(function (n) { warnings.push('variable %' + n + '% has no value'); });
  }
  if (v.deltaUpdate !== undefined) {
    checkDelta(v);
    return { delta: true, update: v, warnings: warnings };
  }
  if (!has(KNOWN_VERSIONS, v.version)) {
    throw MsfError('catalog version ' + JSON.stringify(v.version) + ' is not one we understand');
  }
  if (!Array.isArray(v.tracks)) throw MsfError('catalog has no tracks array');
  var max = opts.maxTracks || MAX_TRACKS;
  if (v.tracks.length + (Array.isArray(v.publishTracks) ? v.publishTracks.length : 0) > max) throw MsfError('catalog lists more than ' + max + ' tracks');
  var r = checkCatalog(v, opts);
  if (r.invalid.length) throw MsfError('invalid catalog: ' + r.invalid.join('; '));
  return { delta: false, catalog: v, warnings: warnings.concat(r.problems) };
}

// The deepest nesting of objects / arrays, without parsing.
function jsonDepth(s) {
  var d = 0, max = 0, inStr = false;
  for (var i = 0; i < s.length; i++) {
    var c = s.charCodeAt(i);
    if (inStr) { if (c === 0x5c) i++; else if (c === 0x22) inStr = false; }
    else if (c === 0x22) inStr = true;
    else if (c === 0x7b || c === 0x5b) { if (++d > max) max = d; }
    else if (c === 0x7d || c === 0x5d) d--;
  }
  return max;
}

// § 5.1.6 / § 5.3: a delta's shape (throws). What the operations leave
// is checked as a catalog when they are applied (applyDelta).
function checkDelta(d) {
  if (!Array.isArray(d.deltaUpdate) || !d.deltaUpdate.length) throw MsfError('deltaUpdate must be a non-empty array');
  if (typeof d.generatedAt !== 'number') throw MsfError('a delta update must carry generatedAt');
  ROOT_FIELDS.forEach(function (f) {
    if (f !== 'deltaUpdate' && f !== 'generatedAt' && d[f] !== undefined) throw MsfError('a delta update carries no other root field (' + f + ')');
  });
  d.deltaUpdate.forEach(function (op, i) {
    var where = 'deltaUpdate[' + i + ']';
    if (!isObj(op) || !Array.isArray(op.tracks)) throw MsfError(where + ' needs op and tracks');
    if (['add', 'remove', 'clone', 'update'].indexOf(op.op) < 0) throw MsfError(where + '.op ' + JSON.stringify(op.op) + ' is unknown');
    where += ' (' + op.op + ')';
    op.tracks.forEach(function (t, j) {
      var at = where + '.tracks[' + j + ']';
      if (!isObj(t)) throw MsfError(at + ' is not an object');
      var bad;
      if (op.op === 'add' || op.op === 'remove') {
        bad = nameProblem(t.name);
        if (bad) throw MsfError(at + '.name ' + bad);
        if (op.op === 'remove') for (var k in t) if (k !== 'name' && k !== 'namespace') throw MsfError(at + ': remove takes only name and namespace');
        if (op.op === 'add' && (t.parentName !== undefined || t.parentNamespace !== undefined)) throw MsfError(at + ': parentName / parentNamespace only inside a clone or update (§ 5.2.34)');
      } else {
        bad = nameProblem(t.parentName);
        if (bad) throw MsfError(at + '.parentName ' + bad + ' (required for ' + op.op + ')');
        if (t.parentNamespace !== undefined && (bad = namespaceProblem(t.parentNamespace))) throw MsfError(at + '.parentNamespace ' + bad);
        if (op.op === 'clone') { bad = nameProblem(t.name); if (bad) throw MsfError(at + '.name ' + bad + ' (a clone needs a new name)'); }
        else if (t.name !== undefined && (bad = nameProblem(t.name))) throw MsfError(at + '.name ' + bad);
      }
      if (t.namespace !== undefined && (bad = namespaceProblem(t.namespace))) throw MsfError(at + '.namespace ' + bad);
      // § 11.2.1: no U+0000 in a name or namespace (the result's own names
      // are checked again as a catalog; parentName / parentNamespace only here).
      ['name', 'namespace', 'parentName', 'parentNamespace'].forEach(function (f) {
        if (typeof t[f] === 'string' && t[f].indexOf('\u0000') >= 0) throw MsfError(at + '.' + f + ' holds U+0000 (MUST NOT, § 11.2.1)');
      });
    });
  });
}

/**
 * Apply a delta update (§ 5.3): operations in order, each on the result
 * of the previous one. All or nothing: an illogical operation (adding a
 * track that exists, removing / updating / cloning from one that does
 * not, cloning to a name that exists) or a result that is not a valid
 * catalog throws, and the input is never modified.
 *   opts.namespace  the catalog track's namespace (tuple or '/'-string)
 */
export function applyDelta(catalog, delta, opts) {
  checkDelta(delta);
  var inherited = toTuple(opts && opts.namespace);
  var cat = copy(catalog);
  function find(name, namespace) {
    var k = fullKey(name, namespace, inherited);
    for (var i = 0; i < cat.tracks.length; i++) if (trackKey(cat.tracks[i], inherited) === k) return i;
    return -1;
  }
  delta.deltaUpdate.forEach(function (op, i) {
    var where = 'deltaUpdate[' + i + '] (' + op.op + ')';
    op.tracks.forEach(function (t) {
      var idx, c, f;
      switch (op.op) {
        case 'add':
          if (find(t.name, t.namespace) >= 0) throw MsfError(where + ': track "' + t.name + '" already exists');
          cat.tracks.push(copy(t));
          break;
        case 'remove':
          idx = find(t.name, t.namespace);
          if (idx < 0) throw MsfError(where + ': no track "' + t.name + '"');
          cat.tracks.splice(idx, 1);
          break;
        case 'clone':
          // § 5.2.35: without parentNamespace, the catalog's namespace.
          idx = find(t.parentName, t.parentNamespace);
          if (idx < 0) throw MsfError(where + ': no parent track "' + t.parentName + '"');
          c = copy(cat.tracks[idx]);
          for (f in t) if (f !== 'parentName' && f !== 'parentNamespace') put(c, f, copy(t[f]));
          if (find(c.name, c.namespace) >= 0) throw MsfError(where + ': track "' + c.name + '" already exists');
          cat.tracks.push(c);
          break;
        case 'update':
          // "Attributes declared in the track object override existing
          // values" — name and namespace too; the result stays unique.
          idx = find(t.parentName, t.parentNamespace);
          if (idx < 0) throw MsfError(where + ': no track "' + t.parentName + '" to update');
          c = cat.tracks[idx];
          if (c.isLive === false && t.isLive === true) throw MsfError(where + ': isLive true after false (§ 5.2.8)');
          for (f in t) if (f !== 'parentName' && f !== 'parentNamespace') put(c, f, copy(t[f]));
          for (var j = 0; j < cat.tracks.length; j++) {
            if (j !== idx && trackKey(cat.tracks[j], inherited) === trackKey(c, inherited)) throw MsfError(where + ': track "' + c.name + '" already exists');
          }
          break;
      }
    });
  });
  var r = checkCatalog(cat, opts);
  if (r.invalid.length) throw MsfError('the delta update leaves an invalid catalog: ' + r.invalid.join('; '));
  return cat;
}


// ═══════════════════════════════════════════════════════════════════
//  Building
// ═══════════════════════════════════════════════════════════════════

/**
 * A complete catalog → bytes. Strict: refuses every problem
 * validateCatalog finds, and a trackBaseKey unless opts.keysProtected
 * (§ 13.2: only in a catalog encrypted end-to-end, or on a channel relays
 * cannot observe — the caller vouches for that). Adds the LOC_INIT_DATA
 * entries the tracks refer to, and writes initDataList after tracks
 * (§ Initialization Data List: SHOULD).
 *   opts.namespace, opts.keysProtected
 */
export function buildCatalog(cat, opts) {
  var c = copy(cat);
  if (c.version === undefined) c.version = MSF_VERSION;
  if (c.version !== MSF_VERSION) throw MsfError('this builds catalog version ' + MSF_VERSION + ', not ' + JSON.stringify(c.version));
  if (c.initDataList !== undefined && !Array.isArray(c.initDataList)) throw MsfError('invalid catalog: initDataList must be an array');
  var list = c.initDataList ? c.initDataList.slice() : [];
  var have = Object.create(null);
  list.forEach(function (e) { if (isObj(e) && typeof e.id === 'string') have[e.id] = true; });
  (Array.isArray(c.tracks) ? c.tracks : []).forEach(function (t) {
    if (isObj(t) && has(LOC_INIT_DATA, t.initRef) && !have[t.initRef]) { list.push(copy(LOC_INIT_DATA[t.initRef])); have[t.initRef] = true; }
  });
  var problems = validateCatalog(Object.assign({}, c, { initDataList: list.length ? list : undefined }), opts);
  if (!(opts && opts.keysProtected)) {
    (Array.isArray(c.tracks) ? c.tracks : []).concat(Array.isArray(c.publishTracks) ? c.publishTracks : []).forEach(function (t) {
      if (isObj(t) && t.trackBaseKey !== undefined) problems.push('track "' + t.name + '" carries a trackBaseKey: only in a catalog encrypted end-to-end (opts.keysProtected)');
    });
  }
  if (problems.length) throw MsfError('invalid catalog: ' + problems.join('; '));
  var out = {};
  Object.keys(c).forEach(function (k) { if (k !== 'initDataList') put(out, k, c[k]); });   // tracks first
  if (list.length) out.initDataList = list;
  return TEXT.encode(JSON.stringify(out));
}

/** A delta update → bytes. generatedAt defaults to now (it is required). */
export function buildDelta(ops, generatedAt) {
  var d = { deltaUpdate: copy(ops), generatedAt: generatedAt === undefined ? Date.now() : generatedAt };
  checkDelta(d);
  return TEXT.encode(JSON.stringify(d));
}

/**
 * A catalog track entry for a LOC track, from what the encoder already
 * knows. Fields MSF requires that we cannot know (bitrate) must be given.
 *   o.name, o.kind ('video' | 'audio')
 *   o.decoderConfig  the encoder's metadata.decoderConfig (codec, sizes,
 *                    sampleRate, numberOfChannels, description)
 *   o.config         the encoder's configure() options (bitrate,
 *                    framerate, width, height — used when the decoder
 *                    config lacks them)
 *   o.publisher      the track's LocPublisher: kind, streamMapping,
 *                    delivery, audioConfigOn and altGroup are taken from
 *                    it (given here as well, they must agree)
 *   o.streamMapping  'group' (default, not written) | 'object' — what the
 *                    LocPublisher of this track uses
 *   o.delivery       the LocPublisher's delivery: only 'subgroup' (the
 *                    default) has an MSF stream mapping (§ 4.1.1); a track
 *                    sent as datagrams ('datagram', 'deltas') is refused
 *   o.audioConfigOn  audio: 'track' (default) | 'object' — where the
 *                    LocPublisher puts AUDIO_CONFIG (initRef loc-audio /
 *                    loc-audio-object, § 12.2)
 *   anything else    copied as is (renderGroup, altGroup, lang, label,
 *                    namespace, keyframeSpacing, temporalId, ...)
 * initRef points at LOC's init data when the decoder config has a
 * description (the init data LocPublisher sends); without one (VP8, VP9,
 * Annex B) there is none, and no initRef.
 */
export function locTrack(o) {
  var pub = o.publisher;
  if (pub !== undefined && !(pub instanceof LocPublisher)) throw MsfError('locTrack: publisher is a LocPublisher');
  function from(field, pubValue) {
    if (pub === undefined) return o[field];
    if (o[field] !== undefined && o[field] !== pubValue) throw MsfError('locTrack: ' + field + ' ' + JSON.stringify(o[field]) + ' is not the publisher\'s (' + JSON.stringify(pubValue) + ')');
    return pubValue;
  }
  var kind = from('kind', pub && pub.kind);
  var mapping = from('streamMapping', pub && pub.streamMapping);
  var delivery = from('delivery', pub && pub.delivery);
  var audioOn = from('audioConfigOn', pub && pub.audioConfigOn);
  var altGroup = pub && pub.altGroup !== undefined ? from('altGroup', pub.altGroup) : o.altGroup;
  // § 4.1.1: a LOC track's objects go on subgroup streams, by one of the
  // two mappings; MSF has none for datagrams, so a catalog cannot say it.
  if (delivery !== undefined && delivery !== 'subgroup') {
    throw MsfError("locTrack: delivery '" + delivery + "' sends objects as datagrams, which no MSF stream mapping (group / object, § 4.1.1) describes — only 'subgroup' can be in a catalog");
  }
  if (audioOn !== undefined && audioOn !== 'track' && audioOn !== 'object') throw MsfError("locTrack: audioConfigOn is 'track' or 'object'");
  var dc = o.decoderConfig || {}, ec = o.config || {};
  var t = {};
  for (var k in o) {
    if (k !== 'kind' && k !== 'decoderConfig' && k !== 'config' && k !== 'streamMapping' && k !== 'publisher' && k !== 'delivery' && k !== 'audioConfigOn') put(t, k, o[k]);
  }
  if (altGroup !== undefined) t.altGroup = altGroup;
  t.packaging = PACKAGING.LOC;
  if (t.isLive === undefined) t.isLive = true;
  if (t.role === undefined) t.role = kind;
  if (t.codec === undefined && (dc.codec || ec.codec)) t.codec = dc.codec || ec.codec;
  if (t.bitrate === undefined && ec.bitrate !== undefined) t.bitrate = ec.bitrate;
  if (mapping !== undefined) {
    if (mapping !== STREAM_MAPPING.GROUP && mapping !== STREAM_MAPPING.OBJECT) throw MsfError("locTrack: streamMapping is 'group' or 'object'");
    var pm = parsePackagingMetadata(t.packagingMetadata).values;
    pm.streamMapping = mapping;
    if (mapping === STREAM_MAPPING.GROUP && t.packagingMetadata === undefined) delete pm.streamMapping;   // the default
    if (Object.keys(pm).length) t.packagingMetadata = buildPackagingMetadata(pm);
  }
  var described = !!(dc.description && (dc.description.byteLength || dc.description.length));
  if (kind === 'video') {
    var w = dc.displayAspectWidth || dc.codedWidth || ec.width, h = dc.displayAspectHeight || dc.codedHeight || ec.height;
    if (t.width === undefined && w) t.width = w;
    if (t.height === undefined && h) t.height = h;
    if (t.framerate === undefined && ec.framerate) t.framerate = ec.framerate;
    if (t.initRef === undefined && described) t.initRef = 'loc-video';
  } else if (kind === 'audio') {
    if (t.samplerate === undefined && (dc.sampleRate || ec.sampleRate)) t.samplerate = dc.sampleRate || ec.sampleRate;
    if (t.channelConfig === undefined && (dc.numberOfChannels || ec.numberOfChannels)) t.channelConfig = String(dc.numberOfChannels || ec.numberOfChannels);
    if (t.initRef === undefined && described) t.initRef = audioOn === 'object' ? 'loc-audio-object' : 'loc-audio';
  }
  return t;
}

/**
 * The tracks of one alternate group (§ 4.3, § 5.2.13): "The starting Group
 * ID of all tracks within an alternate group MUST be identical", then +1
 * per group. One AlternateGroup gives each of its LocPublishers the same
 * firstGroupId (and the catalog entries the same altGroup):
 *
 *   var alt = new AlternateGroup(1);
 *   var hd = alt.publisher({ kind: 'video' }), sd = alt.publisher({ kind: 'video' });
 *   catalog.set({ tracks: [alt.track({ name: 'hd', publisher: hd, ... }), alt.track({ name: 'sd', publisher: sd, ... })] });
 *
 * The encoders still have to be time-aligned (§ 4.2): their keyframes —
 * the group starts — at the same instants, from the first one on.
 *   opts.firstGroupId     default Date.now(), above previousGroupId
 *   opts.previousGroupId  the last Group ID of these tracks before a
 *                         restart (§ 6.1, see LocPublisher)
 */
export function AlternateGroup(altGroup, opts) {
  if (typeof altGroup !== 'number' || !Number.isInteger(altGroup)) throw new TypeError('AlternateGroup: altGroup is an integer');
  opts = opts || {};
  this.altGroup = altGroup;
  this.previousGroupId = opts.previousGroupId;
  this.firstGroupId = opts.firstGroupId !== undefined ? opts.firstGroupId
    : Math.max(Date.now(), opts.previousGroupId !== undefined ? opts.previousGroupId + 1 : 0);
}

/** A LocPublisher of this alternate group (o: LocPublisher's options). */
AlternateGroup.prototype.publisher = function (o) {
  var x = Object.assign({}, o);
  if (x.firstGroupId !== undefined && x.firstGroupId !== this.firstGroupId) throw new TypeError('AlternateGroup.publisher: every track of the group starts at Group ID ' + this.firstGroupId);
  if (x.altGroup !== undefined && x.altGroup !== this.altGroup) throw new TypeError('AlternateGroup.publisher: this is altGroup ' + this.altGroup);
  x.firstGroupId = this.firstGroupId;
  x.altGroup = this.altGroup;
  if (this.previousGroupId !== undefined && x.previousGroupId === undefined) x.previousGroupId = this.previousGroupId;
  return new LocPublisher(x);
};

/** A catalog entry of this alternate group (locTrack's options). */
AlternateGroup.prototype.track = function (o) {
  if (o.altGroup !== undefined && o.altGroup !== this.altGroup) throw MsfError('AlternateGroup.track: this is altGroup ' + this.altGroup);
  if (o.publisher !== undefined && o.publisher.altGroup !== this.altGroup) throw MsfError('AlternateGroup.track: the publisher is not one of this group\'s (AlternateGroup.publisher)');
  return locTrack(Object.assign({}, o, { altGroup: this.altGroup }));
};


// ═══════════════════════════════════════════════════════════════════
//  Variable substitution (§ 5.4) and MSF URLs (§ 11.1)
// ═══════════════════════════════════════════════════════════════════

var VARIABLE_VALUE = /^[A-Za-z0-9\-_+\/=.@]*$/;

/**
 * Replace %name% in every string field value (deep) with vars[name].
 * Values outside § 5.4.1's characters (alphanumerics - _ + / = . @) are
 * refused (throws). connectionURI is left alone unless opts.trustEndpoints
 * (§ 13.5: SHOULD NOT). → { value (a copy), unresolved: [names] }.
 * Validate the result afterwards (parseCatalogObject does).
 */
export function substituteVariables(value, vars, opts) {
  Object.keys(vars || {}).forEach(function (k) {
    if (typeof vars[k] !== 'string' || !VARIABLE_VALUE.test(vars[k])) throw MsfError('variable ' + k + ': its value may hold only A-Z a-z 0-9 - _ + / = . @');
  });
  var unresolved = Object.create(null), trust = opts && opts.trustEndpoints;
  function walk(v, field) {
    if (typeof v === 'string') {
      if (field === 'connectionURI' && !trust) return v;
      return v.replace(/%([^%]*)%/g, function (m, n) {
        if (vars && Object.prototype.hasOwnProperty.call(vars, n)) return vars[n];
        unresolved[n] = true;
        return m;
      });
    }
    if (Array.isArray(v)) return v.map(function (x) { return walk(x, field); });
    if (isObj(v)) { var o = {}; for (var k in v) put(o, k, walk(v[k], k)); return o; }
    return v;
  }
  return { value: walk(value, null), unresolved: Object.keys(unresolved) };
}

/**
 * Parse an MSF URL (§ 11.1): moqt://authority/path?query#msf:<namespace-
 * name>[&k=v...]. Throws on anything the grammar does not allow.
 * @returns {{ uri, https, namespace, name, params, variables, connection,
 *            ranges: { wallclock, mediatime, location }, cat }}
 *   uri        the URI without its fragment (to connect to)
 *   namespace  Track Namespace fields (strings where UTF-8, else bytes)
 *   name       the Track Name (string where UTF-8, else bytes)
 *   params     [{ name, value }] in order; variables: the first value of
 *              each name, for substituteVariables (§ 5.4.2)
 *   ranges     every range of each kind (a client processes their union)
 */
export function parseMsfUrl(uri) {
  var u = parseMoqtUri(uri);
  if (!u.fragment || u.fragment.type !== 'msf') throw MsfError('an MSF URL has an "msf:" fragment');
  var parts = u.fragment.value.split('&');
  var id = parts[0];
  if (!id || id.indexOf('?') >= 0) throw MsfError('the MSF fragment needs a namespace-name string');
  var rn;
  try { rn = parseRenderedName(id); } catch (e) { throw MsfError('the MSF fragment\'s track identifier: ' + e.message); }
  if (rn.name === null) throw MsfError('the MSF fragment names a track: namespace--name');
  var out = {
    uri: uri.slice(0, uri.indexOf('#')), https: u.https,
    namespace: rn.namespace.map(function (b) { var s = utf8(b); return s === null ? b : s; }),
    name: utf8(rn.name) === null ? rn.name : utf8(rn.name),
    params: [], variables: Object.create(null), connection: undefined, cat: undefined,
    ranges: { wallclock: [], mediatime: [], location: [] },
  };
  for (var i = 1; i < parts.length; i++) {
    var eq = parts[i].indexOf('=');
    if (eq < 1) throw MsfError('MSF fragment parameter ' + JSON.stringify(parts[i]) + ' is not name=value');
    var n = parts[i].slice(0, eq), v = parts[i].slice(eq + 1);
    out.params.push({ name: n, value: v });
    if (!Object.prototype.hasOwnProperty.call(out.variables, n)) out.variables[n] = v;
    if (n === 'wallclock-range' || n === 'mediatime-range') out.ranges[n.split('-')[0]].push(parseTimeRange(n, v));
    else if (n === 'location-range') out.ranges.location.push(parseLocationRange(v));
    else if (n === 'connection') {
      if (v !== 'q' && v !== 'wt') throw MsfError('connection is "q" or "wt"');
      if (out.connection !== undefined && out.connection !== v) throw MsfError('two different connection types');
      out.connection = v;
    } else if (n === 'cat' && out.cat === undefined) out.cat = v;
  }
  return out;
}

/**
 * A CAT (draft-ietf-moq-c4m) given as a string — the MSF URL's `cat`
 * parameter, an authInfo "cat" value — → the token to present
 * (AUTHORIZATION TOKEN, § 11.5.3): { type: CAT_TOKEN_TYPE, value: bytes }.
 * The string is Base64 (C4M § Token format; the padding may be left out,
 * as in the draft's own URL examples). Throws if it is not.
 */
export function catToken(s) {
  if (typeof s !== 'string' || !s || !/^[A-Za-z0-9+/]*={0,2}$/.test(s) || s.replace(/=+$/, '').length % 4 === 1 ||
      (/=/.test(s) && s.length % 4 !== 0)) throw MsfError('a CAT token is a Base64 string');
  var bin = atob(s.replace(/=+$/, ''));
  var out = new Uint8Array(bin.length);
  for (var i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return { type: CAT_TOKEN_TYPE, value: out };
}

function parseTimeRange(n, v) {
  var m = /^(\d+)(?:-(\d+))?$/.exec(v);
  if (!m) throw MsfError(n + ' is start[-end] in milliseconds');
  var r = { start: +m[1], end: m[2] === undefined ? null : +m[2] };
  if (r.end !== null && r.end < r.start) throw MsfError(n + ' ends before it starts');
  return r;
}

function parseLocationRange(v) {
  var m = /^(\d+)(?:\.(\d+))?(?:-(\d+)(?:\.(\d+))?)?$/.exec(v);
  if (!m) throw MsfError('location-range is G[.O][-G[.O]]');
  return { start: { group: +m[1], object: m[2] === undefined ? 0 : +m[2] },
           end: m[3] === undefined ? null : { group: +m[3], object: m[4] === undefined ? null : +m[4] } };
}

/**
 * An MSF URL for a track: base (moqt://authority/path?query, no
 * fragment), namespace (tuple of strings / bytes), name, params
 * ([{ name, value }] or { name: value }).
 */
export function buildMsfUrl(base, namespace, name, params) {
  if (base.indexOf('#') >= 0) throw MsfError('buildMsfUrl: the base has no fragment');
  var list = Array.isArray(params) ? params : Object.keys(params || {}).map(function (k) { return { name: k, value: params[k] }; });
  var url = base + '#msf:' + renderTrackName(namespace, name) + list.map(function (p) { return '&' + p.name + '=' + p.value; }).join('');
  parseMsfUrl(url);                                    // checks it
  return url;
}


// ═══════════════════════════════════════════════════════════════════
//  Multi-variant fast track switching (§ 6.3)
// ═══════════════════════════════════════════════════════════════════

/**
 * A switch from (group G, object N) of a track with keyframeSpacing S to
 * one with keyframeSpacing T is valid when (G * S + N) / T is an integer
 * — that integer is the target's Group ID (start at its object 0).
 * → the target Group ID, or null.
 *
 * The draft's formula counts groups from 0. `base` (default 0) is the
 * alternate group's common starting Group ID (§ 4.3: identical for every
 * track, +1 per group): Group IDs are counted from it, so
 * (G - base) * S + N must be a multiple of T, and the target is base + that
 * multiple / T. With base 0 this is the draft's formula exactly.
 */
export function switchTarget(S, T, G, N, base) {
  var b = base || 0, x = (G - b) * S + N;
  return x % T === 0 ? b + x / T : null;
}

/** The first valid switch point at or after (G, N): { group, object, targetGroup } (base as above). */
export function nextSwitchPoint(S, T, G, N, base) {
  var b = base || 0, k = Math.ceil(((G - b) * S + N) / T), x = k * T;
  return { group: b + Math.floor(x / S), object: x % S, targetGroup: b + k };
}


// ═══════════════════════════════════════════════════════════════════
//  CatalogPublisher
// ═══════════════════════════════════════════════════════════════════
//
//   var cat = new CatalogPublisher();
//   session.on('subscribe', function (sub) {
//     if (sub.name === 'catalog') cat.accept(sub); ...
//   });
//   cat.set({ tracks: [locTrack({...}), locTrack({...})] });
//   cat.update([{ op: 'add', tracks: [...] }]);
//
// A TrackPublisher with: publisher priority 0, the highest (the catalog
// SHOULD outrank every track it describes), every object in Subgroup 0
// (MUST), the current group cached for fills (a joiner gets the complete
// catalog plus the deltas since), and accept() held until the first set()
// (§ Initiating a broadcast: the catalog comes before any media).
//
// set() starts a group with a complete catalog; update() applies the
// operations to the current state and publishes them as a delta in the
// same group — or, past `maxDeltas` deltas in the group, publishes the
// resulting complete catalog as a new group instead (§ Delta updates:
// bound the delta processing a joiner faces).
//
// compress: false | 'track' | 'object' (MSF_COMPRESSION as a track
// property for every object, or on each object — here the complete
// catalogs, with deltas left plain). Compression is asynchronous;
// objects still go out in call order. cb(err) runs once the object is
// written.

/**
 * @param {object} opts
 *   compress      false (default) | 'track' | 'object'
 *   maxDeltas     deltas per group before a new complete catalog (default 16)
 *   namespace     the catalog track's namespace (tuple or '/'-string), so a
 *                 track naming it explicitly is the same as one inheriting it
 *   keysProtected the catalog is encrypted end-to-end (or on a channel
 *                 relays cannot see): trackBaseKey allowed (§ 13.2)
 *   firstGroupId  default Date.now() (above previousGroupId)
 *   previousGroupId  the last Group ID this catalog track had before a
 *                 restart, when known: the first group says how many IDs
 *                 were skipped (PRIOR_GROUP_ID_GAP, MSF § 6.1: SHOULD)
 */
export function CatalogPublisher(opts) {
  opts = opts || {};
  if (opts.compress && opts.compress !== 'track' && opts.compress !== 'object') {
    throw new TypeError("CatalogPublisher: compress must be false, 'track' or 'object'");
  }
  var self = this;
  var start = restartGroups(opts, 'CatalogPublisher');
  this._priorGap = start.priorGap;
  TrackPublisher.call(this, {
    firstGroupId: start.firstGroupId,
    cacheGroups: 1,
    acceptOptions: { priority: 0 },
    ready: false,
    trackProperties: function () {
      return self._compress === 'track' ? [{ type: MSF_PROPERTY.COMPRESSION, value: MSF_COMPRESSION.GZIP }] : [];
    },
  });
  this._compress = opts.compress || false;
  this._maxDeltas = opts.maxDeltas || 16;
  this._opts = { namespace: toTuple(opts.namespace), keysProtected: !!opts.keysProtected };
  this._catalog = null;
  this._deltas = 0;
  this._queue = [];          // pending publications, in order
  this._busy = false;
}
CatalogPublisher.prototype = Object.create(TrackPublisher.prototype);
CatalogPublisher.prototype.constructor = CatalogPublisher;

/** The current catalog (a copy), or null before set(). */
Object.defineProperty(CatalogPublisher.prototype, 'catalog', { get: function () { return copy(this._catalog) || null; } });

/** Publish a complete catalog as a new group. Throws if it is invalid. */
CatalogPublisher.prototype.set = function (catalog, cb) {
  var c = copy(catalog);
  if (c.version === undefined) c.version = MSF_VERSION;
  var bytes = buildCatalog(c, this._opts);          // validates
  var next = JSON.parse(UNTEXT.decode(bytes));
  var t = transitionProblems(this._catalog, next, this._opts);
  if (t.length) throw MsfError('invalid catalog update: ' + t.join('; '));
  this._catalog = next;
  this._deltas = 0;
  this._enqueue({ full: true, bytes: bytes }, cb);
};

/**
 * Change the catalog with delta operations (§ Delta update): applied to
 * the current state (throws, changing nothing, if they do not apply or
 * the result is invalid), then published — as a delta, or as a complete
 * catalog in a new group when the result needs an initDataList entry the
 * current catalog lacks (a delta carries no root field but generatedAt).
 */
CatalogPublisher.prototype.update = function (ops, cb) {
  if (!this._catalog) throw new Error('CatalogPublisher.update: set() a complete catalog first');
  var delta = JSON.parse(UNTEXT.decode(buildDelta(ops)));
  // LOC init data the operations refer to and the catalog lacks: added
  // first (buildCatalog would add it), and the result then goes out
  // complete (below).
  var start = copy(this._catalog), have = Object.create(null);
  (start.initDataList || []).forEach(function (e) { have[e.id] = true; });
  delta.deltaUpdate.forEach(function (op) {
    op.tracks.forEach(function (t) {
      if (isObj(t) && has(LOC_INIT_DATA, t.initRef) && !have[t.initRef]) { (start.initDataList = start.initDataList || []).push(copy(LOC_INIT_DATA[t.initRef])); have[t.initRef] = true; }
    });
  });
  var next = applyDelta(start, delta, this._opts);
  var full = buildCatalog(next, this._opts);        // validates the result
  var t = transitionProblems(this._catalog, next, this._opts);
  if (t.length) throw MsfError('invalid catalog update: ' + t.join('; '));
  var before = JSON.stringify(this._catalog.initDataList || []);
  this._catalog = JSON.parse(UNTEXT.decode(full));
  if (++this._deltas > this._maxDeltas || JSON.stringify(this._catalog.initDataList || []) !== before) {
    this._deltas = 0;
    this._enqueue({ full: true, bytes: full }, cb);
  } else {
    this._enqueue({ full: false, bytes: TEXT.encode(JSON.stringify(delta)) }, cb);
  }
};

// Publications go out strictly in call order, compressed or not.
CatalogPublisher.prototype._enqueue = function (job, cb) {
  job.cb = cb;
  this._queue.push(job);
  if (!this._busy) this._next();
};

CatalogPublisher.prototype._next = function () {
  var self = this;
  var job = this._queue.shift();
  if (!job) { this._busy = false; return; }
  this._busy = true;
  var zip = this._compress === 'track' || (this._compress === 'object' && job.full);
  if (!zip) return this._emit(job, job.bytes, false);
  gzip(job.bytes, function (err, out) {
    if (err) { self._busy = false; if (job.cb) job.cb(err); return self._next(); }
    self._emit(job, out, self._compress === 'object');
  });
};

CatalogPublisher.prototype._emit = function (job, payload, objectFlag) {
  if (job.full) this.startGroup();
  var props = objectFlag ? [{ type: MSF_PROPERTY.COMPRESSION, value: MSF_COMPRESSION.GZIP }] : [];
  if (this._priorGap) { props.push({ type: PROPERTY.PRIOR_GROUP_ID_GAP, value: this._priorGap }); this._priorGap = 0; }
  this.publish({ payload: payload, subgroupId: 0, properties: props });
  this.setReady();
  if (job.cb) job.cb(null);
  this._next();
};


// ═══════════════════════════════════════════════════════════════════
//  CatalogSubscriber
// ═══════════════════════════════════════════════════════════════════
//
//   subscribeCatalog(session, ['room', 'peer1'], function (err, sub) {
//     sub.on('catalog', function (catalog, info) { ... });
//   });
//
// Objects are taken in (Group, Object) order (a Reorderer merges the fill
// with live delivery). Object 0 of a group is a complete catalog and
// replaces the state; later objects of the same group are deltas applied
// to it. A delta from a group whose complete catalog we do not hold is
// ignored (§ Catalog: updates that precede the first Object of the
// latest Group MUST be ignored). An invalid object (see the header; also
// one outside Subgroup 0, or one with MSF_COMPRESSION on both the track
// and the object — § 5, § 12.1 MUST NOT) is
// rejected: 'error', the previous state is kept, and the rest of that
// group's deltas — which build on what was rejected — are ignored until
// the next complete catalog. Compressed objects (MSF_COMPRESSION on the
// track or the object) are inflated first, never beyond maxObjectBytes
// (§ 13.7: MUST bound); processing stays in order while one is inflating.
//
// Events:
//   'catalog' (catalog, { groupId, objectId, delta })   the new state
//   'warning' (message)    SHOULD-level slips in a catalog that was still
//                          used, and variables without a value (see the
//                          header)
//   'error'   (err)        an object that could not be used (skipped)

/**
 * @param {object} opts
 *   track | properties  a session Track (wired), or its Track Properties
 *   namespace      the catalog's namespace (default: the track's) — what
 *                  tracks without one inherit
 *   variables      { name: value } substituted before validation, or
 *   url            an MSF URL whose fragment parameters are the variables
 *   trustEndpoints substitute into connectionURI too
 *   auth           the authorization the catalog track is subscribed with
 *                  (subscribeCatalog sets it): update() presents it again
 *                  (MSF § 11.5.3)
 *   maxObjectBytes default 4 MB (compressed objects: decompressed size)
 *   maxDepth, maxTracks, maxWait
 */
export function CatalogSubscriber(opts) {
  if (!opts) throw new TypeError('CatalogSubscriber: options required');
  var self = this;
  this._ee = new EventEmitter();
  this._catalog = null;
  this._group = null;
  this._broken = null;           // a group whose deltas are ignored
  this._trackZip = objectCompression(opts.track ? opts.track.properties : opts.properties);
  var ns = opts.namespace !== undefined ? opts.namespace : (opts.track && opts.track.namespace ? opts.track.namespace : undefined);
  var vars = opts.variables || (opts.url ? parseMsfUrl(opts.url).variables : undefined);
  this._parse = { namespace: toTuple(ns), variables: vars, trustEndpoints: !!opts.trustEndpoints,
                  maxDepth: opts.maxDepth, maxTracks: opts.maxTracks };
  this._maxBytes = opts.maxObjectBytes || MAX_OBJECT_BYTES;
  this._auth = opts.auth;
  this._queue = [];
  this._busy = false;
  this._closed = false;
  this._badZipTimer = null;
  this._reorder = new Reorderer({ maxWait: opts.maxWait });
  this._reorder.on('object', function (o) { self._enqueue(o); });
  if (opts.track) {
    this._track = opts.track;
    this._onObj = function (o) { self.push(o); };
    this._onRange = function (r) { self._reorder.markRange(r); };
    this._onClose = function () { self.close(); };
    opts.track.on('object', this._onObj);
    opts.track.on('range', this._onRange);
    opts.track.on('close', this._onClose);
  }
  // § 12.1.1: a track compression we do not support — MUST NOT process,
  // SHOULD unsubscribe.
  if (this._trackZip !== null && this._trackZip !== MSF_COMPRESSION.NONE && this._trackZip !== MSF_COMPRESSION.GZIP) {
    var z = this._trackZip;
    this._badZipTimer = setTimeout(function () {
      self._badZipTimer = null;
      if (self._closed) return;
      self._ee.emit('error', MsfError('unsupported MSF_COMPRESSION ' + z + ' on the track: unsubscribing'));
      var t = self._track;
      self.close();
      if (t && typeof t.close === 'function') t.close();
    }, 0);
  }
}

CatalogSubscriber.prototype.on = function (ev, fn) { this._ee.on(ev, fn); return this; };
CatalogSubscriber.prototype.off = function (ev, fn) { this._ee.off(ev, fn); return this; };

/** The current catalog (a copy), or null before the first one. */
Object.defineProperty(CatalogSubscriber.prototype, 'catalog', { get: function () { return copy(this._catalog) || null; } });

/** The catalog's namespace (tuple), as tracks without one inherit it. */
Object.defineProperty(CatalogSubscriber.prototype, 'namespace', { get: function () { return this._parse.namespace; } });

CatalogSubscriber.prototype.push = function (obj) { if (!this._closed) this._reorder.push(obj); };

/**
 * REQUEST_UPDATE of the catalog subscription (Track.update's options):
 * the subscription's authorization goes with it unless o.auth is given —
 * MSF § 11.5.3: a token associated with a track MUST be in every control
 * message for it, REQUEST_UPDATE included.
 */
CatalogSubscriber.prototype.update = function (o, cb) {
  if (!this._track) throw new Error('CatalogSubscriber.update: not wired to a track');
  var x = Object.assign({}, o);
  if (x.auth === undefined && this._auth !== undefined) x.auth = this._auth;
  this._track.update(x, cb);
  return this;
};

CatalogSubscriber.prototype.close = function () {
  this._closed = true;
  if (this._badZipTimer) { clearTimeout(this._badZipTimer); this._badZipTimer = null; }
  this._reorder.close();
  this._queue = [];
  if (this._track) {
    this._track.off('object', this._onObj);
    this._track.off('range', this._onRange);
    this._track.off('close', this._onClose);
    this._track = null;
  }
};

CatalogSubscriber.prototype._enqueue = function (o) {
  this._queue.push(o);
  if (!this._busy) this._next();
};

CatalogSubscriber.prototype._next = function () {
  var self = this;
  if (this._closed) return;
  var o = this._queue.shift();
  if (!o) { this._busy = false; return; }
  this._busy = true;
  // § 5: "All catalog updates ... MUST be mapped to MOQT Subgroup 0."
  if (normU64(o.subgroupId || 0) !== 0) return this._reject(o, MsfError('catalog object ' + o.groupId + ':' + o.objectId + ' in Subgroup ' + o.subgroupId + ' (catalog updates MUST be in Subgroup 0)'));
  var zip = this._trackZip;
  var objZip = objectCompression(o.properties);
  if (objZip !== null) {
    // § 12.1: "A publisher MUST NOT use both mechanisms on the same track."
    if (this._trackZip !== null) return this._reject(o, MsfError('catalog object ' + o.groupId + ':' + o.objectId + ': MSF_COMPRESSION on both the track and the object (MUST NOT)'));
    zip = objZip;
  }
  if (zip === null || zip === MSF_COMPRESSION.NONE) {
    if (o.payload && o.payload.length > this._maxBytes) return this._reject(o, MsfError('catalog object ' + o.groupId + ':' + o.objectId + ' is larger than ' + this._maxBytes + ' bytes'));
    return this._apply(o, o.payload);
  }
  if (zip !== MSF_COMPRESSION.GZIP) return this._reject(o, MsfError('unsupported MSF_COMPRESSION ' + zip + ' on object ' + o.groupId + ':' + o.objectId));
  gunzip(o.payload, function (err, out) {
    if (self._closed) return;
    if (err) return self._reject(o, MsfError('cannot inflate catalog object ' + o.groupId + ':' + o.objectId + ': ' + err.message));
    self._apply(o, out);
  }, this._maxBytes);
};

// An unusable object: the state stays; a group whose object failed takes
// no more deltas.
CatalogSubscriber.prototype._reject = function (o, err) {
  var gid = normU64(o.groupId);
  if (this._group !== null && gid === this._group) this._broken = gid;
  this._ee.emit('error', err);
  this._next();
};

CatalogSubscriber.prototype._apply = function (o, bytes) {
  var gid = normU64(o.groupId);
  var full = normU64(o.objectId) === 0;
  // A delta whose base we do not hold (another group, or one rejected).
  if (!full && (this._group === null || gid !== this._group || this._broken === gid)) return this._next();
  try {
    var r = parseCatalogObject(bytes, this._parse);
    if (full !== !r.delta) throw MsfError('object ' + o.groupId + ':' + o.objectId + ' is ' + (r.delta ? 'a delta' : 'a complete catalog') + ' — object 0 must be complete, later objects deltas');
    var next = full ? r.catalog : applyDelta(this._catalog, r.update, this._parse);
    var warnings = r.warnings;
    if (!full) warnings = warnings.concat(checkCatalog(next, this._parse).problems);
    var t = transitionProblems(this._catalog, next, this._parse);
    if (t.length) throw MsfError('invalid catalog update: ' + t.join('; '));
    this._catalog = next;
    if (full) { this._group = gid; this._broken = null; }
    for (var i = 0; i < warnings.length; i++) this._ee.emit('warning', warnings[i]);
    this._ee.emit('catalog', copy(this._catalog), { groupId: o.groupId, objectId: o.objectId, delta: !full });
  } catch (e) {
    if (full) { this._group = gid; this._broken = gid; }   // its deltas build on what was rejected
    else this._broken = gid;
    this._ee.emit('error', e);
  }
  this._next();
};

function objectCompression(props) {
  var v = getProperty(props, MSF_PROPERTY.COMPRESSION);
  return v === undefined ? null : Number(v);
}

/**
 * Subscribe to a catalog the way MSF asks: the current group's complete
 * catalog and deltas so far (a fill — MOQT draft-23's successor to the
 * Joining FETCH that MSF § Catalog names), then live, at the highest
 * subscriber priority (0), above any media track. cb(err,
 * CatalogSubscriber).
 *   o.name  default 'catalog' (the top-level catalog's name, § Catalog);
 *   o.priority default 0;
 *   o.auth  authorization for this catalog track (a { type, value }, a
 *           registered token, or a list): sent with the SUBSCRIBE, and
 *           again with every CatalogSubscriber.update() (§ 11.5.3: in ALL
 *           control messages for that track);
 *   o.url   an MSF URL: its variables (see CatalogSubscriber), and its
 *           `cat` parameter — a CAT token (§ 11.1.1, § 11.5.2: "the
 *           subscriber extracts the token value and includes it in the
 *           appropriate MOQT message") — presented as well, after o.auth;
 *   and CatalogSubscriber's options (variables, maxObjectBytes, ...)
 */
export function subscribeCatalog(session, namespace, cb, o) {
  o = o || {};
  var auth = catalogAuth(o.auth, o.url ? parseMsfUrl(o.url).cat : undefined);
  var req = { namespace: namespace, name: o.name || CATALOG_TRACK, fill: 1,
              priority: o.priority === undefined ? 0 : o.priority };
  if (auth !== undefined) req.auth = auth;
  return session.subscribe(req, function (err, track) {
    if (err) return cb(err);
    var so = {};
    for (var k in o) if (k !== 'name' && k !== 'priority' && k !== 'auth') so[k] = o[k];
    so.track = track;
    if (auth !== undefined) so.auth = auth;
    if (so.namespace === undefined) so.namespace = namespace;
    cb(null, new CatalogSubscriber(so));
  });
}

// The authorization for one catalog subscription: the caller's, then a
// CAT given as a string (an MSF URL's `cat`, a referencing entry's
// authInfo.cat). undefined when there is none.
function catalogAuth(auth, cat) {
  var list = auth === undefined || auth === null ? [] : (Array.isArray(auth) ? auth.slice() : [auth]);
  if (cat !== undefined) list.push(catToken(cat));
  return list.length ? list : undefined;
}


// ═══════════════════════════════════════════════════════════════════
//  followCatalogs — catalogs that reference catalogs (§ 5, § 13.7)
// ═══════════════════════════════════════════════════════════════════
//
//   var tree = followCatalogs(session, ['example.com', 'live']);
//   tree.on('catalog', function (catalog, info) { info.namespace, info.name, info.depth ... });
//
// Subscribes to the top-level catalog, then to every track it lists with
// packaging "catalog" (namespace inherited as usual), and so on. A
// reference back to a catalog on the path to it is a cycle (MUST detect):
// 'warning', not followed. Depth is bounded (opts.maxDepth, default 8:
// SHOULD). A catalog referenced from two places is subscribed once. When
// no catalog references one any more, its subscription is closed.
//
// Authorization (§ 11.5.3: a token goes in every control message for its
// track): opts.auth — or opts.auth(info) for one per catalog — is
// presented on every catalog subscription; opts.url's `cat` on the
// top-level one (the track the URL names); a referenced catalog's
// authInfo "cat" (a CAT, Base64) on that one's. Other authInfo schemes
// are left to the application (opts.auth(info)).
//
// Events: 'catalog' (catalog, { namespace, name, depth, groupId, objectId,
// delta }), 'warning' (message, info), 'error' (err, info).

export function followCatalogs(session, namespace, opts) {
  return new CatalogTree(session, namespace, opts);
}

function CatalogTree(session, namespace, opts) {
  this._ee = new EventEmitter();
  this._session = session;
  this._opts = opts || {};
  this._maxDepth = this._opts.maxDepth || MAX_CATALOG_DEPTH;
  this._nodes = Object.create(null);
  this._closed = false;
  this.root = this._open(toTuple(namespace), this._opts.name || CATALOG_TRACK, 0, null, null);
}
CatalogTree.prototype.on = function (ev, fn) { this._ee.on(ev, fn); return this; };
CatalogTree.prototype.off = function (ev, fn) { this._ee.off(ev, fn); return this; };

/** Every catalog followed now: [{ namespace, name, depth, catalog }]. */
Object.defineProperty(CatalogTree.prototype, 'catalogs', { get: function () {
  var self = this;
  return Object.keys(this._nodes).map(function (k) {
    var n = self._nodes[k];
    return { namespace: n.namespace, name: n.name, depth: n.depth, catalog: n.sub ? n.sub.catalog : null };
  });
} });

CatalogTree.prototype._open = function (ns, name, depth, parent, entry) {
  var self = this, key = tupleKey(ns) + '|' + hex(name), opts = this._opts;
  var node = { key: key, namespace: ns, name: name, depth: depth, parents: Object.create(null), children: Object.create(null), sub: null, track: null, closed: false };
  if (parent) node.parents[parent.key] = true;
  this._nodes[key] = node;
  var info = function (x) { var o = { namespace: ns, name: name, depth: depth }; for (var k in x || {}) o[k] = x[k]; return o; };
  var so = {};
  for (var k in opts) if (k !== 'maxDepth' && k !== 'name' && k !== 'auth' && k !== 'url') so[k] = opts[k];
  so.name = name;
  // The URL names the top-level catalog: its `cat` goes there; its
  // variables apply to every catalog reached from it.
  if (opts.url !== undefined) {
    if (!parent) so.url = opts.url;
    else if (so.variables === undefined) so.variables = parseMsfUrl(opts.url).variables;
  }
  var auth = typeof opts.auth === 'function' ? opts.auth(info()) : opts.auth;
  var cat = entry && isObj(entry.authInfo) ? entry.authInfo.cat : undefined;
  if (cat !== undefined) {
    try { auth = catalogAuth(auth, cat); }
    catch (e) { this._ee.emit('warning', 'catalog "' + name + '": authInfo.cat is not a CAT token (Base64): not presented', info()); }
  }
  if (auth !== undefined) so.auth = auth;
  subscribeCatalog(this._session, ns, function (err, sub) {
    if (err) { self._ee.emit('error', err, info()); return; }
    if (node.closed || self._closed) { var t = sub._track; sub.close(); if (t) t.close(); return; }
    node.sub = sub;
    sub.on('warning', function (m) { self._ee.emit('warning', m, info()); });
    sub.on('error', function (e) { self._ee.emit('error', e, info()); });
    sub.on('catalog', function (c, i) {
      self._ee.emit('catalog', c, info(i));
      self._refs(node, c);
    });
  }, so);
  return node;
};

// Is `key` this node or one of its ancestors?
CatalogTree.prototype._onPath = function (node, key, seen) {
  if (node.key === key) return true;
  seen = seen || {};
  if (seen[node.key]) return false;
  seen[node.key] = true;
  for (var p in node.parents) if (this._nodes[p] && this._onPath(this._nodes[p], key, seen)) return true;
  return false;
};

CatalogTree.prototype._refs = function (node, catalog) {
  var self = this, now = {};
  (catalog.tracks || []).forEach(function (t) {
    if (!isObj(t) || t.packaging !== PACKAGING.CATALOG) return;
    var ns = trackNamespace(t, node.namespace), key = tupleKey(ns) + '|' + hex(t.name);
    if (self._onPath(node, key)) {
      if (!node.children[key]) self._ee.emit('warning', 'catalog "' + t.name + '" is a reference cycle: not followed', { namespace: node.namespace, name: node.name, depth: node.depth });
      return;
    }
    now[key] = true;
    if (node.children[key]) return;
    var child = self._nodes[key];
    if (child) { child.parents[node.key] = true; node.children[key] = true; return; }
    if (node.depth + 1 > self._maxDepth) {
      self._ee.emit('warning', 'catalog "' + t.name + '" is deeper than ' + self._maxDepth + ': not followed', { namespace: node.namespace, name: node.name, depth: node.depth });
      return;
    }
    node.children[key] = true;
    self._open(ns, t.name, node.depth + 1, node, t);
  });
  Object.keys(node.children).forEach(function (k) {
    if (now[k]) return;
    delete node.children[k];
    var c = self._nodes[k];
    if (c) { delete c.parents[node.key]; if (!Object.keys(c.parents).length) self._drop(c); }
  });
};

CatalogTree.prototype._drop = function (node) {
  var self = this;
  node.closed = true;
  delete this._nodes[node.key];
  if (node.sub) {
    var t = node.sub._track;
    node.sub.close();
    if (t && typeof t.close === 'function') t.close();
  }
  Object.keys(node.children).forEach(function (k) {
    var c = self._nodes[k];
    if (c) { delete c.parents[node.key]; if (!Object.keys(c.parents).length) self._drop(c); }
  });
};

CatalogTree.prototype.close = function () {
  this._closed = true;
  var self = this;
  Object.keys(this._nodes).forEach(function (k) { if (self._nodes[k]) self._drop(self._nodes[k]); });
};


// ═══════════════════════════════════════════════════════════════════
//  GZIP (§ Compression Signaling: every implementation MUST read it)
// ═══════════════════════════════════════════════════════════════════
//
// The platform's CompressionStream / DecompressionStream, which browsers
// and Node (18+, as globals) both have — one code path, nothing imported.
// Those APIs are Promise-based; the Promise stays in here and the caller
// gets a callback, like the rest of the library. The callback always
// runs asynchronously. gunzip stops reading, and fails, past maxBytes of
// output (§ 13.7: subscribers MUST bound the decompressed size).

export function gzipSupported() {
  return typeof DecompressionStream === 'function' && typeof CompressionStream === 'function';
}

export function gunzip(bytes, cb, maxBytes) { run(typeof DecompressionStream === 'function' ? DecompressionStream : null, bytes, cb, maxBytes); }
export function gzip(bytes, cb) { run(typeof CompressionStream === 'function' ? CompressionStream : null, bytes, cb); }

function run(Ctor, bytes, cb, maxBytes) {
  if (!Ctor) {
    setTimeout(function () { cb(new Error('gzip: CompressionStream / DecompressionStream not available')); }, 0);
    return;
  }
  var reader;
  try {
    reader = new Blob([bytes]).stream().pipeThrough(new Ctor('gzip')).getReader();
  } catch (e) {
    setTimeout(function () { cb(e); }, 0);
    return;
  }
  var chunks = [], total = 0, finished = false;
  function fail(err) {
    if (finished) return;
    finished = true;
    var e = err instanceof Error ? err : new Error(String(err));
    if (!e.message) e = new Error('gzip: invalid or truncated data');
    cb(e);
  }
  function pump() {
    reader.read().then(function (r) {
      if (finished) return;
      if (r.done) {
        finished = true;
        var out = new Uint8Array(total), at = 0;
        for (var i = 0; i < chunks.length; i++) { out.set(chunks[i], at); at += chunks[i].length; }
        cb(null, out);
        return;
      }
      total += r.value.length;
      if (maxBytes && total > maxBytes) {
        reader.cancel().then(null, function () {});
        fail(new Error('gzip: the output exceeds ' + maxBytes + ' bytes'));
        return;
      }
      chunks.push(r.value);
      pump();
    }, fail);
  }
  pump();
}
