/**
 * moqt/src/msf.js — the MSF catalog (draft-ietf-moq-msf, editor's copy
 * of 2026-08, catalog version "draft-01").
 *
 * The catalog is a track named "catalog" whose objects are JSON: object 0
 * of each group is a complete catalog, later objects of the group are
 * delta updates (MSF § Catalog). It tells a subscriber which tracks exist
 * and how to decode them — the codec string LOC does not carry.
 *
 * Three parts:
 *   pure        parseCatalogObject / buildCatalog / buildDelta /
 *               applyDelta / validateCatalog / locTrack
 *   CatalogPublisher   a TrackPublisher: set() a complete catalog,
 *                      update() with delta operations; fills joiners
 *   CatalogSubscriber  Track objects → the current catalog, in order,
 *                      gzip handled
 *
 * Extensions (variable substitution, timelines, events, logs, metrics,
 * authorization) build on this: unknown fields pass through untouched
 * (a parser MUST ignore fields it does not understand), and their tracks
 * reuse TrackPublisher / gzip the same way.
 */

import EventEmitter from './events.js';
import { TrackPublisher } from './publisher.js';
import { Reorderer } from './reorder.js';
import { PROPERTY, renderNamespace, getProperty } from './wire.js';

export var MSF_VERSION = 'draft-01';
// "draft-01" (the convention the draft states and its examples now use)
// and "1" (what the published draft-01 examples showed).
var KNOWN_VERSIONS = { 'draft-01': true, '1': true };

export var CATALOG_TRACK = 'catalog';

// § MSF Properties
export var MSF_PROPERTY = { COMPRESSION: 0x78 };
export var MSF_COMPRESSION = { NONE: 0, GZIP: 1 };

export var PACKAGING = {
  LOC: 'loc', MEDIA_TIMELINE: 'mediatimeline', EVENT_TIMELINE: 'eventtimeline',
  MOQLOG: 'moqlog', MOQMETRICS: 'moqmetrics', CATALOG: 'catalog',
};

// § Initialization properties. A LOC track's init data: video config may
// change (resolution) so it rides on the first object of every group;
// audio config is fixed, so it is a track property. locTrack() points
// tracks at these; buildCatalog() adds the entries a catalog refers to.
export var LOC_INIT_DATA = {
  'loc-video': { id: 'loc-video', type: 'object-property', data: hexType(PROPERTY.VIDEO_CONFIG) },
  'loc-audio': { id: 'loc-audio', type: 'track-property', data: hexType(PROPERTY.AUDIO_CONFIG) },
};

// "The Track property type in hex notation": '0x0D'.
function hexType(t) { var h = t.toString(16).toUpperCase(); return '0x' + (h.length < 2 ? '0' : '') + h; }

var ROOT_FIELDS = ['version', 'generatedAt', 'isComplete', 'tracks', 'publishTracks', 'deltaUpdate', 'initDataList'];
var MEDIA_ROLES = { video: true, audio: true, audiodescription: true, signlanguage: true };
var AUDIO_ROLES = { audio: true, audiodescription: true };
var TEXT = new TextEncoder();
var UNTEXT = new TextDecoder();

function MsfError(message) {
  var e = new Error('MSF: ' + message);
  e.name = 'MsfError';
  return e;
}

function copy(v) { return v === undefined ? undefined : JSON.parse(JSON.stringify(v)); }
// A track without a namespace inherits the catalog track's (§ Track
// namespace), so with `ns` — the catalog's namespace as the catalog
// writes namespaces — an explicit equal one names the same track. How a
// catalog writes a namespace tuple as a string is not defined; MOQT's
// recommended rendering (renderNamespace) is the default.
function key(t, ns) {
  var n = t.namespace === undefined ? ns : t.namespace;
  return (n === undefined ? '' : String(n)) + '\u0000' + t.name;
}
function isObj(v) { return v !== null && typeof v === 'object' && !Array.isArray(v); }


// ═══════════════════════════════════════════════════════════════════
//  Pure
// ═══════════════════════════════════════════════════════════════════

/**
 * MUST-level problems of a complete catalog, as strings (empty = valid).
 * Builders refuse to emit a catalog with any; parsers report them as
 * warnings and keep going, so one sloppy field elsewhere does not cost
 * a subscriber the whole catalog.
 */
export function validateCatalog(cat) {
  var p = [];
  if (!isObj(cat)) return ['catalog is not a JSON object'];
  if (typeof cat.version !== 'string') p.push('version (string) is required');
  if (!Array.isArray(cat.tracks)) { p.push('tracks (array) is required'); return p; }
  if (cat.isComplete === false) p.push('isComplete must be omitted rather than false');
  var seen = {};
  cat.tracks.forEach(function (t, i) { validateTrack(t, 'tracks[' + i + ']', p, seen); });
  if (cat.publishTracks !== undefined) {
    if (!Array.isArray(cat.publishTracks)) p.push('publishTracks must be an array');
    else cat.publishTracks.forEach(function (t, i) { validateTrack(t, 'publishTracks[' + i + ']', p, {}); });
  }
  var ids = {};
  if (cat.initDataList !== undefined) {
    if (!Array.isArray(cat.initDataList)) p.push('initDataList must be an array');
    else cat.initDataList.forEach(function (e, i) {
      if (!isObj(e) || typeof e.id !== 'string' || typeof e.type !== 'string' || typeof e.data !== 'string') {
        p.push('initDataList[' + i + '] needs string id, type and data');
      } else ids[e.id] = true;
    });
  }
  cat.tracks.forEach(function (t, i) {
    if (isObj(t) && t.initRef !== undefined && !ids[t.initRef]) p.push('tracks[' + i + '].initRef "' + t.initRef + '" is not in initDataList');
  });
  return p;
}

function validateTrack(t, at, p, seen) {
  if (!isObj(t)) { p.push(at + ' is not an object'); return; }
  if (typeof t.name !== 'string' || !t.name) p.push(at + '.name (string) is required');
  if (typeof t.packaging !== 'string') p.push(at + '.packaging (string) is required');
  if (typeof t.isLive !== 'boolean') p.push(at + '.isLive (boolean) is required');
  if (typeof t.name === 'string') {
    if (seen[key(t)]) p.push(at + '.name "' + t.name + '" is not unique in its namespace');
    seen[key(t)] = true;
  }
  var media = MEDIA_ROLES[t.role] || t.packaging === PACKAGING.LOC;
  if (media && typeof t.codec !== 'string') p.push(at + '.codec is required for a media track');
  if (media && typeof t.bitrate !== 'number') p.push(at + '.bitrate is required for a media track');
  if (AUDIO_ROLES[t.role]) {
    if (typeof t.samplerate !== 'number') p.push(at + '.samplerate is required for an audio track');
    if (typeof t.channelConfig !== 'string') p.push(at + '.channelConfig (string) is required for an audio track');
  }
  if ((t.packaging === PACKAGING.EVENT_TIMELINE) !== (t.eventType !== undefined)) {
    p.push(at + '.eventType is required with, and only with, eventtimeline packaging');
  }
  if (t.targetLatency !== undefined && t.buffers !== undefined) p.push(at + ': targetLatency and buffers are exclusive');
}

/**
 * Bytes of one catalog object, complete or delta (after decompression)
 * → { delta: false, catalog, warnings } | { delta: true, update, warnings }.
 * Throws for what cannot be used at all: not JSON, an unknown version
 * (MUST NOT parse), no tracks array, a malformed delta.
 */
export function parseCatalogObject(bytes) {
  var v;
  try { v = JSON.parse(typeof bytes === 'string' ? bytes : UNTEXT.decode(bytes)); }
  catch (e) { throw MsfError('catalog object is not JSON: ' + e.message); }
  if (!isObj(v)) throw MsfError('catalog object is not a JSON object');
  if (v.deltaUpdate !== undefined) {
    var warnings = [];
    checkDelta(v);
    ROOT_FIELDS.forEach(function (f) {
      if (f !== 'deltaUpdate' && f !== 'generatedAt' && v[f] !== undefined) warnings.push('delta update carries root field ' + f);
    });
    return { delta: true, update: v, warnings: warnings };
  }
  if (typeof v.version !== 'string' || !KNOWN_VERSIONS[v.version]) {
    throw MsfError('catalog version ' + JSON.stringify(v.version) + ' is not one we understand');
  }
  if (!Array.isArray(v.tracks)) throw MsfError('catalog has no tracks array');
  return { delta: false, catalog: v, warnings: validateCatalog(v) };
}

function checkDelta(d) {
  if (!Array.isArray(d.deltaUpdate) || !d.deltaUpdate.length) throw MsfError('deltaUpdate must be a non-empty array');
  if (typeof d.generatedAt !== 'number') throw MsfError('a delta update must carry generatedAt');
  d.deltaUpdate.forEach(function (op, i) {
    if (!isObj(op) || !Array.isArray(op.tracks)) throw MsfError('deltaUpdate[' + i + '] needs op and tracks');
    if (['add', 'remove', 'clone', 'update'].indexOf(op.op) < 0) throw MsfError('deltaUpdate[' + i + '].op ' + JSON.stringify(op.op) + ' is unknown');
  });
}

/**
 * Apply a delta update (§ Delta updates): operations in order, each on
 * the result of the previous one. All or nothing — the first operation
 * that cannot apply throws, and the input is never modified.
 *   opts.namespace  the catalog track's namespace as a string (see key())
 */
export function applyDelta(catalog, delta, opts) {
  checkDelta(delta);
  var ns = opts && opts.namespace;
  var cat = copy(catalog);
  delta.deltaUpdate.forEach(function (op, i) {
    var where = 'deltaUpdate[' + i + '] (' + op.op + ')';
    op.tracks.forEach(function (t) {
      if (!isObj(t)) throw MsfError(where + ': track entry is not an object');
      // update names its target with parentName (§ Delta update) — the
      // draft's own example uses name; both are accepted.
      var byParent = op.op === 'clone' || (op.op === 'update' && t.parentName !== undefined);
      var ref = { name: byParent ? t.parentName : t.name,
                  namespace: byParent ? t.parentNamespace : t.namespace };
      if (typeof ref.name !== 'string') throw MsfError(where + ': ' + (op.op === 'add' || op.op === 'remove' ? 'name' : 'parentName') + ' is required');
      var idx = indexOf(cat.tracks, ref, ns);
      switch (op.op) {
        case 'add':
          if (idx >= 0) throw MsfError(where + ': track "' + t.name + '" already exists');
          cat.tracks.push(copy(t));
          break;
        case 'remove':
          for (var k in t) if (k !== 'name' && k !== 'namespace') throw MsfError(where + ': remove takes only name and namespace');
          if (idx < 0) throw MsfError(where + ': no track "' + t.name + '"');
          cat.tracks.splice(idx, 1);
          break;
        case 'clone': {
          if (idx < 0) throw MsfError(where + ': no parent track "' + t.parentName + '"');
          var c = copy(cat.tracks[idx]);
          for (var f in t) if (f !== 'parentName' && f !== 'parentNamespace') c[f] = copy(t[f]);
          if (typeof t.name !== 'string') throw MsfError(where + ': a clone needs a new name');
          if (indexOf(cat.tracks, c, ns) >= 0) throw MsfError(where + ': track "' + c.name + '" already exists');
          cat.tracks.push(c);
          break;
        }
        case 'update': {
          if (idx < 0) throw MsfError(where + ': no parent track "' + t.parentName + '"');
          for (var u in t) {
            if (u === 'parentName' || u === 'parentNamespace') continue;
            if (u === 'name' || u === 'namespace') {
              if (byParent) throw MsfError(where + ': update cannot rename a track');
              continue;                                   // the target, in the example's form
            }
            cat.tracks[idx][u] = copy(t[u]);
          }
          break;
        }
      }
    });
  });
  return cat;
}

function indexOf(tracks, ref, ns) {
  var k = key(ref, ns);
  for (var i = 0; i < tracks.length; i++) if (key(tracks[i], ns) === k) return i;
  return -1;
}

/**
 * A complete catalog → bytes. Strict: refuses what validateCatalog finds.
 * Adds the LOC_INIT_DATA entries the tracks refer to, and writes
 * initDataList after tracks (§ Initialization Data List: MUST).
 */
export function buildCatalog(cat) {
  var c = copy(cat);
  if (c.version === undefined) c.version = MSF_VERSION;
  var list = c.initDataList ? c.initDataList.slice() : [];
  var have = {};
  list.forEach(function (e) { have[e.id] = true; });
  (c.tracks || []).forEach(function (t) {
    if (t && LOC_INIT_DATA[t.initRef] && !have[t.initRef]) { list.push(copy(LOC_INIT_DATA[t.initRef])); have[t.initRef] = true; }
  });
  var problems = validateCatalog(Object.assign({}, c, { initDataList: list.length ? list : undefined }));
  if (problems.length) throw MsfError('invalid catalog: ' + problems.join('; '));
  var out = {};
  Object.keys(c).forEach(function (k) { if (k !== 'initDataList') out[k] = c[k]; });   // tracks first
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
 *                    sampleRate, numberOfChannels)
 *   o.config         the encoder's configure() options (bitrate,
 *                    framerate, width, height — used when the decoder
 *                    config lacks them)
 *   anything else    copied as is (renderGroup, altGroup, lang, label,
 *                    namespace, temporalId, ...)
 */
export function locTrack(o) {
  var dc = o.decoderConfig || {}, ec = o.config || {};
  var t = {};
  for (var k in o) if (k !== 'kind' && k !== 'decoderConfig' && k !== 'config') t[k] = o[k];
  t.packaging = PACKAGING.LOC;
  if (t.isLive === undefined) t.isLive = true;
  if (t.role === undefined) t.role = o.kind;
  if (t.codec === undefined && (dc.codec || ec.codec)) t.codec = dc.codec || ec.codec;
  if (t.bitrate === undefined && ec.bitrate !== undefined) t.bitrate = ec.bitrate;
  if (o.kind === 'video') {
    var w = dc.displayAspectWidth || dc.codedWidth || ec.width, h = dc.displayAspectHeight || dc.codedHeight || ec.height;
    if (t.width === undefined && w) t.width = w;
    if (t.height === undefined && h) t.height = h;
    if (t.framerate === undefined && ec.framerate) t.framerate = ec.framerate;
    if (t.initRef === undefined) t.initRef = 'loc-video';
  } else if (o.kind === 'audio') {
    if (t.samplerate === undefined && (dc.sampleRate || ec.sampleRate)) t.samplerate = dc.sampleRate || ec.sampleRate;
    if (t.channelConfig === undefined && (dc.numberOfChannels || ec.numberOfChannels)) t.channelConfig = String(dc.numberOfChannels || ec.numberOfChannels);
    if (t.initRef === undefined) t.initRef = 'loc-audio';
  }
  return t;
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
// A TrackPublisher with: publisher priority 0 (the catalog SHOULD outrank
// every track it describes), the current group cached for fills (a
// joiner gets the complete catalog plus the deltas since), and accept()
// held until the first set() (§ Initiating a broadcast: the catalog comes
// before any media).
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
 *   compress     false (default) | 'track' | 'object'
 *   maxDeltas    deltas per group before a new complete catalog (default 16)
 *   namespace    the catalog track's namespace (tuple or string), so a
 *                track naming it explicitly matches one that inherits it
 *   firstGroupId default Date.now()
 */
export function CatalogPublisher(opts) {
  opts = opts || {};
  if (opts.compress && opts.compress !== 'track' && opts.compress !== 'object') {
    throw new TypeError("CatalogPublisher: compress must be false, 'track' or 'object'");
  }
  var self = this;
  TrackPublisher.call(this, {
    firstGroupId: opts.firstGroupId,
    cacheGroups: 1,
    acceptOptions: { priority: 0 },
    ready: false,
    trackProperties: function () {
      return self._compress === 'track' ? [{ type: MSF_PROPERTY.COMPRESSION, value: MSF_COMPRESSION.GZIP }] : [];
    },
  });
  this._compress = opts.compress || false;
  this._maxDeltas = opts.maxDeltas || 16;
  this._ns = Array.isArray(opts.namespace) ? renderNamespace(opts.namespace) : opts.namespace;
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
  var bytes = buildCatalog(c);                      // validates
  this._catalog = JSON.parse(UNTEXT.decode(bytes));
  this._deltas = 0;
  this._enqueue({ full: true, bytes: bytes }, cb);
};

/**
 * Change the catalog with delta operations (§ Delta update): applied to
 * the current state (throws, changing nothing, if they do not apply or
 * the result is invalid), then published.
 */
CatalogPublisher.prototype.update = function (ops, cb) {
  if (!this._catalog) throw new Error('CatalogPublisher.update: set() a complete catalog first');
  var delta = { deltaUpdate: copy(ops), generatedAt: Date.now() };
  var next = applyDelta(this._catalog, delta, { namespace: this._ns });
  var full = buildCatalog(next);                    // validates the result
  this._catalog = JSON.parse(UNTEXT.decode(full));
  if (++this._deltas > this._maxDeltas) {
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
  this.publish({ payload: payload,
                 properties: objectFlag ? [{ type: MSF_PROPERTY.COMPRESSION, value: MSF_COMPRESSION.GZIP }] : [] });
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
// latest Group MUST be ignored). Compressed objects (MSF_COMPRESSION on
// the track or the object) are inflated first; processing stays in order
// while one is inflating.
//
// Events:
//   'catalog' (catalog, { groupId, objectId, delta })   the new state
//   'warning' (message)    MUST-level problems in a catalog that was
//                          still usable
//   'error'   (err)        an object that could not be used (skipped,
//                          the previous state is kept)

export function CatalogSubscriber(opts) {
  if (!opts) throw new TypeError('CatalogSubscriber: options required');
  var self = this;
  this._ee = new EventEmitter();
  this._catalog = null;
  this._group = null;
  this._trackZip = objectCompression(opts.track ? opts.track.properties : opts.properties);
  this._ns = opts.namespace !== undefined ? opts.namespace
    : (opts.track && opts.track.namespace ? renderNamespace(opts.track.namespace) : undefined);
  this._queue = [];
  this._busy = false;
  this._closed = false;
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
}

CatalogSubscriber.prototype.on = function (ev, fn) { this._ee.on(ev, fn); return this; };
CatalogSubscriber.prototype.off = function (ev, fn) { this._ee.off(ev, fn); return this; };

/** The current catalog (a copy), or null before the first one. */
Object.defineProperty(CatalogSubscriber.prototype, 'catalog', { get: function () { return copy(this._catalog) || null; } });

CatalogSubscriber.prototype.push = function (obj) { this._reorder.push(obj); };

CatalogSubscriber.prototype.close = function () {
  this._closed = true;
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
  var zip = this._trackZip;
  var objZip = objectCompression(o.properties);
  if (objZip !== null) {
    if (this._trackZip !== null) this._ee.emit('warning', 'MSF_COMPRESSION on both the track and an object');
    zip = objZip;
  }
  if (zip === null || zip === MSF_COMPRESSION.NONE) return this._apply(o, o.payload);
  if (zip !== MSF_COMPRESSION.GZIP) {
    this._ee.emit('error', MsfError('unsupported MSF_COMPRESSION ' + zip + ' on object ' + o.groupId + ':' + o.objectId));
    return this._next();
  }
  gunzip(o.payload, function (err, out) {
    if (err) { self._ee.emit('error', MsfError('cannot inflate catalog object ' + o.groupId + ':' + o.objectId + ': ' + err.message)); return self._next(); }
    self._apply(o, out);
  });
};

CatalogSubscriber.prototype._apply = function (o, bytes) {
  try {
    var r = parseCatalogObject(bytes);
    var full = Number(o.objectId) === 0;
    if (full !== !r.delta) throw MsfError('object ' + o.groupId + ':' + o.objectId + ' is ' + (r.delta ? 'a delta' : 'a complete catalog') + ' — object 0 must be complete, later objects deltas');
    if (full) {
      this._catalog = r.catalog;
      this._group = o.groupId;
    } else {
      if (this._group === null || o.groupId !== this._group) { this._next(); return; }   // its complete catalog is not ours
      this._catalog = applyDelta(this._catalog, r.update, { namespace: this._ns });
    }
    for (var i = 0; i < r.warnings.length; i++) this._ee.emit('warning', r.warnings[i]);
    this._ee.emit('catalog', copy(this._catalog), { groupId: o.groupId, objectId: o.objectId, delta: !full });
  } catch (e) {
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
 * catalog and deltas so far (fill), then live, at a subscriber priority
 * above any media track (0). cb(err, CatalogSubscriber).
 *   o.name  default 'catalog'; o.priority default 0; o.maxWait
 */
export function subscribeCatalog(session, namespace, cb, o) {
  o = o || {};
  return session.subscribe({ namespace: namespace, name: o.name || CATALOG_TRACK, fill: 1,
                             priority: o.priority === undefined ? 0 : o.priority }, function (err, track) {
    if (err) return cb(err);
    cb(null, new CatalogSubscriber({ track: track, maxWait: o.maxWait }));
  });
}


// ═══════════════════════════════════════════════════════════════════
//  GZIP (§ Compression Signaling: every implementation MUST read it)
// ═══════════════════════════════════════════════════════════════════
//
// The platform's CompressionStream / DecompressionStream, which browsers
// and Node (18+, as globals) both have — one code path, nothing imported.
// Those APIs are Promise-based; the Promise stays in here and the caller
// gets a callback, like the rest of the library. The callback always
// runs asynchronously.

export function gzipSupported() {
  return typeof DecompressionStream === 'function' && typeof CompressionStream === 'function';
}

export function gunzip(bytes, cb) { run(typeof DecompressionStream === 'function' ? DecompressionStream : null, bytes, cb); }
export function gzip(bytes, cb) { run(typeof CompressionStream === 'function' ? CompressionStream : null, bytes, cb); }

function run(Ctor, bytes, cb) {
  if (!Ctor) {
    setTimeout(function () { cb(new Error('gzip: CompressionStream / DecompressionStream not available')); }, 0);
    return;
  }
  var stream;
  try {
    stream = new Blob([bytes]).stream().pipeThrough(new Ctor('gzip'));
  } catch (e) {
    setTimeout(function () { cb(e); }, 0);
    return;
  }
  new Response(stream).arrayBuffer().then(
    function (buf) { cb(null, new Uint8Array(buf)); },
    function (err) {
      var e = err instanceof Error ? err : new Error(String(err));
      if (!e.message) e = new Error('gzip: invalid or truncated data');
      cb(e);
    }
  );
}
