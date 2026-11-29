/**
 * moqt/src/publisher.js — the publisher side of one track: TrackPublisher
 * (fan-out to subscribers) and TrackCache (recent groups, for fills and
 * FETCH). TrackPublisher is
 * shared by every packaging (LOC media, the MSF catalog, and the JSON
 * tracks that follow: timelines, events, logs, metrics).
 *
 * What is common to all of them:
 *
 *   - One track, many subscribers. Group and Object IDs are the track's,
 *     the same for every subscriber; each gets its own TrackWriter.
 *   - A subscriber added mid-stream starts at the next group, unless a
 *     fill gave it the current group so far — then it continues with
 *     the next object. A write a writer refuses (paused, a timed-out
 *     subgroup) moves that writer to the next group — unless it was a
 *     higher subgroup (a layer above the base, subgroupId > 0): then only
 *     that subgroup and those above it are left out for the rest of the
 *     group. limitLayers(writer, max) keeps a writer to the lower layers.
 *   - Recent groups are kept in a TrackCache to answer fills.
 *   - Group IDs start at the wall clock in ms (MSF § Group numbering:
 *     they must keep increasing across a publisher restart, and a relay
 *     or cache that saw the old IDs would otherwise drop or shadow the
 *     new ones). Object IDs count from 0 in each group, by 1.
 *   - accept(sub): answer a SUBSCRIBE — once ready(), with the track
 *     properties and Largest Object, serve the fill, add the writer.
 *     offer(req, { namespace, name }) does the same for a SUBSCRIBE_TRACKS
 *     (a PUBLISH there).
 *     fetch(fr) and trackStatus(ts) answer FETCH and TRACK_STATUS for
 *     the same track (from the cache / its state).
 *
 * A packaging builds on it (subclass): it decides what an object is and
 * when a group starts, then calls startGroup() / nextObject() / publish().
 *
 *   var tp = new TrackPublisher({ cacheGroups: 1 });
 *   session.on('subscribe', function (sub) { tp.accept(sub); });
 *   tp.startGroup();
 *   tp.publish({ payload: bytes, properties: [...] });   // ids filled in
 */

import { OBJECT_STATUS, FETCH_RANGE, REQUEST_ERROR, PUBLISH_DONE, PROPERTY, resolveLocationFilter, inLocationRange, buildDatagram, U64_MAX, normU64, cmpU64, addExact, subU64 } from './wire.js';

// datagram: 'fit' — a datagram when the whole OBJECT_DATAGRAM, with the
// largest header any subscriber's could have (an 8-byte Track Alias, the
// priority byte), fits this; the stream otherwise. What a QUIC DATAGRAM
// frame holds in the smallest packet every path allows (1200 bytes, RFC
// 9000 § 14), less packet and WebTransport framing.
export var FIT_DATAGRAM_SIZE = 1100;
var WORST_ALIAS = (BigInt(1) << BigInt(62)) - BigInt(1);   // an 8-byte varint

/**
 * @param {object} opts
 *   firstGroupId   default Date.now() (relay: 0 — the IDs are the source's)
 *   cacheGroups    groups kept for fills (default 0 = none)
 *   cacheBytes     cap on the cache (default 16 MB)
 *   trackProperties  function () → [{type, value}] for accept()
 *   acceptOptions  defaults merged into every sub.accept() (e.g. priority)
 *   ready          false: hold accept() until setReady() (default true)
 *   delivery       'subgroup' (default) | 'datagram': the Delivery Mode of
 *                  objects that do not say (obj.datagram) — one mode per
 *                  object for every subscriber (§ Objects)
 *   onNewGroup     function (): a subscriber asked for a new group (§ NEW
 *                  GROUP REQUEST). Giving it declares DYNAMIC_GROUPS 1; it is
 *                  called once per burst of requests — until the next
 *                  startGroup() — and only for requests not already met.
 *   fitDatagramSize  'fit' objects (obj.datagram 'fit'): a datagram up to this
 *                  size (default FIT_DATAGRAM_SIZE, 1100 bytes), decided once
 *                  per object for every subscriber
 *   relay          true: the objects are someone else's, passed on (a relay,
 *                  a forwarder). An ID skipped here may have been lost on the
 *                  way, not never made — so no Prior Object ID Gap / Prior
 *                  Group ID Gap is added; the ones the original publisher
 *                  set ride in obj.properties as they came. Give the IDs as
 *                  they came too: startGroup(groupId), obj.objectId.
 */
export function TrackPublisher(opts) {
  opts = opts || {};
  this._groupId = null;
  this._objectId = 0;
  this._nextGroupId = opts.firstGroupId !== undefined ? normU64(opts.firstGroupId) : (opts.relay ? 0 : Date.now());
  this._writers = [];
  this._largest = null;          // Largest Object published, cache or not
  this._propsFn = opts.trackProperties || null;
  this._acceptDefaults = opts.acceptOptions || null;
  this._ready = opts.ready !== false;
  this._waiting = [];
  this._onNewGroup = opts.onNewGroup || null;
  this._datagram = opts.delivery === 'datagram';
  this._subgroupsSeen = {};
  this._groupEnded = false;
  this._trackEnded = false;
  this._pendingGroupGap = 0;
  this._newGroupPending = false;
  this._relay = !!opts.relay;
  this._fitSize = opts.fitDatagramSize || FIT_DATAGRAM_SIZE;
  this.cache = opts.cacheGroups ? new TrackCache({ maxGroups: opts.cacheGroups, maxBytes: opts.cacheBytes, relay: this._relay }) : null;
}

/** The current group, or null before the first one. */
Object.defineProperty(TrackPublisher.prototype, 'groupId', { get: function () { return this._groupId; } });
Object.defineProperty(TrackPublisher.prototype, 'writerCount', { get: function () { return this._writers.length; } });

/** Open the next group; the next object will be object 0. */
TrackPublisher.prototype.startGroup = function (groupId) {
  if (this._trackEnded) throw new Error('TrackPublisher.startGroup: the track has ended');
  var prev = this._groupId;
  if (groupId !== undefined) {
    groupId = normU64(groupId);
    if (groupId < this._nextGroupId) throw new Error('TrackPublisher.startGroup: Group IDs only increase (next is ' + this._nextGroupId + ')');
    this._nextGroupId = groupId;
  }
  this._newGroupPending = false;
  this._subgroupsSeen = {};
  this._groupEnded = false;
  // An original publisher's group is complete once the next one starts:
  // its fetches can say End of Group (§ Fetch Object Delivery). A relay
  // knows only what the source said (END_OF_GROUP objects).
  if (prev !== null && this.cache && !this._relay) this.cache.completeGroup(prev);
  this._groupId = this._nextGroupId;
  this._nextGroupId = addExact(this._nextGroupId, 1);
  // § Prior Group ID Gap: groups skipped since the previous one of ours
  // will never exist — say so on the first object of this group.
  this._pendingGroupGap = prev !== null && this._groupId > addExact(prev, 1) ? subU64(subU64(this._groupId, prev), 1) : 0;
  this._objectId = -1;
  return this._groupId;
};

/**
 * Write one object of the current group to every writer (and the cache).
 * groupId / objectId are filled in (object IDs count from 0 by 1);
 * subgroupId defaults to 0.
 *   obj: { payload, properties, subgroupId, priority, layer }
 * @returns the object as written
 */
TrackPublisher.prototype.publish = function (obj) {
  if (this._groupId === null) throw new Error('TrackPublisher.publish: startGroup() first');
  if (this._groupEnded || this._trackEnded) throw new Error('TrackPublisher.publish: the ' + (this._trackEnded ? 'track' : 'group') + ' has ended');
  obj.groupId = this._groupId;
  var expected = this._objectId === -1 ? 0 : addExact(this._objectId, 1);
  if (obj.objectId !== undefined) {
    obj.objectId = normU64(obj.objectId);
    if (obj.objectId < expected) throw new Error('TrackPublisher.publish: Object IDs only increase (next is ' + expected + ')');
  } else {
    obj.objectId = expected;
  }
  this._objectId = obj.objectId;
  // § Objects: the Delivery Mode is the object's, the same for everyone.
  // "The Original Publisher establishes an Object's Delivery Mode by how it
  // first transmits": 'fit' is decided here, once, against a bound no one
  // subscriber's transport sets (fitDatagramSize); the cache keeps the
  // answer. A subscriber whose transport cannot carry that datagram does
  // not get it (TrackWriter drops it, droppedDatagrams), never on a stream.
  if (obj.datagram === undefined) obj.datagram = this._datagram;
  if (obj.subgroupId === undefined) obj.subgroupId = 0;
  if (obj.datagram === 'fit') obj.datagram = this._fits(obj);
  var normal = obj.status === undefined || obj.status === OBJECT_STATUS.NORMAL;
  if (normal && !this._relay) {
    // § Prior Object ID Gap / Prior Group ID Gap: what we skipped does not exist.
    var extra = [];
    if (obj.objectId > expected) extra.push({ type: PROPERTY.PRIOR_OBJECT_ID_GAP, value: subU64(obj.objectId, expected) });
    if (this._pendingGroupGap) { extra.push({ type: PROPERTY.PRIOR_GROUP_ID_GAP, value: this._pendingGroupGap }); this._pendingGroupGap = 0; }
    if (extra.length) obj.properties = (obj.properties || []).concat(extra);
  }
  // The first object of its subgroup: a writer that starts a stream with
  // it sets FIRST_OBJECT (§ Subgroups); one joining later does not — and
  // takes the subgroup's delivery timeout overrides from that first
  // object (§ SUBGROUP_DELIVERY_TIMEOUT: "ignored on any other object").
  if (!obj.datagram) {
    var firstProps = this._subgroupsSeen[obj.subgroupId];
    obj.first = !firstProps;
    if (firstProps) obj.subgroupFirstProperties = firstProps;
    else this._subgroupsSeen[obj.subgroupId] = obj.properties || [];
  }
  // Status objects mark ends; Largest Object is the largest real object.
  if (normal) this._largest = { group: obj.groupId, object: obj.objectId };
  if (this.cache) this.cache.add(obj);
  var list = this._writers.slice(), sg = obj.subgroupId || 0;
  // The object's layer: obj.layer when given (layers sharing a subgroup),
  // else its subgroup (one subgroup per layer). Not sent: the receiver
  // learns it from the payload (e.g. LOC's frame marking).
  var layer = obj.layer !== undefined ? obj.layer : sg;
  var loc = normal ? { group: obj.groupId, object: obj.objectId } : null;
  for (var i = 0; i < list.length; i++) {
    var e = list[i];
    // A writer that does not get this object still knows it was published
    // (Largest Object in its REQUEST_UPDATE_OK / PUBLISH_STATE_NOTIFY).
    var skip = obj.groupId < e.from ||
    // Layers (the higher ones built on the lower): a writer limited to the
    // lower ones, or one whose higher subgroup was refused in this group,
    // skips them — the lower ones go on.
      (e.maxLayer !== null && layer > e.maxLayer) || (sg > 0 && e.cutGroup === obj.groupId && sg >= e.cutFrom);
    if (skip) { if (loc && e.writer._noteLargest) e.writer._noteLargest(loc); continue; }
    if (e.writer.write(obj)) continue;
    if (sg > 0) {
      if (e.cutGroup !== obj.groupId || sg < e.cutFrom) { e.cutGroup = obj.groupId; e.cutFrom = sg; }
    } else e.from = addExact(obj.groupId, 1);
  }
  // § Object Status: after END_OF_GROUP nothing more of the group, after
  // END_OF_TRACK nothing at all — also when the application published the
  // status itself. (A relay passes on what comes, in the order it comes.)
  if (!this._relay && obj.status === OBJECT_STATUS.END_OF_GROUP) this._groupEnded = true;
  else if (!this._relay && obj.status === OBJECT_STATUS.END_OF_TRACK) this._trackEnded = true;
  return obj;
};

// 'fit' (see publish): would this object's OBJECT_DATAGRAM, with the
// largest header a writer could give it, be at most fitDatagramSize?
TrackPublisher.prototype._fits = function (obj) {
  var status = obj.status === undefined ? OBJECT_STATUS.NORMAL : obj.status;
  var bytes = buildDatagram({
    trackAlias: WORST_ALIAS, groupId: obj.groupId, objectId: obj.objectId, publisherPriority: 0,
    properties: obj.properties, status: status === OBJECT_STATUS.NORMAL ? undefined : status,
    endOfGroup: obj.endOfGroup, payload: obj.payload,
  });
  return bytes.length <= this._fitSize;
};

/**
 * Layers: only objects of layers up to `max` go to this writer (null: all)
 * — a writer whose path cannot carry the whole track keeps the base. An
 * object's layer is obj.layer, else its subgroup (one subgroup per layer,
 * LOC § Examples). Layers sharing one subgroup keep their order on the
 * way (one stream); in their own subgroups they may overtake each other.
 * Takes effect from the next object.
 */
TrackPublisher.prototype.limitLayers = function (writer, max) {
  for (var i = 0; i < this._writers.length; i++) {
    if (this._writers[i].writer === writer) { this._writers[i].maxLayer = max == null ? null : Number(max); return true; }
  }
  return false;
};

TrackPublisher.prototype.trackProperties = function () {
  var p = this._propsFn ? this._propsFn().slice() : [];
  if (this._onNewGroup) p.push({ type: PROPERTY.DYNAMIC_GROUPS, value: 1 });
  return p;
};

// A NEW_GROUP_REQUEST (value: largest group the subscriber knows + 1, or
// 0) — met already when it is not above the current group.
TrackPublisher.prototype._newGroupRequested = function (value) {
  if (!this._onNewGroup || this._newGroupPending) return;
  if (value !== 0 && this._groupId !== null && value <= this._groupId) return;
  this._newGroupPending = true;
  this._onNewGroup();
};

/** fn() once accept() may answer (see opts.ready / setReady()). */
TrackPublisher.prototype.ready = function (fn) {
  if (this._ready) fn();
  else this._waiting.push(fn);
};

TrackPublisher.prototype.setReady = function () {
  if (this._ready) return;
  this._ready = true;
  var w = this._waiting;
  this._waiting = [];
  for (var i = 0; i < w.length; i++) w[i]();
};

/**
 * Answer a SUBSCRIBE (the TrackWriter from on('subscribe')): once
 * ready(), sub.accept() with the track properties, Largest Object and `o`
 * (delivery, priority, timeouts…, over acceptOptions), serve its fill
 * from the cache, start writing. A subscribe cancelled while it waited
 * is dropped.
 */
TrackPublisher.prototype.accept = function (sub, o) {
  var self = this;
  this.ready(function () {
    if (sub.closed) return;
    sub.accept(self._options(o));
    if (sub.closed) return;                    // refused after all (e.g. UNSUPPORTED_EXTENSION)
    var filled = sub.fill ? self._serveFill(sub.fill, function () { return sub.openFill(); }) : null;
    self.addWriter(sub, { continueGroup: !!filled });
    if (sub.newGroupRequest !== undefined) self._newGroupRequested(sub.newGroupRequest);
  });
};

/**
 * Answer a SUBSCRIBE_TRACKS for this track (the accepted request from
 * on('subscribeTracks')): once ready(), PUBLISH the track there — o:
 * namespace, name, plus what accept() takes — with the track properties
 * and Largest Object, serve the request's fill from the cache, start
 * writing. Nothing happens when the request ended meanwhile, or does not
 * want this track (TRACK_PROPERTY_FILTER).
 */
TrackPublisher.prototype.offer = function (req, o) {
  var self = this;
  this.ready(function () {
    if (req.closed) return;
    var writer = req.publish(self._options(o));
    if (!writer) return;
    var filled = writer.fill ? self._serveFill(writer.fill, function () { return writer.openFill(); }) : null;
    self.addWriter(writer, { continueGroup: !!filled });
    if (req.newGroupRequest !== undefined) self._newGroupRequested(req.newGroupRequest);
  });
};

// One fill (§ Fill Semantics): an empty range opens no stream; with a
// cache it is served from there (groups no longer held marked Gone, or
// Unknown at a relay); without one the whole range is marked so — draft-23
// dropped the UNKNOWN_OBJECT_STATUS reset: § Object States, "a publisher
// that retains only recent history signals earlier Objects as Gone", and
// "Only the original publisher originates Gone". Returns the FetchWriter
// when served, else null.
TrackPublisher.prototype._serveFill = function (fill, open) {
  var range = resolveLocationFilter(fill.filter, this._largest, true);
  if (!range) return null;
  var fw = open();
  if (!fw) return null;                                   // paused
  if (!this.cache) {
    var kind = this._relay ? FETCH_RANGE.UNKNOWN : FETCH_RANGE.GONE;
    if (fw.descending) fw.markRange(kind, range.start.group, U64_MAX);
    // An end with no object (a whole group, before Largest Object's): to
    // that group's end, as serve() marks it.
    else fw.markRange(kind, range.end.group, range.end.object === null ? U64_MAX : range.end.object);
    fw.close();
    return null;
  }
  this.cache.serve(fill.filter, fw);
  return fw;
};

// acceptOptions, then `o`, then what the track itself says.
TrackPublisher.prototype._options = function (o) {
  var opts = {}, k;
  for (k in this._acceptDefaults || {}) opts[k] = this._acceptDefaults[k];
  for (k in o || {}) opts[k] = o[k];
  opts.properties = this.trackProperties();
  if (this._largest) opts.largest = this._largest;
  return opts;
};

/** Largest Object published so far, or null. */
Object.defineProperty(TrackPublisher.prototype, 'largest', { get: function () { return this._largest; } });

/** Answer a FETCH for this track from the cache (NOT_SUPPORTED without one), with its Track Properties. */
TrackPublisher.prototype.fetch = function (fr) {
  if (!this.cache) return fr.reject(REQUEST_ERROR.NOT_SUPPORTED, 'this track keeps no objects');
  // § REQUEST_OK: "Track Properties are populated in TRACK_STATUS_OK and FETCH_OK"
  // — with the default priority subscribers get (acceptOptions.priority), so
  // cached objects that inherit it go out with the same priority as live.
  var ok = { properties: this.trackProperties() };
  var o = this._options();
  if (o.priority !== undefined) ok.priority = o.priority;
  this.cache.serveFetch(fr, ok);
};

/** Answer a TRACK_STATUS: what SUBSCRIBE_OK would say (once ready). */
TrackPublisher.prototype.trackStatus = function (ts) {
  var self = this;
  this.ready(function () {
    if (!ts.closed) ts.accept({ largest: self._largest, properties: self.trackProperties() });
  });
};

/**
 * Start writing to a TrackWriter (an accepted subscribe, or session.publish()).
 *   o.continueGroup  it already has the current group up to now (a fill):
 *                    continue with the next object instead of the next group
 *   o.maxLayer       as limitLayers(): only layers up to this one
 */
TrackPublisher.prototype.addWriter = function (writer, o) {
  var self = this;
  var from = this._groupId === null ? this._nextGroupId
    : (o && o.continueGroup ? this._groupId : addExact(this._groupId, 1));
  this._writers.push({ writer: writer, from: from, maxLayer: o && o.maxLayer != null ? Number(o.maxLayer) : null, cutGroup: null, cutFrom: 0 });
  writer.on('close', function () { self.removeWriter(writer); });
  // A REQUEST_UPDATE that asks for a fill is served from the cache too.
  writer.on('update', function (u) {
    if (u.fill) self._serveFill(u.fill, function () { return u.openFill(); });
  });
  writer.on('newGroup', function (value) { self._newGroupRequested(value); });
};

TrackPublisher.prototype.removeWriter = function (writer) {
  for (var i = 0; i < this._writers.length; i++) {
    if (this._writers[i].writer === writer) { this._writers.splice(i, 1); return; }
  }
};

/** End the track for every subscriber (PUBLISH_DONE, default TRACK_ENDED). */
/**
 * End the current group: an END_OF_GROUP object at the next Object ID
 * (§ Object Status), then every writer ends the group's streams.
 */
TrackPublisher.prototype.endGroup = function () {
  if (this._groupId === null || this._groupEnded || this._trackEnded) return;
  var g = this._groupId;
  this.publish({ status: OBJECT_STATUS.END_OF_GROUP, payload: null });
  this._groupEnded = true;
  this._writers.forEach(function (e) { if (e.writer.endGroup) e.writer.endGroup(g); });
};

/**
 * End the track for every subscriber. With TRACK_ENDED (the default) an
 * END_OF_TRACK object goes first, at the next Location of the current
 * group (§ Object Status); PUBLISH_DONE follows. Other codes end the
 * subscriptions early, with no END_OF_TRACK.
 */
TrackPublisher.prototype.close = function (statusCode, reason) {
  var ended = statusCode === undefined || statusCode === PUBLISH_DONE.TRACK_ENDED;
  // Once only (an END_OF_TRACK published before is the end), and never by a
  // relay: § Object Status — only the Original Publisher says the track
  // ended; a relay passes on the END_OF_TRACK it received.
  if (ended && this._groupId !== null && !this._trackEnded && !this._relay) {
    if (this._groupEnded) { this._groupEnded = false; this.startGroup(); }
    this.publish({ status: OBJECT_STATUS.END_OF_TRACK, payload: null });
    this._trackEnded = true;
  }
  var list = this._writers.slice();
  this._writers = [];
  for (var i = 0; i < list.length; i++) list[i].writer.close(statusCode, reason);
};


// ═══════════════════════════════════════════════════════════════════
//  TrackCache — the last few groups of a track, served on request
// ═══════════════════════════════════════════════════════════════════
//
// The session keeps no objects once they are sent. Whoever wants to
// answer a fill (§ Fill Semantics) — and later a FETCH — keeps them
// here: an original publisher (the current GOP, so a viewer who joins
// mid-group gets a picture at once; the current catalog group), and a
// relay (everything that passes through it, served downstream).
//
//   var cache = new TrackCache({ maxGroups: 1 });
//   cache.add(obj);                       // what was written to the track
//   cache.largest                         // { group, object } — Largest Object
//   cache.serve(filter, fetchWriter)      // a range, into a FetchWriter / FetchRequest
//   cache.serveFill(sub)                  // the usual subscribe-time fill
//   cache.serveFetch(fr)                  // a FETCH
//
// Groups are evicted oldest first, by count and by bytes; the newest group
// is never evicted, but over maxBytes alone it loses its oldest objects
// (its newest one stays): what a cache no longer holds of a group it still
// has is marked GONE when served (a relay's: UNKNOWN), never left as an
// unmarked gap, which would say the objects do not exist. Objects are kept by reference —
// do not modify a payload after adding it (a relay adding objects from a
// Track copies them first: Track payloads may be views into a reused
// buffer).
//
// Serving follows § Gaps in a Fetch Stream and § Object States:
//   original publisher (default): within a cached group an absent Object
//     ID was never published (unmarked = non-existent); groups of the
//     range no longer cached are marked GONE ("a publisher that retains
//     only recent history signals earlier Objects as Gone").
//   relay (opts.relay): what passed through may have lost objects on the
//     way, so every Location not cached is marked UNKNOWN — "A relay MUST
//     NOT signal Objects as Gone unless it received that signal", and an
//     unmarked gap would say "does not exist".
// A group known to be complete (an END_OF_GROUP object, or — original
// publisher — completeGroup() once the next group started) ends with
// End of Group after its last object; the track's last object is
// followed by End of Track (§ Fetch Object Delivery: "MUST follow an
// Object known to end the Track with End of Track").

var DEFAULT_MAX_GROUPS = 1;
var DEFAULT_MAX_BYTES = 16 * 1024 * 1024;

export function TrackCache(opts) {
  opts = opts || {};
  this.maxGroups = opts.maxGroups || DEFAULT_MAX_GROUPS;
  this.maxBytes = opts.maxBytes || DEFAULT_MAX_BYTES;
  this.relay = !!opts.relay;
  this._groups = new Map();      // groupId → { objects: Map(id → obj), bytes, complete, trimmed, max, ordered }
  this._ids = [];                // the Group IDs held, ascending, from _head on
  this._head = 0;
  this._bytes = 0;
  this.largest = null;           // { group, object } — survives eviction
  this.endOfTrack = null;        // Location of END_OF_TRACK, once published
}

/** Keep one object (as written: { groupId, subgroupId, objectId, payload, properties, priority }). */
TrackCache.prototype.add = function (obj) {
  if (obj.status === OBJECT_STATUS.END_OF_TRACK) {
    // § Object Status: kept — a FETCH reaching the last object says End of Track.
    var eg = normU64(obj.groupId);
    this.endOfTrack = { group: eg, object: normU64(obj.objectId) };
    this.completeGroup(eg);
    return;
  }
  if (obj.status === OBJECT_STATUS.END_OF_GROUP) { this.completeGroup(normU64(obj.groupId)); return; }
  if (obj.status !== undefined && obj.status !== OBJECT_STATUS.NORMAL) return;
  var gid = normU64(obj.groupId), oid = normU64(obj.objectId);
  var g = this._groups.get(gid);
  if (!g) {
    if (this._groups.size && gid < this._oldest()) return;    // older than what we keep
    g = { objects: new Map(), bytes: 0, complete: false, trimmed: 0, max: -1, ordered: true };
    this._groups.set(gid, g);
    this._insertId(gid);
  }
  if (oid < g.trimmed) return;                                // part of what was let go
  var size = obj.payload ? obj.payload.length : 0;
  var old = g.objects.get(oid);
  if (old) { g.bytes -= old.payload ? old.payload.length : 0; this._bytes -= old.payload ? old.payload.length : 0; }
  else if (oid < g.max) g.ordered = false;
  if (oid > g.max) g.max = oid;
  g.objects.set(oid, obj);
  g.bytes += size;
  this._bytes += size;
  if (!this.largest || gid > this.largest.group || (gid === this.largest.group && oid > this.largest.object)) {
    this.largest = { group: gid, object: oid };
  }
  this._evict();
};

/** Group `groupId` will get no more objects: its fetches end with End of Group. */
TrackCache.prototype.completeGroup = function (groupId) {
  var g = this._groups.get(normU64(groupId));
  if (g) g.complete = true;
};

// The Group IDs held, sorted: the oldest in O(1) (a group that is not the
// newest goes in by binary search).
TrackCache.prototype._oldest = function () {
  return this._head < this._ids.length ? this._ids[this._head] : null;
};
TrackCache.prototype._insertId = function (gid) {
  var ids = this._ids;
  if (this._head === ids.length || gid > ids[ids.length - 1]) { ids.push(gid); return; }
  var lo = this._head, hi = ids.length;
  while (lo < hi) { var mid = (lo + hi) >> 1; if (ids[mid] < gid) lo = mid + 1; else hi = mid; }
  ids.splice(lo, 0, gid);
};

TrackCache.prototype._evict = function () {
  while (this._groups.size > 1 && (this._groups.size > this.maxGroups || this._bytes > this.maxBytes)) {
    var id = this._ids[this._head++];
    this._bytes -= this._groups.get(id).bytes;
    this._groups.delete(id);
  }
  if (this._head > 1024 && this._head * 2 > this._ids.length) { this._ids = this._ids.slice(this._head); this._head = 0; }
  // One group left and still too large: its oldest objects go.
  if (this._bytes > this.maxBytes && this._groups.size === 1) this._trim(this._groups.get(this._oldest()));
};

TrackCache.prototype._trim = function (g) {
  while (this._bytes > this.maxBytes && g.objects.size > 1) {
    var oid;
    if (g.ordered) oid = g.objects.keys().next().value;
    else { oid = null; g.objects.forEach(function (o, k) { if (oid === null || k < oid) oid = k; }); }
    var o = g.objects.get(oid), n = o.payload ? o.payload.length : 0;
    g.objects.delete(oid);
    g.bytes -= n;
    this._bytes -= n;
    g.trimmed = addExact(oid, 1);
  }
};

/** Forget everything (e.g. the track restarted). Largest Object stays. */
TrackCache.prototype.clear = function () {
  this._groups.clear();
  this._ids = [];
  this._head = 0;
  this._bytes = 0;
};

var MAX_OBJECT = U64_MAX;   // "to the end of the group" in a marker

/**
 * Write the objects a Location filter selects (fetch rules: up to Largest
 * Object) into a FetchWriter, then close it.
 */
TrackCache.prototype.serve = function (filter, fw) {
  var range = resolveLocationFilter(filter, this.largest, true);
  if (!range) { fw.close(); return; }
  var self = this, relay = this.relay;
  var ids = [];
  this._groups.forEach(function (g, id) { if (id >= range.start.group && id <= range.end.group) ids.push(id); });
  var descending = fw.descending;
  ids.sort(function (a, b) { return descending ? cmpU64(b, a) : cmpU64(a, b); });
  var missing = relay ? FETCH_RANGE.UNKNOWN : FETCH_RANGE.GONE;
  var eot = this.endOfTrack;
  var endObject = range.end.object === null ? MAX_OBJECT : range.end.object;

  // Where the stream stands: the Location of the last entry (object Infinity
  // after End of Group), null before the first one.
  var last = null;
  // The Location just before {g, o} in stream order, or null if none.
  function before(g, o) {
    if (o > 0) return { group: g, object: subU64(o, 1) };
    if (!descending && g === 0) return null;
    var pg = descending ? addExact(g, 1) : subU64(g, 1);
    return { group: pg, object: MAX_OBJECT };
  }
  function covered(loc) {                    // has the stream reached loc?
    if (!loc) return true;
    if (last === null) {
      var first = descending ? { group: range.end.group, object: 0 } : range.start;
      return descending ? (loc.group > first.group || (loc.group === first.group && loc.object < first.object))
                        : (loc.group < first.group || (loc.group === first.group && loc.object < first.object));
    }
    if (loc.group === last.group) return loc.object <= last.object;
    return descending ? loc.group > last.group : loc.group < last.group;
  }
  // A relay marks every uncached Location before {g, o} UNKNOWN.
  function upTo(g, o) {
    var b = before(g, o);
    if (!relay || covered(b)) return;
    fw.markRange(FETCH_RANGE.UNKNOWN, b.group, b.object);
    last = b;
  }

  // Ascending, the groups we no longer hold come first.
  if (!descending && !relay) {
    var firstHeld = ids.length ? ids[0] : null;
    var lastMissing = firstHeld === null ? range.end.group : (firstHeld === 0 ? -1 : subU64(firstHeld, 1));
    if (lastMissing >= range.start.group) {
      var to = firstHeld === null ? endObject : MAX_OBJECT;
      fw.markRange(missing, lastMissing, to);
      last = { group: lastMissing, object: to };
    }
  }
  for (var i = 0; i < ids.length; i++) {
    var g = this._groups.get(ids[i]), objs = [], maxId = -1;
    g.objects.forEach(function (o, oid) {
      if (oid > maxId) maxId = oid;
      if (inLocationRange(range, ids[i], oid)) objs.push(o);
    });
    objs.sort(function (a, b) { return cmpU64(a.objectId, b.objectId); });
    // The oldest objects of this group were let go (maxBytes): Gone, not
    // an unmarked gap (a relay's upTo() marks them Unknown below).
    var from = ids[i] === range.start.group ? range.start.object : 0;
    if (!relay && g.trimmed > from && objs.length && !covered({ group: ids[i], object: subU64(g.trimmed, 1) })) {
      var trimTo = subU64(g.trimmed, 1);
      fw.markRange(missing, ids[i], trimTo);
      last = { group: ids[i], object: trimTo };
    }
    for (var j = 0; j < objs.length; j++) {
      var oid2 = normU64(objs[j].objectId);
      upTo(ids[i], oid2);
      fw.write(objs[j]);
      last = { group: ids[i], object: oid2 };
      if (eot && self.largest && ids[i] === self.largest.group && oid2 === self.largest.object) {
        fw.markEndOfTrack();                 // the track's last object
        last = { group: ids[i], object: MAX_OBJECT };
      } else if (g.complete && oid2 === maxId) {
        fw.markEndOfGroup();                 // the group's last object
        last = { group: ids[i], object: MAX_OBJECT };
      }
    }
    // Descending, the rest of a group still being written comes before the
    // older groups: not yet produced — Unknown, not the "does not exist"
    // an unmarked gap would say.
    if (descending && !relay && !g.complete && objs.length && !(last && last.object === MAX_OBJECT)) {
      fw.markRange(FETCH_RANGE.UNKNOWN, ids[i], MAX_OBJECT);
      last = { group: ids[i], object: MAX_OBJECT };
    }
  }
  if (!descending) {
    // A relay: what is left up to the end of the range is unknown.
    if (relay && endObject < MAX_OBJECT) upTo(range.end.group, addExact(endObject, 1));
    else if (relay && !covered({ group: range.end.group, object: MAX_OBJECT })) fw.markRange(FETCH_RANGE.UNKNOWN, range.end.group, MAX_OBJECT);
  } else {
    // Descending, the groups we no longer hold come last (oldest).
    var lowest = ids.length ? ids[ids.length - 1] : addExact(range.end.group, 1);
    if (relay) {
      if (!covered({ group: range.start.group, object: MAX_OBJECT })) fw.markRange(FETCH_RANGE.UNKNOWN, range.start.group, MAX_OBJECT);
    } else if (lowest > range.start.group) {
      // The rest of the last group held is known not to exist (unless End
      // of Group or the marker above said so already). Then the groups gone.
      if (ids.length && !(last && last.group === lowest && last.object === MAX_OBJECT)) {
        fw.markRange(FETCH_RANGE.NONEXISTENT, lowest, MAX_OBJECT);
      }
      fw.markRange(missing, range.start.group, MAX_OBJECT);
    }
  }
  fw.close();
};

/** Does `filter` select anything already published (fetch rules)? */
TrackCache.prototype.hasRange = function (filter) {
  return !!resolveLocationFilter(filter, this.largest, true);
};

/**
 * Answer a FETCH (§ Fetch): INVALID_RANGE when nothing was published or
 * the range starts after Largest Object; otherwise FETCH_OK — with
 * LARGEST_OBJECT when Largest Object is within the requested range ("the
 * publisher MUST include the LARGEST_OBJECT parameter") — and the objects.
 */
TrackCache.prototype.serveFetch = function (fr, o) {
  var range = resolveLocationFilter(fr.filter, this.largest, true);
  if (!range) return fr.reject(REQUEST_ERROR.INVALID_RANGE, this.largest ? 'the range starts after Largest Object' : 'nothing published');
  var asked = resolveLocationFilter(fr.filter, this.largest, false);
  var L = this.largest, e = asked.end;
  var within = !e || e.group > L.group || (e.group === L.group && (e.object === null || e.object >= L.object));
  var ok = {};
  for (var k in o || {}) ok[k] = o[k];
  if (within) ok.largest = { group: L.group, object: L.object };
  this.serve(fr.filter, fr.accept(ok));
};

/**
 * The subscribe-time fill: after sub.accept(), serve sub.fill's range.
 * Returns the FetchWriter, or null when no fill stream was opened.
 */
TrackCache.prototype.serveFill = function (sub) {
  // § Joining an Ongoing Track: an empty fill range opens no stream.
  if (!sub.fill || !this.hasRange(sub.fill.filter)) return null;
  var fw = sub.openFill();
  if (!fw) return null;
  this.serve(sub.fill.filter, fw);
  return fw;
};
