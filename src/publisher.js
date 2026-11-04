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
 *     subgroup) moves that writer to the next group.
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

import { OBJECT_STATUS, FETCH_RANGE, REQUEST_ERROR, STREAM_RESET, PUBLISH_DONE, PROPERTY, resolveLocationFilter, inLocationRange } from './wire.js';

/**
 * @param {object} opts
 *   firstGroupId   default Date.now()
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
 */
export function TrackPublisher(opts) {
  opts = opts || {};
  this._groupId = null;
  this._objectId = 0;
  this._nextGroupId = opts.firstGroupId !== undefined ? opts.firstGroupId : Date.now();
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
  this.cache = opts.cacheGroups ? new TrackCache({ maxGroups: opts.cacheGroups, maxBytes: opts.cacheBytes }) : null;
}

/** The current group, or null before the first one. */
Object.defineProperty(TrackPublisher.prototype, 'groupId', { get: function () { return this._groupId; } });
Object.defineProperty(TrackPublisher.prototype, 'writerCount', { get: function () { return this._writers.length; } });

/** Open the next group; the next object will be object 0. */
TrackPublisher.prototype.startGroup = function (groupId) {
  if (this._trackEnded) throw new Error('TrackPublisher.startGroup: the track has ended');
  var prev = this._groupId;
  if (groupId !== undefined) {
    if (groupId < this._nextGroupId) throw new Error('TrackPublisher.startGroup: Group IDs only increase (next is ' + this._nextGroupId + ')');
    this._nextGroupId = groupId;
  }
  this._newGroupPending = false;
  this._subgroupsSeen = {};
  this._groupEnded = false;
  this._groupId = this._nextGroupId++;
  // § Prior Group ID Gap: groups skipped since the previous one of ours
  // will never exist — say so on the first object of this group.
  this._pendingGroupGap = prev !== null && this._groupId > prev + 1 ? this._groupId - prev - 1 : 0;
  this._objectId = -1;
  return this._groupId;
};

/**
 * Write one object of the current group to every writer (and the cache).
 * groupId / objectId are filled in (object IDs count from 0 by 1);
 * subgroupId defaults to 0.
 *   obj: { payload, properties, subgroupId, priority }
 * @returns the object as written
 */
TrackPublisher.prototype.publish = function (obj) {
  if (this._groupId === null) throw new Error('TrackPublisher.publish: startGroup() first');
  if (this._groupEnded || this._trackEnded) throw new Error('TrackPublisher.publish: the ' + (this._trackEnded ? 'track' : 'group') + ' has ended');
  obj.groupId = this._groupId;
  var expected = this._objectId + 1;
  if (obj.objectId !== undefined) {
    if (obj.objectId < expected) throw new Error('TrackPublisher.publish: Object IDs only increase (next is ' + expected + ')');
  } else {
    obj.objectId = expected;
  }
  this._objectId = obj.objectId;
  // § Objects: the Delivery Mode is the object's, the same for everyone —
  // except 'fit' (a datagram where it fits, see TrackWriter), decided by
  // each writer against its own transport.
  if (obj.datagram === undefined) obj.datagram = this._datagram;
  if (obj.subgroupId === undefined) obj.subgroupId = 0;
  var normal = obj.status === undefined || obj.status === OBJECT_STATUS.NORMAL;
  if (normal) {
    // § Prior Object ID Gap / Prior Group ID Gap: what we skipped does not exist.
    var extra = [];
    if (obj.objectId > expected) extra.push({ type: PROPERTY.PRIOR_OBJECT_ID_GAP, value: obj.objectId - expected });
    if (this._pendingGroupGap) { extra.push({ type: PROPERTY.PRIOR_GROUP_ID_GAP, value: this._pendingGroupGap }); this._pendingGroupGap = 0; }
    if (extra.length) obj.properties = (obj.properties || []).concat(extra);
  }
  // The first object of its subgroup: a writer that starts a stream with
  // it sets FIRST_OBJECT (§ Subgroups); one joining later does not.
  if (!obj.datagram) {
    obj.first = !this._subgroupsSeen[obj.subgroupId];
    this._subgroupsSeen[obj.subgroupId] = true;
  }
  // Status objects mark ends; Largest Object is the largest real object.
  if (normal) this._largest = { group: obj.groupId, object: obj.objectId };
  if (this.cache) this.cache.add(obj);
  var list = this._writers.slice();
  for (var i = 0; i < list.length; i++) {
    var e = list[i];
    if (obj.groupId < e.from) continue;
    if (!e.writer.write(obj)) e.from = obj.groupId + 1;
  }
  return obj;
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
// cache it is served from there (groups no longer held marked UNKNOWN);
// without one the fill fails — the stream is opened and reset at once,
// the only way to tell the subscriber (§ Opening and Closing Fill Fetch
// Streams). Returns the FetchWriter when served, else null.
TrackPublisher.prototype._serveFill = function (fill, open) {
  if (!resolveLocationFilter(fill.filter, this._largest, true)) return null;
  var fw = open();
  if (!fw) return null;                                   // paused
  // § Fetch Handling: "unable to determine the status of the next Object" —
  // nothing is kept here.
  if (!this.cache) { fw.reset(STREAM_RESET.UNKNOWN_OBJECT_STATUS); return null; }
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

/** Answer a FETCH for this track from the cache (NOT_SUPPORTED without one). */
TrackPublisher.prototype.fetch = function (fr) {
  if (!this.cache) return fr.reject(REQUEST_ERROR.NOT_SUPPORTED, 'this track keeps no objects');
  this.cache.serveFetch(fr);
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
 */
TrackPublisher.prototype.addWriter = function (writer, o) {
  var self = this;
  var from = this._groupId === null ? this._nextGroupId
    : (o && o.continueGroup ? this._groupId : this._groupId + 1);
  this._writers.push({ writer: writer, from: from });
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
  if (ended && this._groupId !== null && !this._trackEnded) {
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
// Groups are kept whole and evicted oldest first, by count and by bytes;
// the newest group is never evicted. Objects are kept by reference —
// do not modify a payload after adding it (a relay adding objects from a
// Track copies them first: Track payloads may be views into a reused
// buffer).
//
// Serving follows § Gaps in a Fetch Stream: within a cached group an
// absent Object ID was never published (unmarked = non-existent); groups
// of the range that are no longer cached are marked UNKNOWN.

var DEFAULT_MAX_GROUPS = 1;
var DEFAULT_MAX_BYTES = 16 * 1024 * 1024;

export function TrackCache(opts) {
  opts = opts || {};
  this.maxGroups = opts.maxGroups || DEFAULT_MAX_GROUPS;
  this.maxBytes = opts.maxBytes || DEFAULT_MAX_BYTES;
  this._groups = new Map();      // groupId → { objects: Map(id → obj), bytes }
  this._bytes = 0;
  this.largest = null;           // { group, object } — survives eviction
  this.endOfTrack = null;        // Location of END_OF_TRACK, once published
}

/** Keep one object (as written: { groupId, subgroupId, objectId, payload, properties, priority }). */
TrackCache.prototype.add = function (obj) {
  if (obj.status === OBJECT_STATUS.END_OF_TRACK) {
    // § Object Status: kept — a FETCH reaching it says End of Track.
    this.endOfTrack = { group: Number(obj.groupId), object: Number(obj.objectId) };
    return;
  }
  if (obj.status !== undefined && obj.status !== OBJECT_STATUS.NORMAL) return;   // END_OF_GROUP: implied in fetches
  var gid = Number(obj.groupId), oid = Number(obj.objectId);
  var g = this._groups.get(gid);
  if (!g) {
    if (this._groups.size && gid < this._oldest()) return;    // older than what we keep
    g = { objects: new Map(), bytes: 0 };
    this._groups.set(gid, g);
  }
  var size = obj.payload ? obj.payload.length : 0;
  var old = g.objects.get(oid);
  if (old) { g.bytes -= old.payload ? old.payload.length : 0; this._bytes -= old.payload ? old.payload.length : 0; }
  g.objects.set(oid, obj);
  g.bytes += size;
  this._bytes += size;
  if (!this.largest || gid > this.largest.group || (gid === this.largest.group && oid > this.largest.object)) {
    this.largest = { group: gid, object: oid };
  }
  this._evict();
};

TrackCache.prototype._oldest = function () {
  var m = null;
  this._groups.forEach(function (g, id) { if (m === null || id < m) m = id; });
  return m;
};

TrackCache.prototype._evict = function () {
  while (this._groups.size > 1 && (this._groups.size > this.maxGroups || this._bytes > this.maxBytes)) {
    var id = this._oldest();
    this._bytes -= this._groups.get(id).bytes;
    this._groups.delete(id);
  }
};

/** Forget everything (e.g. the track restarted). Largest Object stays. */
TrackCache.prototype.clear = function () {
  this._groups.clear();
  this._bytes = 0;
};

/**
 * Write the objects a Location filter selects (fetch rules: up to Largest
 * Object) into a FetchWriter, then close it.
 */
TrackCache.prototype.serve = function (filter, fw) {
  var range = resolveLocationFilter(filter, this.largest, true);
  if (!range) { fw.close(); return; }
  var ids = [];
  this._groups.forEach(function (g, id) { if (id >= range.start.group && id <= range.end.group) ids.push(id); });
  var descending = fw.descending;
  ids.sort(function (a, b) { return descending ? b - a : a - b; });

  // Groups of the range we no longer hold: their state is unknown to us.
  if (!descending) {
    var firstHeld = ids.length ? ids[0] : null;
    var lastUnknown = firstHeld === null ? range.end.group : firstHeld - 1;
    if (lastUnknown >= range.start.group) {
      fw.markRange(FETCH_RANGE.UNKNOWN, lastUnknown,
                   firstHeld === null ? range.end.object : Number.MAX_SAFE_INTEGER);
    }
  }
  for (var i = 0; i < ids.length; i++) {
    var objs = [];
    this._groups.get(ids[i]).objects.forEach(function (o, oid) {
      if (inLocationRange(range, ids[i], oid)) objs.push(o);
    });
    objs.sort(function (a, b) { return Number(a.objectId) - Number(b.objectId); });
    for (var j = 0; j < objs.length; j++) fw.write(objs[j]);
  }
  // Descending, the groups we no longer hold come last (oldest): one
  // marker covers them all, down to the start of the range.
  if (descending) {
    var lowest = ids.length ? ids[ids.length - 1] : range.end.group + 1;
    if (lowest > range.start.group) {
      // The rest of the last group held is known not to exist; then the unknown.
      if (ids.length) fw.markRange(FETCH_RANGE.NONEXISTENT, lowest, Number.MAX_SAFE_INTEGER);
      fw.markRange(FETCH_RANGE.UNKNOWN, range.start.group, Number.MAX_SAFE_INTEGER);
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
 * the range starts after Largest Object; otherwise FETCH_OK with the End
 * Location (the filter's end, capped at Largest Object) and the objects.
 */
TrackCache.prototype.serveFetch = function (fr) {
  var range = resolveLocationFilter(fr.filter, this.largest, true);
  if (!range) return fr.reject(REQUEST_ERROR.INVALID_RANGE, this.largest ? 'the range starts after Largest Object' : 'nothing published');
  // § FETCH_OK: End of Track when the range reaches the track's last object.
  var eot = !!this.endOfTrack && this.largest && range.end.group === this.largest.group && range.end.object >= this.largest.object;
  this.serve(fr.filter, fr.accept({ end: range.end, endOfTrack: eot }));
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
