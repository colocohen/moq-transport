/**
 * moqt/src/reorder.js — put a track's objects back in (Group, Object) order.
 *
 * WHY
 *
 * A Group can span several Subgroups, and each Subgroup is its own stream
 * (§ Subgroups). Inside one stream objects arrive in ascending Object ID;
 * ACROSS streams nothing is ordered. A consumer that must see objects in
 * Group-then-Object order — a video decoder fed LOC objects, where
 * temporal layers ride in separate subgroups (LOC § Examples) — has to
 * merge the streams itself. This does that, and nothing media-specific.
 *
 * WHAT THE DRAFT SAYS, AND WHAT IT LEAVES OPEN
 *
 *   - A gap in Object IDs means nothing by itself: the skipped objects are
 *     "unknown" until they arrive or their non-existence is signalled
 *     (§ Object States). Signals used here: the END_OF_GROUP /
 *     END_OF_TRACK object statuses, and every 'range' the Track reports
 *     through markRange() — fetch-stream gaps, Prior Object / Group ID
 *     Gap, a FIN'd END_OF_GROUP subgroup. A known non-existent object is
 *     never waited for.
 *   - How long to wait for an unknown object is not defined. That is the
 *     one policy here: `maxWait` ms, measured from the moment the next
 *     object becomes the one holding everything else back.
 *
 * RULES
 *
 *   - Object N of the current group is released when it arrives, or
 *     skipped at once when it is known not to exist.
 *   - A hole (unknown N, a later object of the group already here) is
 *     waited for up to maxWait, then reported with 'skip' and passed.
 *   - Streams keep order: a subgroup whose stream is already past N
 *     cannot hold N. Once a hole in a group has timed out (a relay
 *     stopped forwarding a layer, say), every subgroup that has not
 *     delivered since — or never appeared — is taken as stalled, and a
 *     later hole that only a stalled subgroup could fill is skipped at
 *     once. A layer that stops costs one maxWait per group, not one per
 *     frame; a stalled subgroup that delivers again is waited for again.
 *     This needs streams that carry several objects, so it applies only
 *     once some subgroup of the group has delivered two: with one object
 *     per stream (MSF § Media transmission reads that way) every hole is
 *     an ordinary late stream, and is waited for. Datagrams carry no
 *     stream order, so a group with any datagram always waits.
 *   - The current group is left when it is known complete, or — with
 *     nothing of it buffered — as soon as a newer group's object 0 is
 *     here (a fresh start point beats waiting for a tail that may not
 *     exist; nothing is reported, since nothing is known to be missing).
 *     A newer group without its object 0 is waited for up to maxWait.
 *   - Anything older than the release point is 'late' and dropped: it
 *     can no longer be delivered in order.
 *   - At most maxBuffered objects are held; past that the oldest hole is
 *     given up at once. A peer cannot make us hold unbounded memory.
 *
 * Groups are released in ascending Group ID; that is the order a decoder
 * needs whatever the subscription's delivery order. Group IDs need not
 * be contiguous (the draft does not require it).
 *
 * A fetch stream (a fill) also says which Locations it did not carry and
 * why — feed those through markRange(): non-existent ones are passed
 * silently, unknown / timed-out / gone ones are reported as 'skip' —
 * either way, never waited for.
 *
 * Events:
 *   'object' (obj)   in order; status objects are consumed, not emitted
 *   'skip'   (info)  { groupId, from, to } — unknown objects [from, to)
 *                    given up on
 *   'late'   (obj)   arrived after its place was passed; dropped
 *
 * Input objects are the session's Track 'object' events. A payload that
 * has to be held is copied (the Track's may be a view into a buffer the
 * binding reuses).
 */

import EventEmitter from './events.js';
import { OBJECT_STATUS, normU64, addExact } from './wire.js';

var DEFAULT_MAX_WAIT = 50;        // ms — about 1.5 frames at 30 fps
var DEFAULT_MAX_BUFFERED = 512;   // objects

function Reorderer(opts) {
  opts = opts || {};
  this._ee = new EventEmitter();
  this._maxWait = opts.maxWait !== undefined ? opts.maxWait : DEFAULT_MAX_WAIT;
  this._maxBuffered = opts.maxBuffered || DEFAULT_MAX_BUFFERED;
  this._group = null;             // current group id
  this._next = 0;                 // next object id to release in it
  this._groups = new Map();       // groupId → { objs: Map(id → obj), end, gaps: [[from, to)] }
  this._buffered = 0;
  this._timer = null;
  this._closed = false;
}

Reorderer.prototype.on = function (ev, fn) { this._ee.on(ev, fn); return this; };
Reorderer.prototype.off = function (ev, fn) { this._ee.off(ev, fn); return this; };

Reorderer.prototype.push = function (obj) {
  if (this._closed) return;
  // Normalized u64: Number up to 2^53 - 1, BigInt past it — exact equality
  // and Map keys without mixing types.
  var gid = normU64(obj.groupId), oid = normU64(obj.objectId);
  if (this._group !== null && (gid < this._group || (gid === this._group && oid < this._next))) {
    if (obj.status === undefined || obj.status === OBJECT_STATUS.NORMAL) this._ee.emit('late', obj);
    return;
  }
  var g = this._entry(gid);
  if (obj.datagram || obj.subgroupId === null || obj.subgroupId === undefined) g.unordered = true;
  else {
    var sg = normU64(obj.subgroupId);
    var last = g.seen.get(sg);
    if (last !== undefined) g.multi = true;             // a stream carrying several objects
    if (last === undefined || oid > last) g.seen.set(sg, oid);
    g.stalled.delete(sg);
  }

  // Fast path: exactly the next object, nothing held — no copy.
  var normal = obj.status === undefined || obj.status === OBJECT_STATUS.NORMAL;
  if (normal && gid === this._group && oid === this._next && this._buffered === 0 &&
      this._timer === null) {
    this._next = addExact(this._next, 1);
    this._ee.emit('object', obj);
    return;
  }

  if (!normal) {
    // END_OF_GROUP / END_OF_TRACK at id N: nothing at or after N exists.
    if (obj.status === OBJECT_STATUS.END_OF_GROUP || obj.status === OBJECT_STATUS.END_OF_TRACK) {
      if (g.end === null || oid < g.end) g.end = oid;
    }
  } else {
    if (!g.objs.has(oid)) {
      if (obj.payload && obj.payload.slice) obj.payload = obj.payload.slice();
      g.objs.set(oid, obj);
      this._buffered++;
    }
  }
  if (this._group === null) { this._group = gid; this._next = 0; }
  this._pump();
};

/**
 * What a fetch stream said about Locations it did not carry (a Track
 * 'range' event): { kind: 'nonexistent' | 'unknown' | 'timedout' | 'gone',
 * from: {group, object}, to: {group, object} } inclusive.
 */
Reorderer.prototype.markRange = function (r) {
  if (this._closed) return;
  var report = r.kind !== 'nonexistent';
  var fg = normU64(r.from.group), tg = normU64(r.to.group);
  var fo = normU64(r.from.object), to = r.to.object === Infinity ? Infinity : normU64(r.to.object);
  if (fg === tg) {
    this._gap(fg, fo, to === Infinity ? Infinity : addExact(to, 1), report);
  } else {
    this._gap(fg, fo, Infinity, report);                  // tail of the first group
    this._gap(tg, 0, to === Infinity ? Infinity : addExact(to, 1), report);
  }
  this._pump();
};

// [from, to) of a group will not arrive. to = Infinity: the group ends at `from`.
Reorderer.prototype._gap = function (gid, from, to, report) {
  if (this._group !== null && gid < this._group) return;
  var g = this._entry(gid);
  if (to === Infinity && !report) { if (g.end === null || from < g.end) g.end = from; return; }
  g.gaps.push([from, to, report]);
};

/** Stop: drop everything held and cancel the timer. */
Reorderer.prototype.close = function () {
  this._closed = true;
  this._clearTimer();
  this._groups.clear();
  this._buffered = 0;
};

Reorderer.prototype._entry = function (gid) {
  var g = this._groups.get(gid);
  if (!g) {
    // seen: subgroupId → highest object id seen on it. waited: a hole
    // timed out in this group; stalled: subgroups silent since then.
    g = { objs: new Map(), end: null, gaps: [], seen: new Map(), stalled: new Set(),
          waited: false, unordered: false, multi: false };
    this._groups.set(gid, g);
  }
  return g;
};

Reorderer.prototype._pump = function () {
  for (;;) {
    if (this._closed) return;
    var g = this._groups.get(this._group);
    if (g) {
      var obj = g.objs.get(this._next);
      if (obj) {
        g.objs.delete(this._next);
        this._buffered--;
        this._next = addExact(this._next, 1);
        this._clearTimer();
        this._ee.emit('object', obj);
        continue;
      }
      if (g.end !== null && this._next >= g.end) {            // group known complete
        if (this._advance(null)) continue;
        this._clearTimer();
        return;
      }
      var gap = gapAt(g.gaps, this._next);
      if (gap) {                                                // known not to arrive
        if (gap[2]) this._ee.emit('skip', { groupId: this._group, from: this._next, to: gap[1] });
        if (gap[1] === Infinity) { if (this._advance(null)) continue; this._clearTimer(); return; }
        this._next = gap[1];
        continue;
      }
    }

    // The next object is unknown. What is it holding back?
    var held = g ? g.objs.size : 0;
    var newer = this._newerGroup();
    if (!held && newer !== null) {
      var ng = this._groups.get(newer);
      if (ng.objs.has(0) || gapCovering(ng.gaps, 0) !== null) { this._advance(newer); continue; }
    }
    if (!held && newer === null) { this._clearTimer(); return; }   // idle: nothing waits on it
    if (this._buffered > this._maxBuffered) { this._giveUp(); continue; }
    if (held && this._onlyStalledCanFill(g, this._next)) { this._giveUp(); continue; }
    this._arm();
    return;
  }
};

// Give up on the current position: skip the hole, or leave the group.
Reorderer.prototype._giveUp = function () {
  this._clearTimer();
  var g = this._groups.get(this._group);
  if (g && g.objs.size) {
    // Every subgroup not past the hole failed to fill it in maxWait.
    var id = this._next;
    g.waited = true;
    g.seen.forEach(function (last, sg) { if (last < id) g.stalled.add(sg); });
    var to = minKey(g.objs);
    this._ee.emit('skip', { groupId: this._group, from: this._next, to: to });
    this._next = to;
    return;
  }
  var newer = this._newerGroup();
  if (newer === null) return;
  this._advance(newer);
  var ng = this._groups.get(newer);
  if (ng.objs.size) {
    var first = minKey(ng.objs);
    if (first > 0) this._ee.emit('skip', { groupId: newer, from: 0, to: first });
    this._next = first;
  }
};

// Leave the current group for `to` (or the next newer one); false if none.
Reorderer.prototype._advance = function (to) {
  if (to === null) to = this._newerGroup();
  var old = this._groups.get(this._group);
  if (old) { this._buffered -= old.objs.size; this._groups.delete(this._group); }
  if (to === null) {
    // Known complete with nothing newer yet: park just past this group.
    this._group = addExact(this._group, 1);
    this._next = 0;
    return false;
  }
  this._group = to;
  this._next = 0;
  return true;
};

// After a timeout in this group: could only a stalled (or never seen)
// subgroup hold `id`? Streams keep order, so a subgroup past `id` can't.
Reorderer.prototype._onlyStalledCanFill = function (g, id) {
  if (!g.waited || g.unordered || !g.multi) return false;
  var only = true;
  g.seen.forEach(function (last, sg) { if (last <= id && !g.stalled.has(sg)) only = false; });
  return only;
};

Reorderer.prototype._newerGroup = function () {
  var best = null, cur = this._group;
  this._groups.forEach(function (g, id) { if (id > cur && (best === null || id < best)) best = id; });
  return best;
};

Reorderer.prototype._arm = function () {
  if (this._timer !== null) return;
  var self = this;
  this._timer = setTimeout(function () {
    self._timer = null;
    if (self._closed) return;
    self._giveUp();
    self._pump();
  }, this._maxWait);
};

Reorderer.prototype._clearTimer = function () {
  if (this._timer !== null) { clearTimeout(this._timer); this._timer = null; }
};

function gapAt(gaps, id) {
  for (var i = 0; i < gaps.length; i++) if (id >= gaps[i][0] && id < gaps[i][1]) return gaps[i];
  return null;
}

function gapCovering(gaps, id) {
  var g = gapAt(gaps, id);
  return g ? g[1] : null;
}

function minKey(map) {
  var m = null;
  map.forEach(function (v, k) { if (m === null || k < m) m = k; });
  return m;
}

export { Reorderer };
