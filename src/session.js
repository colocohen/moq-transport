/**
 * moqt/src/session.js — MoqtSession: one MOQT session, sans-IO.
 *
 * The session never touches a socket. It speaks to two sides:
 *
 *   ┌──────────── application ────────────┐
 *   │ session.subscribe() / .publish()    │
 *   │ on('subscribe') / on('publish')     │
 *   └──────────────────┬──────────────────┘
 *                MoqtSession
 *   ┌──────────────────┴──────────────────┐
 *   │ out: on('stream_open'), ('stream_data'), ('stream_reset'),
 *   │      ('stop_sending'), ('datagram'), ('transport_close')
 *   │ in:  receiveStreamOpen(), receiveStreamData(), receiveStreamReset(),
 *   │      receiveStopSending(), receiveDatagram(), transportClosed()
 *   └──────────── binding (WebTransport, QUIC, DataChannel, …) ──────┘
 *
 * 'stream_reset' (sid, code, reliableSize): reliableSize is how many bytes
 * a binding with RESET_STREAM_AT should still deliver (the data stream's
 * header); a binding without it sends a plain RESET_STREAM.
 *
 * Stream ids are the SESSION's own numbers, for both directions: the
 * session hands one out in 'stream_open' for streams it opens, and
 * returns one from receiveStreamOpen() for streams the peer opens. The
 * binding keeps the map to its real streams. That keeps the session
 * independent of how any transport numbers its streams.
 *
 * Usage (client, subscribing):
 *
 *   var s = new MoqtSession({ role: 'client' });
 *   binding.attach(s);   // wires the transport events both ways
 *   s.start();
 *   s.subscribe({ namespace: ['live', 'room1'], name: 'video' }, function (err, track) {
 *     if (err) return console.error(err);
 *     track.on('object', function (obj) { ... obj.groupId, obj.objectId, obj.payload });
 *     track.on('done',   function (info) { ... info.statusCode });
 *   });
 *
 * Usage (server, publishing on request):
 *
 *   s.on('subscribe', function (sub) {
 *     if (sub.name !== 'video') return sub.reject(REQUEST_ERROR.DOES_NOT_EXIST, 'no such track');
 *     sub.accept();
 *     sub.write({ groupId: 0, objectId: 0, payload: bytes });
 *   });
 *
 * Every request from the peer reaches the application as ONE object:
 * the request's fields, accept() / reject(), and its events from the
 * first moment — a cancel can arrive before the answer. 'subscribe' →
 * TrackWriter, 'publish' → Track, 'fetch' → FetchRequest, 'trackStatus'
 * → TrackStatusRequest, 'publishNamespace' / 'subscribeNamespace' /
 * 'subscribeTracks' → PublishNamespaceRequest / SubscribeNamespaceRequest
 * / SubscribeTracksRequest. With no listener the request is refused.
 *
 * Draft: draft-ietf-moq-transport-22. In this version: SETUP, GOAWAY,
 * SUBSCRIBE (with fill), PUBLISH, REQUEST_UPDATE, PUBLISH_STATE_NOTIFY,
 * PUBLISH_DONE, FETCH, TRACK_STATUS, PUBLISH_NAMESPACE,
 * SUBSCRIBE_NAMESPACE (NAMESPACE, NAMESPACE_DONE), SUBSCRIBE_TRACKS
 * (PUBLISH_SKIPPED), range filters, the ".session" namespace rule,
 * subgroup streams, datagrams and fetch streams.
 */

import EventEmitter from './events.js';
import {
  ALPN, MSG, MSG_NAMES, PARAM, SETUP_OPTION, REQUEST_FIRST, SESSION_ERROR,
  REQUEST_ERROR, PUBLISH_DONE, STREAM_RESET, OBJECT_STATUS, LOCATION_FILTER,
  SUBGROUP_ID_MODE, GROUP_ORDER, PROPERTY,
  buildMessage, parseMessage, parseStreamType, buildSubgroupHeader,
  parseSubgroupHeader, buildSubgroupObjectHeader, parseSubgroupObjectHeader,
  buildDatagram, parseDatagram, getParam, toText,
  buildFetchHeader, parseFetchHeader, buildFetchObjectHeader, parseFetchObjectHeader,
  nextFetchPrior, FETCH_RANGE, resolveLocationFilter, inLocationRange,
  rangeFiltersOf, checkRangeFilters, updateRangeFilters, rangeFiltersPass, trackFiltersPass, OBJECT_RANGE_FILTERS,
  namespaceHasPrefix, namespacesOverlap, namespaceKey, isSessionNamespace, isDotNamespace,
  PARAMS_FOR, disallowedParam, TOKEN_ALIAS, buildToken, parseToken,
  getProperty, allProperties, parseImmutable, propertyListProblem,
  parseMoqtUri, pathProblem, authorityProblem,
} from './wire.js';


// ═══════════════════════════════════════════════════════════════════
//  Constants
// ═══════════════════════════════════════════════════════════════════

var EMPTY = new Uint8Array(0);

// Objects that arrive for a Track Alias we do not know yet (the data
// can overtake SUBSCRIBE_OK / our own accept of a PUBLISH) are held
// briefly per alias, then delivered in arrival order. A cap, not a
// timer: a peer cannot make us hold unbounded memory, and nothing here
// needs a clock.
var UNKNOWN_ALIAS_MAX_ALIASES = 16;

var DEFAULT_PRIORITY = 128;

// Groups ended by endGroup() remembered to refuse late writes (with
// endGroupsOnNewer off; otherwise one number covers them).
var ENDED_GROUPS_KEPT = 1024;

// ── Send order (§ Priorities) ──
//
// The binding gets ONE number per outgoing stream; higher is sent first
// (WebTransport sendOrder semantics). It encodes the draft's scheduling
// rules in order of precedence:
//
//   control stream  >  request streams  >  data streams, and among data:
//     1. subscriber priority   (lower number wins)       8 bits
//     2. publisher priority    (lower number wins)       8 bits
//     3. group order           (by the group's RANK)     26 bits
//     4. subgroup id           (lower wins)              8 bits
//
// Group IDs themselves can be huge (wall-clock ms is a common choice),
// so the writer ranks groups by first appearance instead: rank 0, 1, 2…
// Ascending order sends low ranks first, descending sends high ranks
// first. 8+8+26+8 = 50 bits, inside the safe-integer range.
var IMPLEMENTATION = 'moqt/0.0.1';   // MOQT_IMPLEMENTATION sent by default

var ORDER_CONTROL = Math.pow(2, 51) + 1024;
var ORDER_REQUEST = Math.pow(2, 51);
var GROUP_RANK_SPAN = Math.pow(2, 26);

function dataSendOrder(subscriberPriority, publisherPriority, ascending, groupRank, subgroupId) {
  var pri = (255 - subscriberPriority) * 256 + (255 - publisherPriority);
  var rank = Math.min(groupRank, GROUP_RANK_SPAN - 1);
  var g = ascending ? (GROUP_RANK_SPAN - 1 - rank) : rank;
  var sub = 255 - Math.min(subgroupId, 255);
  return (pri * GROUP_RANK_SPAN + g) * 256 + sub;
}

var now = (typeof performance !== 'undefined' && typeof performance.now === 'function')
  ? function () { return performance.now(); }
  : function () { return Date.now(); };

// Effective delivery timeout: the smaller of the non-zero values (§ Delivery Timeouts).
function minTimeout(a, b) {
  if (!a) return b || 0;
  if (!b) return a;
  return Math.min(a, b);
}


// ═══════════════════════════════════════════════════════════════════
//  ChunkQueue (internal)
// ═══════════════════════════════════════════════════════════════════
//
// Bytes of one incoming stream. Chunks are kept as the binding handed
// them over — no joining. Parsers look at the first chunk; only when a
// structure straddles a chunk boundary are the first two chunks merged
// (headers are small, so this is rare and cheap). Payloads are taken
// as a zero-copy view when they sit inside one chunk, and copied once
// otherwise.

function ChunkQueue() {
  this.chunks = [];
  this.length = 0;
}

ChunkQueue.prototype.push = function (b) {
  if (b && b.length) { this.chunks.push(b); this.length += b.length; }
};

ChunkQueue.prototype.mergeFront = function () {
  var a = this.chunks[0], b = this.chunks[1];
  var m = new Uint8Array(a.length + b.length);
  m.set(a, 0);
  m.set(b, a.length);
  this.chunks.splice(0, 2, m);
};

ChunkQueue.prototype.discard = function (n) {
  this.length -= n;
  while (n > 0) {
    var head = this.chunks[0];
    if (n >= head.length) { n -= head.length; this.chunks.shift(); }
    else { this.chunks[0] = head.subarray(n); n = 0; }
  }
};

ChunkQueue.prototype.take = function (n) {
  var head = this.chunks[0];
  var out;
  if (head.length >= n) {
    out = head.subarray(0, n);
    this.discard(n);
    return out;
  }
  out = new Uint8Array(n);
  var off = 0;
  while (off < n) {
    head = this.chunks[0];
    var k = Math.min(head.length, n - off);
    out.set(k === head.length ? head : head.subarray(0, k), off);
    off += k;
    this.discard(k);
  }
  return out;
};

// Runs parseFn(firstChunk, 0, a, b) until it succeeds or the queue is
// exhausted; consumes what was parsed. → value | null.
ChunkQueue.prototype.parse = function (parseFn, a, b) {
  var res = this._try(parseFn, a, b);
  if (!res) return null;
  this.discard(res.bytesRead);
  return res.value;
};

// Same, without consuming.
ChunkQueue.prototype.peek = function (parseFn, a, b) {
  var res = this._try(parseFn, a, b);
  return res ? res.value : null;
};

ChunkQueue.prototype._try = function (parseFn, a, b) {
  for (;;) {
    if (!this.chunks.length) return null;
    var res = parseFn(this.chunks[0], 0, a, b);
    if (res) return res;
    if (this.chunks.length < 2) return null;
    this.mergeFront();
  }
};


// ═══════════════════════════════════════════════════════════════════
//  Small helpers
// ═══════════════════════════════════════════════════════════════════

function SessionError(code, message) {
  var err = new Error('MoqtSession: ' + message);
  err.name = 'MoqtSessionError';
  err.code = code;
  err.source = 'session';
  return err;
}

// MOQT has four code spaces whose numbers overlap; err.source says which
// one err.code is from: 'request' (REQUEST_ERROR), 'publishDone'
// (PUBLISH_DONE), 'stream' (stream reset / STOP_SENDING), 'session'.
var CODE_SPACES = { request: REQUEST_ERROR, publishDone: PUBLISH_DONE, stream: STREAM_RESET, session: SESSION_ERROR };
var KNOWN_CODES = {};
Object.keys(CODE_SPACES).forEach(function (space) {
  var set = KNOWN_CODES[space] = {};
  Object.keys(CODE_SPACES[space]).forEach(function (k) { set[CODE_SPACES[space][k]] = true; });
});
// § Error Handling: "Receipt of an unknown error code in any error context
// ... MUST be treated as equivalent to INTERNAL_ERROR for that context."
function knownCode(space, code) {
  if (code === undefined || code === null) return code;
  return KNOWN_CODES[space][Number(code)] ? code : CODE_SPACES[space].INTERNAL_ERROR;
}

// § Logging of Untrusted String Fields: text from the peer, as it goes
// into our messages (which end up in logs) — only printable ASCII as is.
function sanitize(text) {
  return String(text).replace(/[^\x20-\x7e]/g, function (c) {
    var n = c.charCodeAt(0);
    return n < 0x100 ? '\\x' + (n < 16 ? '0' : '') + n.toString(16) : '\\u' + ('000' + n.toString(16)).slice(-4);
  });
}

// err.code (an unknown one reads as INTERNAL_ERROR; err.receivedCode then
// keeps what came), err.source, err.reason (as sent; err.message has it
// sanitized).
function requestError(code, reason, source) {
  source = source || 'request';
  var known = knownCode(source, code);
  var err = new Error('MoqtSession: request failed (' + source + ' ' + known + ')' + (reason ? ': ' + sanitize(reason) : ''));
  err.name = 'MoqtRequestError';
  err.code = known;
  err.source = source;
  err.reason = reason || '';
  if (known !== code) err.receivedCode = code;
  return err;
}

// § REQUEST_ERROR: Retry Interval is milliseconds plus one; 0 = do not
// retry. The application speaks milliseconds (retryAfter), null = never.
function retryWire(ms) {
  if (ms === undefined || ms === null) return 0;
  if (typeof ms !== 'number' || !(ms >= 0)) throw new TypeError('retryAfter: milliseconds, 0 or more');
  return Math.floor(ms) + 1;
}

// § Redirect Structure: an empty Track Namespace and Track Name mean the
// target of the original request (the draft leaves it open; one place).
function redirectTarget(ns, name, orig) {
  if (!ns.length && !name) return { namespace: orig.namespace, name: orig.name };
  return { namespace: ns, name: name };
}

// Callbacks never run synchronously inside the call that registered them.
function later(fn) {
  var args = Array.prototype.slice.call(arguments, 1);
  setTimeout(function () { fn.apply(null, args); }, 0);
}

function textList(list) {
  var out = new Array(list.length);
  for (var i = 0; i < list.length; i++) out[i] = toText(list[i]);
  return out;
}

function checkNamespace(ns, who) {
  if (!Array.isArray(ns) || !ns.length) throw new TypeError(who + ': namespace must be a non-empty array');
}

// Turns the friendly subscription options into Message Parameters.
//   forward       boolean          → FORWARD
//   priority      0..255           → SUBSCRIBER_PRIORITY
//   groupOrder    1 | 2            → GROUP_ORDER
//   filter        LOCATION_FILTER value object
//   objectDeliveryTimeout / subgroupDeliveryTimeout   ms (§ Delivery Timeouts)
//   fill          see fillParams()
//   newGroup      true (NEW_GROUP_REQUEST 0) or a value — § NEW GROUP REQUEST
//   rendezvousTimeout  ms to wait for a publisher (relays) — § RENDEZVOUS TIMEOUT
//   includeProperties  false: the answer's Track Properties left empty
//   rangeFilters  [{ type: PARAM.*_FILTER, setId, ranges: [{start, end?}], propertyType? }]
//   removeFilters [PARAM.*_FILTER, ...] — REQUEST_UPDATE: drop every filter of these types
//   params        raw extra parameters, passed through
function subscriptionParams(o) {
  var p = [];
  if (o.forward !== undefined) p.push({ type: PARAM.FORWARD, value: o.forward ? 1 : 0 });
  if (o.priority !== undefined) p.push({ type: PARAM.SUBSCRIBER_PRIORITY, value: o.priority });
  if (o.groupOrder !== undefined) p.push({ type: PARAM.GROUP_ORDER, value: o.groupOrder });
  if (o.filter) p.push({ type: PARAM.LOCATION_FILTER, value: o.filter });
  if (o.objectDeliveryTimeout !== undefined) p.push({ type: PARAM.OBJECT_DELIVERY_TIMEOUT, value: o.objectDeliveryTimeout });
  if (o.subgroupDeliveryTimeout !== undefined) p.push({ type: PARAM.SUBGROUP_DELIVERY_TIMEOUT, value: o.subgroupDeliveryTimeout });
  if (o.fill !== undefined && o.fill !== null && o.fill !== false) p.push({ type: PARAM.FILL_PARAMETERS, value: fillParams(o.fill) });
  if (o.newGroup !== undefined && o.newGroup !== false) p.push({ type: PARAM.NEW_GROUP_REQUEST, value: o.newGroup === true ? 0 : o.newGroup });
  if (o.rendezvousTimeout !== undefined) p.push({ type: PARAM.RENDEZVOUS_TIMEOUT, value: o.rendezvousTimeout });
  if (o.includeProperties !== undefined) p.push({ type: PARAM.INCLUDE_PROPERTIES, value: o.includeProperties ? 1 : 0 });
  p = p.concat(filterParams(o.rangeFilters, o.removeFilters));
  if (o.params) p = p.concat(o.params);
  return p;
}

// TRACK_STATUS carries AUTHORIZATION_TOKEN (added when sent) and
// INCLUDE_PROPERTIES only.
function trackStatusParams(o) {
  var p = [];
  if (o.includeProperties !== undefined) p.push({ type: PARAM.INCLUDE_PROPERTIES, value: o.includeProperties ? 1 : 0 });
  return p.concat(o.params || []);
}

function filterParams(filters, remove) {
  var p = [];
  (filters || []).forEach(function (f) {
    var v = { setId: f.setId || 0, ranges: f.ranges };
    if (f.propertyType !== undefined) v.propertyType = f.propertyType;
    p.push({ type: f.type, value: v });
  });
  (remove || []).forEach(function (t) { p.push({ type: t, value: null }); });
  return p;
}

function countRanges(filters) {
  var n = 0;
  (filters || []).forEach(function (f) { n += f.ranges.length; });
  return n;
}

// § Fill Semantics. The friendly forms:
//   fill: N          from N−1 groups before the current one (1 = the
//                    current group — § Joining an Ongoing Track); true = 1
//   fill: { groups | filter, timeout, priority, groupOrder }
// Only what differs from the subscription goes inside FILL_PARAMETERS.
function fillParams(f) {
  if (f === true) f = { groups: 1 };
  else if (typeof f === 'number') f = { groups: f };
  var p = [];
  if (f.groups !== undefined) {
    p.push({ type: PARAM.LOCATION_FILTER, value: { filterType: LOCATION_FILTER.RELATIVE_START_GROUP, startGroup: f.groups } });
  } else if (f.filter) {
    p.push({ type: PARAM.LOCATION_FILTER, value: f.filter });
  }
  if (f.timeout !== undefined) p.push({ type: PARAM.FILL_TIMEOUT, value: f.timeout });
  if (f.priority !== undefined) p.push({ type: PARAM.SUBSCRIBER_PRIORITY, value: f.priority });
  if (f.groupOrder !== undefined) p.push({ type: PARAM.GROUP_ORDER, value: f.groupOrder });
  return p.concat(filterParams(f.rangeFilters));
}

// The subscriber's own record of a fill it asked for.
function normalizeFill(f, subFilters) {
  var n = f === true || typeof f === 'number' ? { groups: f === true ? 1 : f } : Object.assign({}, f);
  n.rangeFilters = n.rangeFilters || subFilters || [];
  return n;
}

// The publisher's view of a fill request. `filter` is the fill range's
// Location filter: the one inside FILL_PARAMETERS, else the subscription's;
// null = the whole track (§ Fill Semantics). It is resolved with fetch
// rules — see resolveLocationFilter(filter, largest, true).
function describeFill(inner, sub) {
  var d = describeParams(inner, {});
  var f = { filter: d.filter !== undefined ? d.filter : (sub.filter || null),
            priority: d.priority !== undefined ? d.priority : sub.priority,
            groupOrder: d.groupOrder !== undefined ? d.groupOrder : sub.groupOrder,
            ownPriority: d.priority !== undefined,     // set inside FILL_PARAMETERS (else it follows the subscription)
            params: inner };
  var t = getParam(inner, PARAM.FILL_TIMEOUT);
  if (t !== undefined) f.timeout = Number(t);
  // § Fill Semantics: the fill inherits the subscription's parameters,
  // range filters included; those inside FILL_PARAMETERS override them.
  f.rangeFilters = updateRangeFilters(sub.rangeFilters || [], inner);
  return f;
}

// § EXPIRES from an answer onto the object it is about: expires (ms, 0 =
// none) and expiresAt (local wall clock), as describeParams does.
function noteExpires(target, params) {
  var ex = getParam(params, PARAM.EXPIRES);
  if (ex === undefined) return;
  target.expires = Number(ex);
  target.expiresAt = target.expires ? Date.now() + target.expires : null;
}

// The parameters a REQUEST_UPDATE / REQUEST_OK may carry depend on the
// request (wire.js checks the union): PARAMS_FOR.update.* / .ok.*.
function checkParams(params, allowed, where) {
  var t = disallowedParam(params, allowed);
  if (t !== null) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'parameter 0x' + Number(t).toString(16) + ' is not allowed in ' + where);
}

// Reads the same friendly view back out of received parameters (value
// ranges are checked when parsing — wire.js).
function describeParams(params, base) {
  var d = base || {};
  var fwd = getParam(params, PARAM.FORWARD);
  if (fwd !== undefined) d.forward = fwd === 1;
  var pri = getParam(params, PARAM.SUBSCRIBER_PRIORITY);
  if (pri !== undefined) d.priority = pri;
  var go = getParam(params, PARAM.GROUP_ORDER);
  if (go !== undefined) d.groupOrder = go;
  var lf = getParam(params, PARAM.LOCATION_FILTER);
  if (lf !== undefined) d.filter = lf.filterType === LOCATION_FILTER.NONE ? null : lf;
  var lo = getParam(params, PARAM.LARGEST_OBJECT);
  if (lo !== undefined) d.largest = lo;
  var odt = getParam(params, PARAM.OBJECT_DELIVERY_TIMEOUT);
  if (odt !== undefined) d.objectDeliveryTimeout = Number(odt);
  var sdt = getParam(params, PARAM.SUBGROUP_DELIVERY_TIMEOUT);
  if (sdt !== undefined) d.subgroupDeliveryTimeout = Number(sdt);
  // § EXPIRES: 0 = no known expiry. expiresAt: the local wall-clock time.
  var ex = getParam(params, PARAM.EXPIRES);
  if (ex !== undefined) { d.expires = Number(ex); d.expiresAt = d.expires ? Date.now() + d.expires : null; }
  var ng = getParam(params, PARAM.NEW_GROUP_REQUEST);
  if (ng !== undefined) d.newGroupRequest = Number(ng);
  var rt = getParam(params, PARAM.RENDEZVOUS_TIMEOUT);
  if (rt !== undefined) d.rendezvousTimeout = Number(rt);
  var ip = getParam(params, PARAM.INCLUDE_PROPERTIES);
  if (ip !== undefined) d.includeProperties = Number(ip);
  return d;
}


// ═══════════════════════════════════════════════════════════════════
//  MoqtSession
// ═══════════════════════════════════════════════════════════════════

/**
 * @param {object} options
 * @param {'client'|'server'} options.role        Request ID parity (§ Request ID).
 * @param {string|false} [options.implementation='moqt/0.0.1']  MOQT_IMPLEMENTATION setup option; false: none.
 * @param {string} [options.path]                  PATH setup option (client, native QUIC only).
 * @param {string} [options.authority]             AUTHORITY setup option (client, native QUIC only).
 * @param {string} [options.uri]                   the moqt:// URI connected to (client): over native QUIC
 *                                                 its authority and path become AUTHORITY and PATH.
 * @param {string} [options.transport]             'webtransport' | 'quic' (or useTransport()).
 * @param {Array}  [options.setupOptions]          Extra raw setup options [{type, value}].
 * @param {number} [options.maxFilterRanges=64]    MAX_FILTER_RANGES we accept from the peer
 *                                                 (§ Range Filters; 0 = none).
 * @param {Array}  [options.auth]                  Tokens for SETUP: { type, value } or AuthToken.
 * @param {number} [options.maxAuthTokenCacheSize=0]  MAX_AUTH_TOKEN_CACHE_SIZE: bytes of the peer's
 *                                                 registered tokens we keep (0 = no aliases).
 * @param {number} [options.maxRequestUpdates=0]   MAX_REQUEST_UPDATES: unanswered updates per
 *                                                 request stream we accept (0 = no limit).
 * Timers (ms; 0 = none), § Session Termination codes:
 * @param {number} [options.controlMessageTimeout=10000]  the peer's SETUP, and the answer to each
 *                                                 request and update; then CONTROL_MESSAGE_TIMEOUT
 *                                                 (a SUBSCRIBE's RENDEZVOUS_TIMEOUT is added)
 * @param {number} [options.dataStreamTimeout=0]   no byte for this long in the middle of a data
 *                                                 stream's header or object: DATA_STREAM_TIMEOUT
 * @param {number} [options.idleSubgroupTimeout=0] no new object for this long on an open subgroup
 *                                                 stream: STOP_SENDING on that stream
 * @param {number} [options.publishDoneTimeout=2000]  after PUBLISH_DONE, how long at least to wait for
 *                                                 streams still to come (with the delivery timeouts)
 * Resource limits (§ Resource Exhaustion; 0 = none):
 * @param {number} [options.maxPeerRequests=0]    requests the peer may hold open here; more are
 *                                                 refused with EXCESSIVE_LOAD (maxPeerRequestsRetryAfter ms)
 * @param {number} [options.unknownAliasTimeout=2000]  how long data for an unknown Track Alias is held
 * @param {number} [options.unknownAliasBytes=4194304] bytes held for unknown aliases, all together
 * @param {number} [options.maxObjectSize=67108864]   a larger incoming object (or more bytes waiting on
 *                                                 a stream not yet readable): STOP_SENDING, EXCESSIVE_LOAD
 * @param {number} [options.maxBufferedBytes=67108864] bytes queued for sending on data streams; above it
 *                                                 the lowest-priority stream is reset (EXCESSIVE_LOAD)
 */
export function MoqtSession(options) {
  if (!options || (options.role !== 'client' && options.role !== 'server')) {
    throw new TypeError("MoqtSession: options.role must be 'client' or 'server'");
  }
  if (options.role === 'server' && (options.path || options.authority)) {
    throw new TypeError('MoqtSession: PATH and AUTHORITY are client-only setup options');
  }

  this._ee = new EventEmitter();
  this.role = options.role;
  this.alpn = ALPN;
  this._options = options;

  this._started = false;
  this._closed = false;
  this._peerSetup = null;          // peer's SETUP options once received
  this._goawayReceived = null;
  this._goawaySent = false;
  this._goawayTimer = null;
  this._drainPending = false;

  this._nextSid = 0;
  this._streams = {};               // sid → stream record (both directions)
  this._controlOut = null;
  this._controlIn = null;
  this._waitingForSetup = [];       // sids with data held until peer SETUP

  // Request IDs: client 0,2,4…  server 1,3,5…
  this._nextRequestId = options.role === 'client' ? 0 : 1;
  this._peerParity = options.role === 'client' ? 1 : 0;
  this._seenRequestIds = new Set();

  // Publisher side: aliases we hand out. Never reused within a session.
  this._nextAlias = 0;

  // Subscriber side: alias → Track for live subscriptions; aliases of
  // finished ones (late objects are dropped quietly, not buffered);
  // alias → held objects for aliases not established yet.
  this._tracksByAlias = new Map();
  this._awaitingOk = new Set();      // our Tracks whose SUBSCRIBE is unanswered
  this._retiredAliases = new Set();
  this._unknownAlias = new Map();
  // Requests a fetch stream may answer, by Request ID: a SUBSCRIBE or a
  // REQUEST_UPDATE that asked for a fill, or a FETCH. A fetch stream can
  // arrive before the response to its request.
  //   requestId → { target: Track | Fetch, fill: fill request | null }
  this._fetchTargets = new Map();
  this._maxFilterRanges = options.maxFilterRanges === undefined ? 64 : options.maxFilterRanges;
  // Namespace requests not yet ended, for PREFIX_OVERLAP and for routing
  // PUBLISHes to our SUBSCRIBE_TRACKS; tracks the peer PUBLISHed to us
  // (key → Track), which a SUBSCRIBE_TRACKS from it never gets back.
  this._nsOut = [];
  this._tracksOut = [];
  this._nsIn = [];
  this._tracksIn = [];
  this._peerTracks = new Map();
  // Authorization tokens: the peer's aliases (alias → token), ours
  // (AuthToken handles), and each side's cache use in bytes.
  this._maxAuthTokenCache = options.maxAuthTokenCacheSize || 0;
  this._peerTokens = new Map();
  this._peerTokenBytes = 0;
  this._tokens = [];
  this._ourTokenBytes = 0;
  this._nextTokenAlias = 0;
  this._setupTokens = [];
  this._maxRequestUpdates = options.maxRequestUpdates || 0;
  // Extensions (§ Extension Negotiation) we declare; those both sides
  // declared, once the peer's SETUP is here.
  this._extensions = (options.extensions || []).map(function (e) {
    if (!e || typeof e.option !== 'number') throw new TypeError('MoqtSession: each extension needs an option (Setup Option type)');
    return e;
  });
  this.extensions = null;
  this._heldRequests = [];           // requests held until the peer's SETUP (changesControl)
  this._malformedWindow = options.malformedWindow || 16;
  this._controlTimeout = options.controlMessageTimeout === undefined ? 10000 : options.controlMessageTimeout;
  this._dataTimeout = options.dataStreamTimeout || 0;
  this._idleTimeout = options.idleSubgroupTimeout || 0;
  this._doneTimeout = options.publishDoneTimeout === undefined ? 2000 : options.publishDoneTimeout;
  this._setupTimer = null;
  this._setupPending = null;
  this._transport = options.transport || null;
  if (options.uri !== undefined) {
    if (options.role !== 'client') throw new TypeError('MoqtSession: uri is a client option');
    this._uri = parseMoqtUri(options.uri);
    this.uri = this._uri.uri;
  } else {
    this.uri = null;
  }
  this._maxPeerRequests = options.maxPeerRequests || 0;
  this._peerRequestsRetry = options.maxPeerRequestsRetryAfter;
  this._unknownAliasTimeout = options.unknownAliasTimeout === undefined ? 2000 : options.unknownAliasTimeout;
  this._unknownAliasBytes = options.unknownAliasBytes === undefined ? 4 * 1024 * 1024 : options.unknownAliasBytes;
  this._heldBytes = 0;
  this._maxObjectSize = options.maxObjectSize === undefined ? 64 * 1024 * 1024 : options.maxObjectSize;
  this._maxBuffered = options.maxBufferedBytes === undefined ? 64 * 1024 * 1024 : options.maxBufferedBytes;
  this._bufferedBytes = 0;
}

// The peer's MAX_FILTER_RANGES (0 until its SETUP says otherwise).
// Range Filters beyond what the peer accepts are refused before sending.
MoqtSession.prototype._filtersOverPeerLimit = function (filters) {
  var n = countRanges(filters);
  if (!n || !this._peerSetup) return null;
  var max = this._peerMaxRanges();
  return n > max ? (max ? n + ' ranges exceed the peer\'s MAX_FILTER_RANGES ' + max : 'the peer accepts no range filters') : null;
};

MoqtSession.prototype._peerMaxRanges = function () {
  return this._peerSetup && this._peerSetup.maxFilterRanges ? this._peerSetup.maxFilterRanges : 0;
};

MoqtSession.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
MoqtSession.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };
MoqtSession.prototype.once = function (event, fn) { this._ee.once(event, fn); return this; };


// ── Lifecycle ──────────────────────────────────────────────────────

/**
 * Opens our control stream and sends SETUP. Call after the binding has
 * attached its listeners. Other requests may be sent right after —
 * SETUP does not have to be answered first (§ SETUP).
 */
MoqtSession.prototype.start = function () {
  if (this._started) return;
  this._started = true;
  var o = this._options;
  var setup = [];
  // § PATH, § AUTHORITY: native QUIC only; from `uri` unless given.
  var path = o.path, authority = o.authority;
  if (this._transport === 'webtransport' && (path || authority)) {
    throw new Error('MoqtSession.start: PATH and AUTHORITY are not used over WebTransport');
  }
  if (this._uri && this._transport === 'quic') {
    if (path === undefined) path = this._uri.path;
    if (authority === undefined) authority = this._uri.authority;
  }
  if (path) setup.push({ type: SETUP_OPTION.PATH, value: path });
  if (authority) setup.push({ type: SETUP_OPTION.AUTHORITY, value: authority });
  // § MOQT IMPLEMENTATION: "SHOULD send ... unless specifically configured
  // not to" — ours by default; implementation: false sends none.
  var impl = o.implementation === undefined ? IMPLEMENTATION : o.implementation;
  if (impl) setup.push({ type: SETUP_OPTION.MOQT_IMPLEMENTATION, value: impl });
  if (this._maxFilterRanges) setup.push({ type: SETUP_OPTION.MAX_FILTER_RANGES, value: this._maxFilterRanges });
  if (this._maxAuthTokenCache) setup.push({ type: SETUP_OPTION.MAX_AUTH_TOKEN_CACHE_SIZE, value: this._maxAuthTokenCache });
  if (this._maxRequestUpdates) setup.push({ type: SETUP_OPTION.MAX_REQUEST_UPDATES, value: this._maxRequestUpdates });
  this._extensions.forEach(function (e) {
    setup.push({ type: e.option, value: e.value !== undefined ? e.value : (e.option % 2 ? new Uint8Array(0) : 0) });
  });
  this._authParams(null, o.auth, true).forEach(function (t) {
    setup.push({ type: SETUP_OPTION.AUTHORIZATION_TOKEN, value: buildToken(t) });
  });
  if (o.setupOptions) setup = setup.concat(o.setupOptions);

  var st = this._openLocal('uni', 'control');
  this._controlOut = st.sid;
  this._send(st, buildMessage({ type: MSG.SETUP, options: setup }), false);
  var self = this;
  if (this._controlTimeout && !this._peerSetup) {
    this._setupTimer = setTimeout(function () {
      self._setupTimer = null;
      if (!self._peerSetup) self._fail(SessionError(SESSION_ERROR.CONTROL_MESSAGE_TIMEOUT, 'no SETUP from the peer'));
    }, this._controlTimeout);
  }
};

/** true once goaway() was called; { uri, timeout } once the peer sent one (else null). */
Object.defineProperty(MoqtSession.prototype, 'goawaySent', { get: function () { return this._goawaySent; } });
Object.defineProperty(MoqtSession.prototype, 'goawayReceived', { get: function () { return this._goawayReceived; } });

/** Graceful shutdown hint (§ GOAWAY). The client may not pass a URI. */
MoqtSession.prototype.goaway = function (uri, timeoutMs) {
  if (this._closed || this._goawaySent || this._controlOut === null) return;
  if (this.role === 'client' && uri) throw new TypeError('MoqtSession.goaway: a client must not send a URI');
  var bytes = buildMessage({ type: MSG.GOAWAY, uri: uri || '', timeout: timeoutMs || 0 });
  this._goawaySent = true;
  this._send(this._streams[this._controlOut], bytes, false);
  // § GOAWAY: after Timeout, close — GOAWAY_TIMEOUT if requests are still
  // open. 0 = no timer; the application closes when it wants.
  var self = this;
  if (timeoutMs > 0) {
    this._goawayTimer = setTimeout(function () {
      self._goawayTimer = null;
      if (self._closed) return;
      if (self.openRequests()) self.close(SESSION_ERROR.GOAWAY_TIMEOUT, 'GOAWAY timeout');
      else self.close(SESSION_ERROR.NO_ERROR, 'GOAWAY');
    }, timeoutMs);
  }
  this._checkDrained();
};

/** Closes the whole session (the binding closes the transport). */
MoqtSession.prototype.close = function (code, reason) {
  if (this._closed) return;
  code = code === undefined ? SESSION_ERROR.NO_ERROR : code;
  this._ee.emit('transport_close', code, reason || '');
  this._teardown({ code: code, reason: reason || '', local: true });
};

/** The binding reports the transport is gone. */
MoqtSession.prototype.transportClosed = function (info) {
  if (this._closed) return;
  var code = info && info.code, known = knownCode('session', code);
  var out = { code: known, reason: (info && info.reason) || '', local: false };
  if (known !== code) out.receivedCode = code;
  this._teardown(out);
};

MoqtSession.prototype._fail = function (err) {
  if (this._closed) return;
  var code = (err && typeof err.code === 'number') ? err.code : SESSION_ERROR.INTERNAL_ERROR;
  this._ee.emit('error', err);
  this.close(code, err && err.message);
};

MoqtSession.prototype._teardown = function (info) {
  this._closed = true;
  if (this._goawayTimer) { clearTimeout(this._goawayTimer); this._goawayTimer = null; }
  if (this._setupTimer) { clearTimeout(this._setupTimer); this._setupTimer = null; }
  var sids = Object.keys(this._streams);
  for (var i = 0; i < sids.length; i++) {
    var st = this._streams[sids[i]];
    if (st.timer) { clearTimeout(st.timer); st.timer = null; }
    if (st.goawayTimer) { clearTimeout(st.goawayTimer); st.goawayTimer = null; }
    clearStreamTimers(st);
    abortPartial(st, STREAM_RESET.SESSION_CLOSED);
    if (st.request) st.request._sessionClosed(info);
  }
  this._streams = {};
  this._tracksByAlias.clear();
  this._unknownAlias.forEach(function (h) { if (h.timer) clearTimeout(h.timer); });
  this._unknownAlias.clear();
  this._ee.emit('close', info);
};


// ── Streams we open ───────────────────────────────────────────────

// sendOrder: see dataSendOrder(). Emitted with 'stream_open' so the
// binding can create the stream with it.
MoqtSession.prototype._openLocal = function (kind, use, sendOrder) {
  var sid = this._nextSid++;
  var st = { sid: sid, kind: kind, use: use, local: true, finSent: false, resetSent: false,
             q: kind === 'bidi' ? new ChunkQueue() : null, finRecv: false,
             // data streams only: outgoing queue while the transport is blocked
             blocked: false, outq: null, writer: null, timer: null };
  this._streams[sid] = st;
  st.sendOrder = sendOrder !== undefined ? sendOrder : (use === 'control' ? ORDER_CONTROL : ORDER_REQUEST);
  this._ee.emit('stream_open', sid, kind, st.sendOrder);
  return st;
};

MoqtSession.prototype._send = function (st, bytes, fin) {
  if (this._closed || st.finSent || st.resetSent) return;
  // § Priorities: request streams above all objects. A stream the peer
  // opened has had no send order yet: it gets one with its first bytes.
  if (!st.local && st.sendOrder === undefined && st.kind === 'bidi') {
    var pri = st.request && st.request._subscriberPriority !== undefined ? st.request._subscriberPriority : DEFAULT_PRIORITY;
    this._requestOrder(st, pri);
  }
  if (fin) st.finSent = true;
  this._ee.emit('stream_data', st.sid, bytes, !!fin);
};

// A request stream ranks above every data stream, and among request
// streams by subscriber priority.
MoqtSession.prototype._requestOrder = function (st, subscriberPriority) {
  var order = ORDER_REQUEST + 255 - (subscriberPriority === undefined ? DEFAULT_PRIORITY : subscriberPriority);
  if (st.sendOrder === order || st.finSent || st.resetSent) return;
  st.sendOrder = order;
  this._ee.emit('stream_priority', st.sid, order);
};

MoqtSession.prototype._fin = function (st) {
  if (this._closed || st.finSent || st.resetSent) return;
  st.finSent = true;
  this._ee.emit('stream_data', st.sid, EMPTY, true);
};

// `afterFin`: a data stream may still be reset after its FIN while not
// all data is delivered (SUBGROUP_DELIVERY_TIMEOUT).
MoqtSession.prototype._reset = function (st, code, afterFin) {
  if (this._closed || st.resetSent || (st.finSent && !afterFin)) return;
  st.resetSent = true;
  clearStreamTimers(st);
  if (st.outq) this._dropQueue(st);
  if (st.timer) { clearTimeout(st.timer); st.timer = null; }
  // § Closing Subgroup Streams: with RESET_STREAM_AT, the reliable size
  // "SHOULD include the stream header", so the receiver can tell which
  // subscription the stream was (and count it for PUBLISH_DONE). Only
  // bytes already handed over count; 0 for request streams. A binding
  // without RESET_STREAM_AT resets as usual.
  var reliable = st.headerLen ? Math.min(st.headerLen, st.sent || 0) : 0;
  this._ee.emit('stream_reset', st.sid, code, reliable);
};

MoqtSession.prototype._stopSending = function (st, code) {
  clearStreamTimers(st);
  abortPartial(st, code);
  if (this._closed || st.stopSent) return;
  st.stopSent = true;
  this._ee.emit('stop_sending', st.sid, code);
};

MoqtSession.prototype._forget = function (st) {
  if (st.outq || st.timer) return;   // still has queued data or a delivery timer
  // A stream is forgotten once nothing more can flow either way.
  var sendDone = !st.local && st.kind === 'uni' ? true : (st.finSent || st.resetSent);
  var recvDone = st.local && st.kind === 'uni' ? true : (st.finRecv || st.resetRecv || st.stopSent);
  if (sendDone && recvDone) {
    if (st.authWaiting) this._authAnswered(st, true);
    clearStreamTimers(st);
    delete this._streams[st.sid];
    if (isRequestUse(st.use)) this._checkDrained();
  }
};

// § REQUEST_OK: Track Properties "are empty in PUBLISH_OK, REQUEST_UPDATE_OK,
// SUBSCRIBE_NAMESPACE_OK and PUBLISH_NAMESPACE_OK" — any there closes the session.
function checkNoProperties(m, what) {
  if (m.properties && m.properties.length) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'Track Properties in ' + what);
}

function isRequestUse(use) { return use === 'request-out' || use === 'request-in'; }

/** Requests still open, in both directions (§ GOAWAY: "open requests"). */
MoqtSession.prototype.openRequests = function () {
  var n = 0, self = this;
  Object.keys(this._streams).forEach(function (sid) { if (isRequestUse(self._streams[sid].use)) n++; });
  return n;
};

// After a GOAWAY either way: 'drained' each time no request is left open,
// so the session can be closed politely (NO_ERROR, § Graceful Session
// Migration). Emitted on its own turn, and only if still true then.
MoqtSession.prototype._checkDrained = function () {
  if (this._closed || this._drainPending || !(this._goawaySent || this._goawayReceived)) return;
  var self = this;
  this._drainPending = true;
  later(function () {
    self._drainPending = false;
    if (!self._closed && !self.openRequests()) self._ee.emit('drained');
  });
};

MoqtSession.prototype._allocRequestId = function () {
  var id = this._nextRequestId;
  this._nextRequestId += 2;
  return id;
};

MoqtSession.prototype._checkPeerRequestId = function (id) {
  if (typeof id !== 'number' || (id % 2) !== this._peerParity || this._seenRequestIds.has(id)) {
    throw SessionError(SESSION_ERROR.INVALID_REQUEST_ID, 'invalid or duplicate Request ID ' + id);
  }
  this._seenRequestIds.add(id);
};


// ═══════════════════════════════════════════════════════════════════
//  Transport input
// ═══════════════════════════════════════════════════════════════════

/** The peer opened a stream. Returns the session's id for it. */
MoqtSession.prototype.receiveStreamOpen = function (kind) {
  if (kind !== 'uni' && kind !== 'bidi') throw new TypeError("MoqtSession.receiveStreamOpen: kind must be 'uni' or 'bidi'");
  var sid = this._nextSid++;
  this._streams[sid] = { sid: sid, kind: kind, use: null, local: false, q: new ChunkQueue(),
                         finRecv: false, finSent: false, resetSent: false };
  if (kind === 'uni') this._dataTimers(this._streams[sid]);
  return sid;
};

MoqtSession.prototype.receiveStreamData = function (sid, bytes, fin) {
  if (this._closed) return;
  var st = this._streams[sid];
  if (!st || st.resetRecv || st.stopSent) return;      // already given up on
  if (st.local && st.kind === 'uni') {
    return this._fail(SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'data on a send-only stream'));
  }
  if (st.finRecv) return this._fail(SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'data after FIN'));
  st.q.push(bytes);
  if (fin) st.finRecv = true;
  this._pump(st);
  if (st.kind === 'uni') this._dataTimers(st);
};

MoqtSession.prototype.receiveStreamReset = function (sid, code) {
  if (this._closed) return;
  var st = this._streams[sid];
  if (!st) return;
  st.resetRecv = true;
  clearStreamTimers(st);
  abortPartial(st, code);
  if (st === this._streams[this._controlIn]) {
    return this._fail(SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'control stream reset'));
  }
  if (st.request) st.request._peerCancelled('reset', code);
  if (st.data && st.data.fetch) this._fetchStreamReset(st, code);
  if (st.data && st.data.track) st.data.track._dataStreamEnded(st, false, code);
  this._forget(st);
};

MoqtSession.prototype.receiveStopSending = function (sid, code) {
  if (this._closed) return;
  var st = this._streams[sid];
  if (!st) return;
  if (st.sid === this._controlOut) {
    return this._fail(SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'STOP_SENDING on control stream'));
  }
  if (st.request) st.request._peerCancelled('stop', code);
  if (st.writer) st.writer._dataStreamStopped(st, code);
  this._forget(st);
};

/**
 * Backpressure from the binding. A blocked data stream queues objects
 * inside the session instead of in the transport, so they can still be
 * dropped when they expire (§ Delivery Timeouts: "minimize the amount
 * of data buffered at the underlying transport layer"). Control and
 * request streams ignore this — their messages are small and must go.
 */
MoqtSession.prototype.receiveStreamBlocked = function (sid) {
  var st = this._streams[sid];
  if (st && st.local) st.blocked = true;
};

MoqtSession.prototype.receiveStreamWritable = function (sid) {
  var st = this._streams[sid];
  if (!st || !st.local) return;
  st.blocked = false;
  if (st.outq) this._drain(st);
};

/** All data of a FINished stream reached the peer (SUBGROUP_DELIVERY_TIMEOUT stops). */
MoqtSession.prototype.receiveStreamFinished = function (sid) {
  var st = this._streams[sid];
  if (!st) return;
  st.delivered = true;
  if (st.timer) { clearTimeout(st.timer); st.timer = null; }
  this._forget(st);
};

MoqtSession.prototype.receiveDatagram = function (bytes) {
  if (this._closed) return;
  try {
    var d = parseDatagram(bytes, 0).value;
    if (d.padding) return;
    this._deliver(d.trackAlias, {
      groupId: d.groupId, subgroupId: null, objectId: d.objectId,
      publisherPriority: d.publisherPriority, properties: d.properties,
      status: d.status === undefined ? OBJECT_STATUS.NORMAL : d.status,
      endOfGroup: d.endOfGroup, payload: d.payload, datagram: true,
    }, null);
  } catch (err) {
    this._fail(err);
  }
};


// ── Dispatch ──────────────────────────────────────────────────────

MoqtSession.prototype._pump = function (st) {
  try {
    if (st.local) return this._pumpLocalBidi(st);

    if (st.use === null) {
      if (st.kind === 'bidi') {
        if (!this._peerSetup) return this._holdForSetup(st);
        st.use = 'request-in';
      } else {
        // Peek: the type is part of what follows (SETUP's type, the
        // subgroup flags), so it stays in the queue for the real parser.
        var t = st.q.peek(parseStreamType);
        if (t === null) return this._endCheck(st);
        st.use = t.kind;
        if (t.kind !== 'control' && !this._peerSetup) return this._holdForSetup(st);
      }
    }

    switch (st.use) {
      case 'control':    return this._pumpControl(st);
      case 'request-in': return this._pumpRequestIn(st);
      case 'subgroup':   return this._pumpSubgroup(st);
      case 'fetch':      return this._pumpFetch(st);
      case 'padding':
        // Padding is meaningless: stop it.
        this._stopSending(st, STREAM_RESET.CANCELLED);
        return this._forget(st);
    }
  } catch (err) {
    this._fail(err);
  }
};

MoqtSession.prototype._holdForSetup = function (st) {
  if (this._maxObjectSize && st.q.length > this._maxObjectSize) {
    this._stopSending(st, STREAM_RESET.EXCESSIVE_LOAD);
    st.q = new ChunkQueue();
    return this._forget(st);
  }
  if (this._waitingForSetup.indexOf(st.sid) < 0) this._waitingForSetup.push(st.sid);
};

// § Resource Exhaustion: an incoming object larger than maxObjectSize — or
// more than that waiting on a stream we cannot read yet — costs its
// stream (STOP_SENDING, EXCESSIVE_LOAD), as a reset by the peer would.
MoqtSession.prototype._dropLarge = function (st) {
  this._stopSending(st, STREAM_RESET.EXCESSIVE_LOAD);
  st.q = new ChunkQueue();
  var d = st.data;
  if (d && d.fetch) this._fetchStreamReset(st, STREAM_RESET.EXCESSIVE_LOAD);
  if (d && d.track) d.track._dataStreamEnded(st, false, STREAM_RESET.EXCESSIVE_LOAD);
  this._forget(st);
};

MoqtSession.prototype._endCheck = function (st) {
  // FIN with bytes left over = the stream ended mid-structure.
  if (st.finRecv && st.q.length) {
    throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'stream ended in the middle of a message');
  }
};


// ── Control stream (peer → us) ────────────────────────────────────

MoqtSession.prototype._pumpControl = function (st) {
  if (this._controlIn === null) this._controlIn = st.sid;
  else if (this._controlIn !== st.sid) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'second control stream');

  var m;
  // While the application decides on the peer's SETUP ('setup'), what
  // follows it waits.
  while (!this._setupPending && (m = st.q.parse(parseMessage)) !== null) {
    if (!this._peerSetup) {
      if (m.type !== MSG.SETUP) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'control stream must start with SETUP');
      this._onSetup(m);
      continue;
    }
    if (m.type === MSG.GOAWAY) {
      this._onGoaway(m);
      continue;
    }
    throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' is not allowed on the control stream');
  }
  if (st.finRecv) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'control stream closed');
};

MoqtSession.prototype._onSetup = function (m) {
  var info = { options: m.options, implementation: null, path: null, authority: null };
  for (var i = 0; i < m.options.length; i++) {
    var o = m.options[i];
    if (o.type === SETUP_OPTION.MOQT_IMPLEMENTATION) info.implementation = toText(o.value);
    else if (o.type === SETUP_OPTION.PATH) info.path = toText(o.value);
    else if (o.type === SETUP_OPTION.AUTHORITY) info.authority = toText(o.value);
    else if (o.type === SETUP_OPTION.MAX_FILTER_RANGES) info.maxFilterRanges = Number(o.value);
    else if (o.type === SETUP_OPTION.MAX_AUTH_TOKEN_CACHE_SIZE) info.maxAuthTokenCacheSize = Number(o.value);
    else if (o.type === SETUP_OPTION.MAX_REQUEST_UPDATES) info.maxRequestUpdates = Number(o.value);
  }
  // § AUTHORIZATION TOKEN Setup Option: the peer's tokens, resolved.
  var toks = [];
  for (var k = 0; k < m.options.length; k++) {
    if (m.options[k].type !== SETUP_OPTION.AUTHORIZATION_TOKEN) continue;
    var raw = m.options[k].value;
    if (typeof raw === 'number' || typeof raw === 'bigint') throw SessionError(SESSION_ERROR.KEY_VALUE_FORMATTING_ERROR, 'AUTHORIZATION_TOKEN setup option is not bytes');
    toks.push({ type: PARAM.AUTHORIZATION_TOKEN, value: parseToken(raw).value });
  }
  info.auth = this._resolveAuth(toks, true).tokens;
  if (this.role === 'client' && info.path !== null) {
    throw SessionError(SESSION_ERROR.INVALID_PATH, 'PATH received from a server');
  }
  if (this.role === 'client' && info.authority !== null) {
    throw SessionError(SESSION_ERROR.INVALID_AUTHORITY, 'AUTHORITY received from a server');
  }
  // § PATH, § AUTHORITY: not over WebTransport (the URI went in CONNECT);
  // what is sent follows RFC 3986.
  if (this._transport === 'webtransport' && info.path !== null) throw SessionError(SESSION_ERROR.INVALID_PATH, 'PATH over WebTransport');
  if (this._transport === 'webtransport' && info.authority !== null) throw SessionError(SESSION_ERROR.INVALID_AUTHORITY, 'AUTHORITY over WebTransport');
  var bad = info.path !== null ? pathProblem(info.path) : null;
  if (bad) throw SessionError(SESSION_ERROR.MALFORMED_PATH, 'PATH: ' + bad);
  bad = info.authority !== null ? authorityProblem(info.authority) : null;
  if (bad) throw SessionError(SESSION_ERROR.MALFORMED_AUTHORITY, 'AUTHORITY: ' + bad);
  if (this._setupTimer) { clearTimeout(this._setupTimer); this._setupTimer = null; }

  // 'setup' (info, answer): the application may look at the peer's SETUP —
  // a path or authority it does not serve, tokens it does not accept —
  // and answer(code, reason) closes the session; answer() goes on to
  // 'ready'. It may answer later; until then nothing from the peer is
  // processed. With no listener the session goes on at once.
  if (this._ee.listenerCount('setup') === 0) return this._completeSetup(info, m.options);
  var self = this, answered = false;
  this._setupPending = info;
  this._ee.emit('setup', info, function (code, reason) {
    if (answered || self._closed) return;
    answered = true;
    if (code !== undefined && code !== null) {
      return self._fail(SessionError(code, reason || 'SETUP refused'));
    }
    try { self._completeSetup(info, m.options); } catch (err) { self._fail(err); }
  });
};

MoqtSession.prototype._completeSetup = function (info, options) {
  var resume = this._setupPending;
  this._setupPending = null;
  this._peerSetup = info;
  this._settleSetupTokens();
  this._negotiate(options);
  this._ee.emit('ready', info);

  // Streams that arrived before SETUP can be processed now — and what
  // followed SETUP on the control stream, if the application took its time.
  var held = this._waitingForSetup;
  this._waitingForSetup = [];
  for (var j = 0; j < held.length; j++) {
    var st = this._streams[held[j]];
    if (st) this._pump(st);
  }
  if (resume && this._controlIn !== null && this._streams[this._controlIn]) this._pump(this._streams[this._controlIn]);
};

/**
 * Which transport the session runs on — 'webtransport' or 'quic' — told
 * by the binding before start(). Over WebTransport, PATH and AUTHORITY
 * are neither sent nor accepted (§ PATH, § AUTHORITY); over native QUIC a
 * client with a `uri` sends both. Unknown: neither check nor derivation.
 */
/** The largest datagram the transport carries (bytes; WebTransport maxDatagramSize), told by the binding. */
MoqtSession.prototype.setMaxDatagramSize = function (n) {
  this._maxDatagramSize = n > 0 ? n : 0;
  return this;
};

MoqtSession.prototype.useTransport = function (kind) {
  if (kind !== 'webtransport' && kind !== 'quic') throw new TypeError("MoqtSession.useTransport: 'webtransport' or 'quic'");
  this._transport = kind;
  return this;
};

// The REQUEST_ERROR a reject() sends. o: { retryAfter, redirect: { uri,
// namespace, name } }; scope 'track' or 'namespace'. What the peer would
// have to close the session over is refused here instead.
MoqtSession.prototype._errorMessage = function (code, reason, o, scope, what) {
  if (o !== undefined && (o === null || typeof o !== 'object')) throw new TypeError(what + ': the third argument is { retryAfter, redirect }');
  o = o || {};
  var m = { type: MSG.REQUEST_ERROR, errorCode: code, retryInterval: retryWire(o.retryAfter), reason: reason || '' };
  var rd = o.redirect;
  if (code === REQUEST_ERROR.REDIRECT) {
    if (!rd) throw new Error(what + ': REDIRECT needs { redirect: { uri, namespace, name } }');
    if (rd.uri && this.role === 'client') throw new Error(what + ': a client cannot redirect a server to another URI');
    if (scope === 'namespace' && rd.name) throw new Error(what + ': a namespace request is redirected without a track name');
    m.redirect = { uri: rd.uri || '', namespace: rd.namespace || [], trackName: rd.name || '' };
  } else if (rd) {
    throw new Error(what + ': a redirect goes only with REQUEST_ERROR.REDIRECT');
  }
  return m;
};

// The error a received REQUEST_ERROR becomes: err.code, err.reason,
// err.retryAfter (ms, null = do not retry), err.redirect ({ uri — null for
// this session's — namespace, name }). orig: the request's { namespace,
// name }; scope 'track', 'namespace' or 'update' (a REQUEST_UPDATE's answer).
MoqtSession.prototype._requestFailed = function (m, orig, scope) {
  var err = requestError(m.errorCode, m.reason, 'request');
  err.retryAfter = m.retryInterval ? Number(m.retryInterval) - 1 : null;
  if (m.errorCode !== REQUEST_ERROR.REDIRECT) return err;
  // § REDIRECT: an answer to the requests listed there, not to an update.
  if (scope === 'update') throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'REDIRECT in answer to a REQUEST_UPDATE');
  var rd = m.redirect;
  if (rd.uri && this.role === 'server') throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'a Redirect with a Connect URI sent to a server');
  var name = toText(rd.trackName);
  if (scope === 'namespace' && name) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'a Redirect with a Track Name for a namespace request');
  var t = redirectTarget(textList(rd.namespace), name, orig || {});
  err.redirect = { uri: rd.uri || null, namespace: t.namespace };
  if (scope !== 'namespace') err.redirect.name = t.name;
  return err;
};

// § Extension Negotiation: an extension is negotiated when both sides
// declared it — by default when the peer's SETUP carries its option; an
// extension may decide itself (negotiate(ours, theirs) → value or false).
MoqtSession.prototype._negotiate = function (peerOptions) {
  var agreed = [];
  this._extensions.forEach(function (e) {
    var theirs = null;
    for (var i = 0; i < peerOptions.length; i++) if (peerOptions[i].type === e.option) { theirs = peerOptions[i].value; break; }
    if (theirs === null) return;
    var v = e.negotiate ? e.negotiate(e.value, theirs) : theirs;
    if (v === false || v === null || v === undefined) return;
    agreed.push({ option: e.option, value: v, trackProperties: e.trackProperties || [], extension: e });
  });
  this.extensions = agreed;
  // Requests held for extensions that change control messages go now.
  var held = this._heldRequests;
  this._heldRequests = [];
  for (var j = 0; j < held.length; j++) {
    var h = held[j];
    var over = h.filters ? this._filtersOverPeerLimit(rangeFiltersOf(h.msg.params)) : null;
    if (over) this._failHeld(h.st, REQUEST_ERROR.INVALID_FILTER, over);
    else this._sendRequest(h.st, h.msg, h.auth);
  }
};

// A request that never went out fails here as if the peer had refused it:
// its stream is reset (nothing was sent on it), its object hears the error.
MoqtSession.prototype._failHeld = function (st, code, reason) {
  this._reset(st, STREAM_RESET.CANCELLED);
  this._stopSending(st, STREAM_RESET.CANCELLED);
  if (st.request && st.request._onMessage) {
    st.request._onMessage({ type: MSG.REQUEST_ERROR, errorCode: code, retryInterval: 0, reason: reason });
  }
  this._forget(st);
};

// § Mandatory to Understand Track Properties (0x4000–0x7FFF). We
// understand those of the extensions we implement; the peer, those of
// extensions it negotiated. The first type in `props` not understood, or null.
function isMandatory(t) { return t >= 0x4000 && t <= 0x7FFF; }
MoqtSession.prototype._unknownMandatory = function (props, ours) {
  var known = {}, list = ours ? this._extensions : (this.extensions || []);
  list.forEach(function (e) { (e.trackProperties || []).forEach(function (t) { known[t] = true; }); });
  var all = allProperties(props);
  for (var i = 0; i < all.length; i++) {
    var t = Number(all[i].type);
    if (isMandatory(t) && !known[t]) return t;
  }
  return null;
};

MoqtSession.prototype._onGoaway = function (m) {
  if (this._goawayReceived) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'second GOAWAY');
  if (this.role === 'server' && m.uri) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'GOAWAY with a URI from a client');
  this._goawayReceived = { uri: m.uri || null, timeout: Number(m.timeout) };
  this._ee.emit('goaway', this._goawayReceived);
  this._checkDrained();
};


// ── Request streams the peer opened ───────────────────────────────

MoqtSession.prototype._pumpRequestIn = function (st) {
  var m;
  while (!st.resetRecv && (m = st.q.parse(parseMessage)) !== null) {
    this._received(st, m);
    if (!st.request) {
      if (!REQUEST_FIRST[m.type]) {
        throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' cannot open a request stream');
      }
      this._checkPeerRequestId(m.requestId);
      if (this._overPeerRequests(st)) this._rejectLoad(st, m);
      else if (m.authError) this._rejectAuth(st, m);
      else if (m.namespace && isSessionNamespace(m.namespace)) this._rejectSessionLevel(st, m);
      else if (m.namespace && isDotNamespace(m.namespace)) this._rejectSessionLevel(st, m, 'the "." namespace is reserved');
      else if (m.type === MSG.SUBSCRIBE) this._onSubscribe(st, m);
      else if (m.type === MSG.PUBLISH) this._onPublish(st, m);
      else if (m.type === MSG.FETCH) this._onFetch(st, m);
      else if (m.type === MSG.TRACK_STATUS) this._onTrackStatus(st, m);
      else if (m.type === MSG.PUBLISH_NAMESPACE || m.type === MSG.SUBSCRIBE_NAMESPACE ||
               m.type === MSG.SUBSCRIBE_TRACKS) this._onNamespaceRequest(st, m);
      else this._rejectUnsupported(st, m);
      continue;
    }
    if (m.type === MSG.GOAWAY) { this._requestGoaway(st, m); continue; }
    st.request._onMessage(m);
  }
  this._endCheck(st);
  if (st.finRecv && st.request) st.request._peerFin();
  this._forget(st);
};

// § GOAWAY on a request stream: migrate only this request. The request
// object hears 'goaway' ({ uri — null for this session's — timeout }); a
// TRACK_STATUS has nothing to migrate and takes it silently.
MoqtSession.prototype._requestGoaway = function (st, m) {
  if (st.goawayRecv) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'second GOAWAY on a request stream');
  if (this.role === 'server' && m.uri) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'GOAWAY with a URI from a client');
  st.goawayRecv = true;
  var info = { uri: m.uri || null, timeout: Number(m.timeout) };
  if (st.request && st.request._ee && !st.request._closed) st.request._ee.emit('goaway', info);
};

// Sends GOAWAY on one request's stream; after timeoutMs (0 = none) the
// stream is reset with GOING_AWAY and the request ends here as if the
// peer had cancelled it (code GOING_AWAY). false when the stream is
// already closed for sending.
function requestGoaway(target, st, uri, timeoutMs, what) {
  var s = target._session;
  if (s._closed || target._closed || !st || st.finSent || st.resetSent) return false;
  if (st.goawaySent) throw new Error(what + ': GOAWAY was already sent on this request');
  if (uri && s.role === 'client') throw new TypeError(what + ': a client must not send a URI');
  s._send(st, buildMessage({ type: MSG.GOAWAY, uri: uri || '', timeout: timeoutMs || 0 }), false);
  st.goawaySent = true;
  if (timeoutMs > 0) {
    st.goawayTimer = setTimeout(function () {
      st.goawayTimer = null;
      if (s._closed || target._closed || !s._streams[st.sid]) return;
      s._reset(st, STREAM_RESET.GOING_AWAY);
      s._stopSending(st, STREAM_RESET.GOING_AWAY);
      st.request._peerCancelled('reset', STREAM_RESET.GOING_AWAY);
      s._forget(st);
    }, timeoutMs);
  }
  return true;
}

MoqtSession.prototype._rejectUnsupported = function (st, m, code, reason, retryAfter) {
  st.request = { _onMessage: function () {}, _peerFin: function () {}, _peerCancelled: function () {},
                 _sessionClosed: function () {} };
  this._send(st, buildMessage({ type: MSG.REQUEST_ERROR, errorCode: code === undefined ? REQUEST_ERROR.NOT_SUPPORTED : code,
    retryInterval: retryWire(retryAfter), reason: reason || MSG_NAMES[m.type] + ' is not supported' }), true);
};

// § Subscription Amplification / State maintenance: at maxPeerRequests
// open requests from the peer, a new one is refused with EXCESSIVE_LOAD
// before the application sees it.
MoqtSession.prototype._overPeerRequests = function (st) {
  if (!this._maxPeerRequests) return false;
  var n = 0, streams = this._streams;
  Object.keys(streams).forEach(function (sid) {
    var x = streams[sid];
    if (x.use === 'request-in' && x.request) n++;          // the new one has no request yet
  });
  return n >= this._maxPeerRequests;
};
MoqtSession.prototype._rejectLoad = function (st, m) {
  if (m.type === MSG.PUBLISH) this._retireAlias(m.trackAlias);
  this._rejectUnsupported(st, m, REQUEST_ERROR.EXCESSIVE_LOAD, 'too many open requests', this._peerRequestsRetry);
};

// Every message on a request stream, before it is handled: the answer
// to a message of ours releases its tokens; a request or an update gets
// its tokens resolved (m.auth), or m.authError when they fail it.
var ANSWERS = {};
[MSG.SUBSCRIBE_OK, MSG.FETCH_OK, MSG.REQUEST_OK, MSG.REQUEST_ERROR].forEach(function (t) { ANSWERS[t] = true; });

MoqtSession.prototype._received = function (st, m) {
  if (ANSWERS[m.type]) { this._authAnswered(st, false); this._answered(st); return; }
  if (!REQUEST_FIRST[m.type] && m.type !== MSG.REQUEST_UPDATE) return;
  var toks = (m.params || []).filter(function (p) { return p.type === PARAM.AUTHORIZATION_TOKEN; });
  var r = this._resolveAuth(toks, false);
  m.auth = r.tokens;
  if (r.error) m.authError = { code: r.error, reason: r.reason };
};

// A request whose tokens fail it never reaches the application.
MoqtSession.prototype._rejectAuth = function (st, m) {
  if (m.type === MSG.PUBLISH) this._retireAlias(m.trackAlias);
  this._rejectUnsupported(st, m, m.authError.code, m.authError.reason);
};

// § Session-Level Tracks and Namespaces: requests under ".session" are
// the implementation's. None is defined here, so every one is refused
// with DOES_NOT_EXIST without reaching the application. A PUBLISH's
// alias is retired, so its objects are dropped.
MoqtSession.prototype._rejectSessionLevel = function (st, m, reason) {
  if (m.type === MSG.PUBLISH) this._retireAlias(m.trackAlias);
  this._rejectUnsupported(st, m, REQUEST_ERROR.DOES_NOT_EXIST, reason || 'unknown session-level track or namespace');
};

// Not for the application to publish under: ".session" (the
// implementation's) and "." (reserved for nothing).
function reservedNamespace(ns) {
  if (isSessionNamespace(ns)) return 'the ".session" namespace belongs to the implementation';
  if (isDotNamespace(ns)) return 'the "." namespace is reserved';
  return null;
}

// Responses on streams we opened (our SUBSCRIBE / PUBLISH).
MoqtSession.prototype._pumpLocalBidi = function (st) {
  var m;
  while (!st.resetRecv && (m = st.q.parse(parseMessage)) !== null) {
    this._received(st, m);
    if (m.type === MSG.GOAWAY) { this._requestGoaway(st, m); continue; }
    st.request._onMessage(m);
  }
  this._endCheck(st);
  if (st.finRecv) st.request._peerFin();
  this._forget(st);
};


// ═══════════════════════════════════════════════════════════════════
//  Subscribing
// ═══════════════════════════════════════════════════════════════════

/**
 * Subscribe to a track.
 *
 * @param {object} o
 *   namespace  [string|Uint8Array, ...]    required
 *   name       string|Uint8Array           required
 *   forward    boolean                     default true (spec default)
 *   priority   0..255                      SUBSCRIBER_PRIORITY (default 128)
 *   groupOrder 1 asc | 2 desc
 *   filter     LOCATION_FILTER value       e.g. { filterType: LOCATION_FILTER.NEXT_OBJECT }
 *   fill       also fetch what was already published (§ Fill Semantics):
 *              1 = from the start of the current group, N = N−1 groups
 *              further back — and then, unless `filter` is given, the
 *              subscription starts at the Next Object, so nothing
 *              arrives twice (§ Joining an Ongoing Track). Or
 *              { groups | filter, timeout, priority, groupOrder };
 *              {} = no fill filter: the fill range is the subscription's
 *              own filter (the whole track up to Largest Object if none).
 *              Fill objects come through 'object' with fill: true; what
 *              is known about gaps through 'range'.
 *   newGroup   true: ask the original publisher to start a new group
 *              (NEW_GROUP_REQUEST 0); see also track.requestNewGroup()
 *   rendezvousTimeout  ms a relay may wait for a publisher to appear
 *   includeProperties  false: SUBSCRIBE_OK without Track Properties
 *   auth       tokens: { type, value }, an AuthToken, or a list
 *   params     extra raw parameters
 * @param {function(Error|null, Track)} cb  once SUBSCRIBE_OK or REQUEST_ERROR arrives
 * @returns {Track}  usable at once (on/close); established when cb fires
 */
MoqtSession.prototype.subscribe = function (o, cb) {
  if (!o) throw new TypeError('MoqtSession.subscribe: options required');
  checkNamespace(o.namespace, 'MoqtSession.subscribe');
  if (typeof cb !== 'function') throw new TypeError('MoqtSession.subscribe: callback required');

  var track = new Track(this, o.namespace, o.name);
  track._options = o;
  track._partial = !!o.partialObjects;
  if (this._closed) { later(cb, SessionError(SESSION_ERROR.NO_ERROR, 'session is closed')); return track; }
  if (this._goawayReceived) {
    later(cb, requestError(REQUEST_ERROR.GOING_AWAY, 'peer sent GOAWAY'));
    return track;
  }
  var tooMany = this._filtersOverPeerLimit(o.rangeFilters);
  if (tooMany) { later(cb, requestError(REQUEST_ERROR.INVALID_FILTER, tooMany)); return track; }
  var hasFill = o.fill !== undefined && o.fill !== null && o.fill !== false;
  var relativeFill = o.fill === true || typeof o.fill === 'number' || (hasFill && o.fill.groups !== undefined);
  if (relativeFill && !o.filter) {
    o = Object.assign({}, o, { filter: { filterType: LOCATION_FILTER.NEXT_OBJECT } });
  }
  var st = this._openLocal('bidi', 'request-out',
    ORDER_REQUEST + 255 - (o.priority === undefined ? DEFAULT_PRIORITY : o.priority));
  st.request = track;
  track._stream = st;
  track._requestId = this._allocRequestId();
  track._cb = cb;
  this._awaitingOk.add(track);
  track._groupOrder = o.groupOrder;
  track._rangeFilters = o.rangeFilters || [];
  track._filter = o.filter || null;
  if (hasFill) {
    var fill = normalizeFill(o.fill, track._rangeFilters);
    track._fill = fill;
    this._fetchTargets.set(track._requestId, { requestId: track._requestId, target: track, fill: fill });
  }

  this._sendRequest(st, {
    type: MSG.SUBSCRIBE, requestId: track._requestId,
    namespace: o.namespace, trackName: o.name, params: subscriptionParams(o),
  }, o.auth);
  return track;
};

// SUBSCRIBE from the peer: we are the publisher. The TrackWriter IS the
// request: the application gets it at once ('subscribe' event), can
// listen to it before answering (a cancel can come first), and answers
// with writer.accept() / writer.reject().
MoqtSession.prototype._onSubscribe = function (st, m) {
  var req = describeParams(m.params, {
    requestId: m.requestId, auth: m.auth,
    namespace: textList(m.namespace),
    name: toText(m.trackName),
    forward: true,
    priority: DEFAULT_PRIORITY,
    rendezvousTimeout: 0,
    includeProperties: 1,
    params: m.params,
  });
  req.rangeFilters = rangeFiltersOf(m.params);
  var fp = getParam(m.params, PARAM.FILL_PARAMETERS);
  if (fp !== undefined) req.fill = describeFill(fp, req);
  var writer = new TrackWriter(this, st, req.namespace, req.name, false);
  exposeRequest(writer, req);
  writer._applySubscriber(req, true);
  writer._requestId = m.requestId;
  writer._filter = req.filter || null;
  writer._rangeFilters = req.rangeFilters;
  writer._answered = false;
  st.request = writer;
  // § Range Filters: over MAX_FILTER_RANGES, repeated, or malformed →
  // INVALID_FILTER, before the application sees the request.
  var bad = checkRangeFilters(req.rangeFilters, this._maxFilterRanges, OBJECT_RANGE_FILTERS) ||
            (req.fill ? checkRangeFilters(req.fill.rangeFilters, this._maxFilterRanges, OBJECT_RANGE_FILTERS) : null);
  if (bad) {
    writer._answered = true;
    writer._closed = true;
    this._send(st, buildMessage({ type: MSG.REQUEST_ERROR, errorCode: REQUEST_ERROR.INVALID_FILTER,
      retryInterval: 0, reason: bad }), true);
    return;
  }
  if (this._ee.listenerCount('subscribe') === 0) {
    writer.reject(REQUEST_ERROR.NOT_SUPPORTED, 'SUBSCRIBE is not served here');
    return;
  }
  this._ee.emit('subscribe', writer);
};

// Copies the friendly view of a received request onto the object that
// represents it (sub.namespace, sub.filter, sub.fill …). Names the object
// already has — methods, live getters such as `forward` — are kept.
function exposeRequest(target, req) {
  for (var k in req) if (!(k in target)) target[k] = req[k];
}


// ═══════════════════════════════════════════════════════════════════
//  FETCH (§ Fetch, § FETCH, § FETCH_OK)
// ═══════════════════════════════════════════════════════════════════

/**
 * Fetch objects already published, without subscribing.
 *
 * @param {object} o
 *   namespace, name   required
 *   filter            LOCATION_FILTER value (default: the whole track up
 *                     to Largest Object)
 *   groupOrder        GROUP_ORDER.* (default: the publisher's)
 *   priority          SUBSCRIBER_PRIORITY
 *   timeout           FILL_TIMEOUT (ms) — how long a relay may wait upstream
 *   rangeFilters      as for subscribe()
 *   includeProperties false: FETCH_OK without Track Properties
 *   auth              tokens (see Authorization tokens)
 *   params            extra raw parameters
 * @param {function(Error|null, Fetch)} cb  on FETCH_OK / REQUEST_ERROR.
 *   Objects can arrive before it (the draft allows the publisher to
 *   start before it knows the End Location).
 * @returns {Fetch}  'object', 'range', 'end' (all delivered), 'error', 'close'
 */
MoqtSession.prototype.fetch = function (o, cb) {
  if (!o) throw new TypeError('MoqtSession.fetch: options required');
  checkNamespace(o.namespace, 'MoqtSession.fetch');
  if (typeof cb !== 'function') throw new TypeError('MoqtSession.fetch: callback required');
  var f = new Fetch(this, o);
  f._options = o;
  f._partial = !!o.partialObjects;
  if (this._closed) { later(cb, SessionError(SESSION_ERROR.NO_ERROR, 'session is closed')); return f; }
  if (this._goawayReceived) { later(cb, requestError(REQUEST_ERROR.GOING_AWAY, 'peer sent GOAWAY')); return f; }
  var tooMany = this._filtersOverPeerLimit(o.rangeFilters);
  if (tooMany) { later(cb, requestError(REQUEST_ERROR.INVALID_FILTER, tooMany)); return f; }
  var st = this._openLocal('bidi', 'request-out', ORDER_REQUEST + 255 - (o.priority === undefined ? DEFAULT_PRIORITY : o.priority));
  st.request = f;
  f._stream = st;
  f._requestId = this._allocRequestId();
  f._cb = cb;
  this._fetchTargets.set(f._requestId, { requestId: f._requestId, target: f,
    fill: { filter: o.filter || null, groupOrder: o.groupOrder, rangeFilters: o.rangeFilters || [] } });
  var params = [];
  if (o.priority !== undefined) params.push({ type: PARAM.SUBSCRIBER_PRIORITY, value: o.priority });
  if (o.filter) params.push({ type: PARAM.LOCATION_FILTER, value: o.filter });
  if (o.groupOrder !== undefined) params.push({ type: PARAM.GROUP_ORDER, value: o.groupOrder });
  if (o.timeout !== undefined) params.push({ type: PARAM.FILL_TIMEOUT, value: o.timeout });
  if (o.includeProperties !== undefined) params.push({ type: PARAM.INCLUDE_PROPERTIES, value: o.includeProperties ? 1 : 0 });
  params = params.concat(filterParams(o.rangeFilters));
  if (o.params) params = params.concat(o.params);
  this._sendRequest(st, { type: MSG.FETCH, requestId: f._requestId,
    namespace: o.namespace, trackName: o.name, params: params }, o.auth);
  return f;
};

// FETCH from the peer: we hold the objects. The application gets a
// FetchRequest (below) — the request, its answer and its data stream.
MoqtSession.prototype._onFetch = function (st, m) {
  var req = describeParams(m.params, {
    requestId: m.requestId, auth: m.auth, namespace: textList(m.namespace), name: toText(m.trackName),
    priority: DEFAULT_PRIORITY, params: m.params,
  });
  if (req.filter === undefined) req.filter = null;
  req.rangeFilters = rangeFiltersOf(m.params);
  var t = getParam(m.params, PARAM.FILL_TIMEOUT);
  if (t !== undefined) req.timeout = Number(t);
  var fr = new FetchRequest(this, st, req);
  st.request = fr;

  var bad = checkRangeFilters(req.rangeFilters, this._maxFilterRanges, OBJECT_RANGE_FILTERS);
  if (bad || this._ee.listenerCount('fetch') === 0) {
    fr.reject(bad ? REQUEST_ERROR.INVALID_FILTER : REQUEST_ERROR.NOT_SUPPORTED, bad || 'FETCH is not served here');
    return;
  }
  this._ee.emit('fetch', fr);
};


// ═══════════════════════════════════════════════════════════════════
//  TRACK_STATUS (§ TRACK_STATUS)
// ═══════════════════════════════════════════════════════════════════

/**
 * What a SUBSCRIBE would answer, without subscribing.
 * cb(err, { largest, properties, params })
 */
MoqtSession.prototype.trackStatus = function (o, cb) {
  if (!o) throw new TypeError('MoqtSession.trackStatus: options required');
  checkNamespace(o.namespace, 'MoqtSession.trackStatus');
  if (typeof cb !== 'function') throw new TypeError('MoqtSession.trackStatus: callback required');
  if (this._closed) { later(cb, SessionError(SESSION_ERROR.NO_ERROR, 'session is closed')); return; }
  if (this._goawayReceived) { later(cb, requestError(REQUEST_ERROR.GOING_AWAY, 'peer sent GOAWAY')); return; }
  var self = this, answered = false;
  var st = this._openLocal('bidi', 'request-out');
  function answer(err, info) { if (answered) return; answered = true; cb(err, info); }
  st.request = {
    _onMessage: function (m) {
      if (m.type === MSG.REQUEST_OK) {
        checkParams(m.params, PARAMS_FOR.ok.trackStatus, 'TRACK_STATUS_OK');
        var info = describeParams(m.params, { properties: m.properties, params: m.params, largest: null });
        answer(null, info);
      } else if (m.type === MSG.REQUEST_ERROR) {
        answer(self._requestFailed(m, o, 'track'));
      } else {
        throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' in answer to TRACK_STATUS');
      }
    },
    _peerFin: function () {
      self._fin(st);
      answer(SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'TRACK_STATUS closed without an answer'));
    },
    _peerCancelled: function (how, code) { answer(requestError(code, 'TRACK_STATUS cancelled by peer', 'stream')); },
    _sessionClosed: function (info) { answer(SessionError(info.code, 'session closed')); },
  };
  this._sendRequest(st, { type: MSG.TRACK_STATUS, requestId: this._allocRequestId(),
    namespace: o.namespace, trackName: o.name, params: trackStatusParams(o) }, o.auth);
};

// TRACK_STATUS from the peer. The application gets the request object:
//   ts.namespace, ts.name, ts.params
//   ts.accept({ largest, properties })   what SUBSCRIBE_OK would say
//   ts.reject(code, reason)              default DOES_NOT_EXIST
//   'cancel' (code)                      the peer gave up (also before the answer)
// The stream is closed with a FIN after the answer (§ TRACK_STATUS).
MoqtSession.prototype._onTrackStatus = function (st, m) {
  var ts = new TrackStatusRequest(this, st, describeParams(m.params, {
    requestId: m.requestId, auth: m.auth, namespace: textList(m.namespace), name: toText(m.trackName),
    includeProperties: 1, params: m.params }));
  st.request = ts;
  if (this._ee.listenerCount('trackStatus') === 0) {
    ts.reject(REQUEST_ERROR.NOT_SUPPORTED, 'TRACK_STATUS is not served here');
    return;
  }
  this._ee.emit('trackStatus', ts);
};

function TrackStatusRequest(session, st, req) {
  this._ee = new EventEmitter();
  this._session = session;
  this._st = st;
  this._answered = false;
  this._closed = false;
  exposeRequest(this, req);
}
TrackStatusRequest.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
TrackStatusRequest.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };
Object.defineProperty(TrackStatusRequest.prototype, 'closed', { get: function () { return this._closed; } });

TrackStatusRequest.prototype._checkAnswer = function (what) {
  if (this._answered) throw new Error('TrackStatusRequest.' + what + '(): already answered');
  if (this._closed) throw new Error('TrackStatusRequest.' + what + '(): the request is over (cancelled by the peer, or the session closed)');
  this._answered = true;
  this._closed = true;
};
TrackStatusRequest.prototype.accept = function (o) {
  this._checkAnswer('accept');
  o = o || {};
  var params = [];
  if (o.largest) params.push({ type: PARAM.LARGEST_OBJECT, value: o.largest });
  this._session._send(this._st, buildMessage({ type: MSG.REQUEST_OK, params: params,
    properties: this.includeProperties === 0 ? [] : (o.properties || []) }), true);
  this._session._forget(this._st);
};
TrackStatusRequest.prototype.reject = function (code, reason, o) {
  this._checkAnswer('reject');
  var m = this._session._errorMessage(code === undefined ? REQUEST_ERROR.DOES_NOT_EXIST : code, reason, o, 'track', 'TrackStatusRequest.reject()');
  this._session._send(this._st, buildMessage(m), true);
  this._session._forget(this._st);
};
TrackStatusRequest.prototype._onMessage = function (msg) {
  throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[msg.type] + ' after TRACK_STATUS (no updates allowed)');
};
TrackStatusRequest.prototype._peerFin = function () {};
TrackStatusRequest.prototype._peerCancelled = function (how, code) {
  if (this._closed) return;
  this._closed = true;
  this._session._reset(this._st, STREAM_RESET.CANCELLED);
  this._session._forget(this._st);
  this._ee.emit('cancel', knownCode('stream', code));
};
TrackStatusRequest.prototype._sessionClosed = function () { this._closed = true; };


// ═══════════════════════════════════════════════════════════════════
//  Authorization tokens (§ AUTHORIZATION TOKEN Parameter,
//  § Authorization Token Compression)
// ═══════════════════════════════════════════════════════════════════
//
// The application sees whole tokens — { type, value } — both ways; the
// session handles the aliases:
//
//   sending   `auth` on any request or update: a { type, value } (sent as
//             USE_VALUE), an AuthToken from session.registerToken(), or a
//             list of them. An AuthToken is REGISTERed on first use when
//             the peer's MAX_AUTH_TOKEN_CACHE_SIZE has room, then sent as
//             USE_ALIAS — on another request stream only once the message
//             that registered it was answered; until then, and whenever
//             there is no room, the whole value goes. delete() sends
//             DELETE with the next message, once no message using the
//             alias is waiting for its answer.
//   receiving the peer's aliases are resolved; requests get `auth`: the
//             tokens in full. REGISTER over our MAX_AUTH_TOKEN_CACHE_SIZE
//             → AUTH_TOKEN_CACHE_OVERFLOW (in SETUP: used as a value); a
//             second REGISTER of an alias → DUPLICATE_AUTH_TOKEN_ALIAS;
//             an unknown alias, or the same token twice in one message →
//             the request is refused with MALFORMED_AUTH_TOKEN before the
//             application sees it. (The draft says to "reject the
//             message" with UNKNOWN_AUTH_TOKEN_ALIAS, which is defined
//             only as a session error code; we reject the request, as the
//             text intends, with the request code that fits.)
//             Registrations take effect even when the request fails.
//
// Validating a token, and expiry (EXPIRED_AUTH_TOKEN), are the
// application's: the session keeps an expired alias until the sender
// deletes it.

var TOKEN_OVERHEAD = 16;   // § MAX_AUTH_TOKEN_CACHE_SIZE: 16 bytes + the value

/**
 * A token the session may send by alias. Pass it as `auth`.
 *   o.type   Token Type (IANA "MOQT Auth Token Type"; 0 = agreed out of band)
 *   o.value  bytes or a string
 */
MoqtSession.prototype.registerToken = function (o) {
  if (!o || o.value === undefined) throw new TypeError('MoqtSession.registerToken: { type, value } required');
  var t = new AuthToken(this, o);
  this._tokens = this._tokens.filter(function (x) { return x._state !== 'deleted'; });
  this._tokens.push(t);
  return t;
};

function AuthToken(session, o) {
  this._session = session;
  this.type = o.type || 0;
  this.value = toBytesValue(o.value);
  this.alias = null;
  this._state = 'new';          // new | pending (REGISTER sent, unanswered) | registered | deleted
  this._regStream = null;       // the stream whose message carried the REGISTER
  this._uses = 0;               // messages sent with USE_ALIAS, not yet answered
  this._deleteWanted = false;
}

/** Retire the alias (DELETE, with the next message that can carry it). */
AuthToken.prototype.delete = function () {
  if (this._state === 'deleted') return;
  if (this._state === 'new') { this._state = 'deleted'; return; }
  this._deleteWanted = true;
};

Object.defineProperty(AuthToken.prototype, 'size', { get: function () { return TOKEN_OVERHEAD + this.value.length; } });

function toBytesValue(v) {
  if (typeof v === 'string') return new TextEncoder().encode(v);
  if (v instanceof Uint8Array) return v;
  if (ArrayBuffer.isView(v)) return new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
  throw new TypeError('token value must be bytes or a string');
}

function sameToken(a, b) {
  if (Number(a.type) !== Number(b.type) || a.value.length !== b.value.length) return false;
  for (var i = 0; i < a.value.length; i++) if (a.value[i] !== b.value[i]) return false;
  return true;
}

// The AUTHORIZATION_TOKEN parameters for one outgoing message on `st`
// that will be answered, and the record of what it used (released by
// _authAnswered when the answer comes).
MoqtSession.prototype._authParams = function (st, auth, setup, update) {
  var list = auth === undefined || auth === null ? [] : (Array.isArray(auth) ? auth : [auth]);
  var used = [];
  var out = [];
  var peerMax = this._peerSetup && this._peerSetup.maxAuthTokenCacheSize ? this._peerSetup.maxAuthTokenCacheSize : 0;
  for (var i = 0; i < list.length; i++) {
    var t = list[i];
    if (!(t instanceof AuthToken)) {
      out.push({ aliasType: TOKEN_ALIAS.USE_VALUE, tokenType: t.type || 0, value: toBytesValue(t.value) });
      continue;
    }
    if (t._session !== this) throw new Error('MoqtSession: that token belongs to another session');
    if (t._state === 'deleted' || t._deleteWanted) throw new Error('MoqtSession: that token was deleted');
    if (t._state === 'registered' || (t._state === 'pending' && t._regStream === st)) {
      out.push({ aliasType: TOKEN_ALIAS.USE_ALIAS, alias: t.alias });
      t._uses++;
      used.push({ token: t, use: true });
      continue;
    }
    // § SETUP: REGISTER before the peer's limit is known; one that does
    // not fit is treated by the peer as a value, and purged here when its
    // SETUP arrives (_settleSetupTokens).
    var fits = setup || (t._state === 'new' && this._ourTokenBytes + t.size <= peerMax);
    if (t._state === 'new' && fits) {
      t.alias = this._nextTokenAlias++;
      t._state = 'pending';
      t._regStream = st;
      this._ourTokenBytes += t.size;
      out.push({ aliasType: TOKEN_ALIAS.REGISTER, alias: t.alias, tokenType: t.type, value: t.value });
      used.push({ token: t, register: true });
      if (setup) this._setupTokens.push(t);
      continue;
    }
    out.push({ aliasType: TOKEN_ALIAS.USE_VALUE, tokenType: t.type, value: t.value });
  }
  // Deletions ride along when nothing waits on the alias any more.
  var self = this;
  if (!setup) {
    this._tokensToDelete().forEach(function (t) {
      out.push({ aliasType: TOKEN_ALIAS.DELETE, alias: t.alias });
      t._state = 'deleted';
      self._ourTokenBytes -= t.size;
    });
  }
  if (st && !setup) (st.authWaiting || (st.authWaiting = [])).push({ used: used, update: !!update });
  return out;
};

MoqtSession.prototype._tokensToDelete = function () {
  var out = [];
  this._ourTokens().forEach(function (t) {
    if (t._deleteWanted && t._state === 'registered' && t._uses === 0) out.push(t);
  });
  return out;
};

// Tokens of ours that hold an alias.
MoqtSession.prototype._ourTokens = function () {
  var out = [];
  this._tokens.forEach(function (t) { if (t._state === 'pending' || t._state === 'registered') out.push(t); });
  return out;
};

// The answer to a message of ours arrived (or its stream ended): what it
// registered is registered — the peer keeps a REGISTER even when the
// request fails — and its uses of aliases are over.
MoqtSession.prototype._authAnswered = function (st, all) {
  if (!st.authWaiting) return;
  var n = all ? st.authWaiting.length : 1;
  for (var k = 0; k < n && st.authWaiting.length; k++) {
    var entry = st.authWaiting.shift(), used = entry.used;
    if (entry.update) st.updatesOut--;
    for (var i = 0; i < used.length; i++) {
      var u = used[i];
      if (u.register && u.token._state === 'pending') { u.token._state = 'registered'; u.token._regStream = null; }
      if (u.use) u.token._uses--;
    }
  }
  // Updates that waited for room.
  if (all) { st.updateQueue = null; return; }
  while (st.updateQueue && st.updateQueue.length) {
    var max = this._peerSetup && this._peerSetup.maxRequestUpdates ? this._peerSetup.maxRequestUpdates : 0;
    if (max && st.updatesOut >= max) break;
    var q = st.updateQueue.shift();
    this._sendRequest(st, q.msg, q.auth);
  }
};

// The peer's SETUP arrived: our SETUP REGISTERs that did not fit in its
// cache were taken as values — those aliases do not exist (§ AUTHORIZATION
// TOKEN Setup Option); the rest are registered.
MoqtSession.prototype._settleSetupTokens = function () {
  var max = this._peerSetup.maxAuthTokenCacheSize || 0, used = 0, self = this;
  this._setupTokens.forEach(function (t) {
    if (t._state !== 'pending') return;
    if (used + t.size <= max) { used += t.size; t._state = 'registered'; t._regStream = null; }
    else { t._state = 'new'; t.alias = null; self._ourTokenBytes -= t.size; }
  });
  this._setupTokens = [];
};

// The peer's tokens in a message. Session errors are thrown; a problem
// that fails only this message comes back as { error, reason }.
// Every REGISTER is applied first, whatever else is wrong.
MoqtSession.prototype._resolveAuth = function (params, setup) {
  var tokens = [], error = null, reason = '';
  for (var i = 0; i < (params || []).length; i++) {
    var tok = params[i].value;
    switch (tok.aliasType) {
      case TOKEN_ALIAS.REGISTER: {
        if (this._peerTokens.has(tok.alias)) throw SessionError(SESSION_ERROR.DUPLICATE_AUTH_TOKEN_ALIAS, 'token alias ' + tok.alias + ' registered twice');
        var t = { type: tok.tokenType, value: tok.value };
        var size = TOKEN_OVERHEAD + tok.value.length;
        if (this._peerTokenBytes + size > this._maxAuthTokenCache) {
          if (!setup) throw SessionError(SESSION_ERROR.AUTH_TOKEN_CACHE_OVERFLOW, 'token cache over MAX_AUTH_TOKEN_CACHE_SIZE');
          tokens.push(t);                         // § SETUP: used as a value
          break;
        }
        this._peerTokens.set(tok.alias, { type: t.type, value: t.value, size: size });
        this._peerTokenBytes += size;
        tokens.push(t);
        break;
      }
      case TOKEN_ALIAS.USE_VALUE:
        tokens.push({ type: tok.tokenType, value: tok.value });
        break;
      case TOKEN_ALIAS.USE_ALIAS:
      case TOKEN_ALIAS.DELETE: {
        if (setup) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'token DELETE / USE_ALIAS in SETUP');
        var known = this._peerTokens.get(tok.alias);
        if (!known) { error = REQUEST_ERROR.MALFORMED_AUTH_TOKEN; reason = 'unknown token alias ' + tok.alias; break; }
        if (tok.aliasType === TOKEN_ALIAS.USE_ALIAS) { tokens.push({ type: known.type, value: known.value }); break; }
        this._peerTokens.delete(tok.alias);
        this._peerTokenBytes -= known.size;
        break;
      }
    }
  }
  // § "An Authorization Token MAY be repeated within a message as long as
  // the combination of Token Type and Token Value are unique".
  for (var a = 0; a < tokens.length && !error; a++) {
    for (var b = a + 1; b < tokens.length; b++) {
      if (sameToken(tokens[a], tokens[b])) { error = REQUEST_ERROR.MALFORMED_AUTH_TOKEN; reason = 'the same token twice'; break; }
    }
  }
  if (error && setup) throw SessionError(SESSION_ERROR.MALFORMED_AUTH_TOKEN, reason);
  return { tokens: tokens, error: error, reason: reason };
};


// Send a request or REQUEST_UPDATE (it will be answered) with its tokens.
// § MAX_REQUEST_UPDATES: at the peer's limit, an update waits here until
// an earlier one is answered.
MoqtSession.prototype._sendRequest = function (st, msg, auth) {
  // § Session initialization: with an extension that changes control
  // messages, requests wait for the peer's SETUP.
  if (!this._peerSetup && this._extensions.some(function (e) { return e.changesControl; })) {
    this._heldRequests.push({ st: st, msg: msg, auth: auth });
    return;
  }
  // § MAX FILTER RANGES: "the default value is 0, so if not specified, the
  // peer MUST NOT send any such filter parameters" — a request with Range
  // Filters waits for the peer's SETUP, then goes or fails (INVALID_FILTER).
  if (!this._peerSetup && msg.type !== MSG.REQUEST_UPDATE && countRanges(rangeFiltersOf(msg.params))) {
    this._heldRequests.push({ st: st, msg: msg, auth: auth, filters: true });
    return;
  }
  var update = msg.type === MSG.REQUEST_UPDATE;
  if (update) {
    var max = this._peerSetup && this._peerSetup.maxRequestUpdates ? this._peerSetup.maxRequestUpdates : 0;
    if (max && (st.updatesOut || 0) >= max) { (st.updateQueue || (st.updateQueue = [])).push({ msg: msg, auth: auth }); return; }
    st.updatesOut = (st.updatesOut || 0) + 1;
  }
  var toks = this._authParams(st, auth, false, update);
  msg.params = (msg.params || []).concat(toks.map(function (t) { return { type: PARAM.AUTHORIZATION_TOKEN, value: t }; }));
  this._send(st, buildMessage(msg), false);
  this._expectAnswer(st, msg);
};

// § CONTROL_MESSAGE_TIMEOUT: every request and update waits for its
// answer; one timer per request stream, for the oldest unanswered.
// RENDEZVOUS_TIMEOUT is time the peer may hold a SUBSCRIBE on purpose.
MoqtSession.prototype._expectAnswer = function (st, msg) {
  if (!this._controlTimeout) return;
  var wait = this._controlTimeout;
  var rv = getParam(msg.params, PARAM.RENDEZVOUS_TIMEOUT);
  if (rv !== undefined) wait += Number(rv);
  (st.awaiting || (st.awaiting = [])).push(Date.now() + wait);
  if (!st.answerTimer) this._armAnswerTimer(st);
};
MoqtSession.prototype._armAnswerTimer = function (st) {
  var self = this;
  if (st.answerTimer) { clearTimeout(st.answerTimer); st.answerTimer = null; }
  if (!st.awaiting || !st.awaiting.length) return;
  st.answerTimer = setTimeout(function () {
    st.answerTimer = null;
    if (self._closed || !self._streams[st.sid] || st.resetSent || st.resetRecv) return;
    self._fail(SessionError(SESSION_ERROR.CONTROL_MESSAGE_TIMEOUT, 'no answer to a request in ' + self._controlTimeout + ' ms'));
  }, Math.max(0, st.awaiting[0] - Date.now()));
};
MoqtSession.prototype._answered = function (st) {
  if (!st.awaiting || !st.awaiting.length) return;
  st.awaiting.shift();
  this._armAnswerTimer(st);
};

function clearStreamTimers(st) {
  if (st.answerTimer) { clearTimeout(st.answerTimer); st.answerTimer = null; }
  if (st.dataTimer) { clearTimeout(st.dataTimer); st.dataTimer = null; }
  if (st.idleTimer) { clearTimeout(st.idleTimer); st.idleTimer = null; }
}

// § DATA_STREAM_TIMEOUT: after each arrival on a data stream — in the
// middle of a header or an object, no byte for dataStreamTimeout closes the
// session; between objects on a subgroup stream, no new object for
// idleSubgroupTimeout stops that stream (the draft allows STOP_SENDING
// there, and the session goes on). A fetch stream waiting for its
// response is not the peer's delay.
MoqtSession.prototype._dataTimers = function (st) {
  if (st.dataTimer) { clearTimeout(st.dataTimer); st.dataTimer = null; }
  if (st.idleTimer) { clearTimeout(st.idleTimer); st.idleTimer = null; }
  if (this._closed || st.local || st.kind !== 'uni' || st.finRecv || st.resetRecv || st.stopSent || !this._streams[st.sid]) return;
  if (st.use !== null && st.use !== 'subgroup' && st.use !== 'fetch') return;
  if (this._waitingForSetup.indexOf(st.sid) >= 0) return;
  var d = st.data, mid;
  if (st.use === null || !d) mid = true;
  else if (d.fetch && d.track && d.track._fetchReady && !d.track._fetchReady(d.entry)) return;
  else mid = !!d.pending || st.q.length > 0;
  var self = this;
  if (mid && this._dataTimeout) {
    st.dataTimer = setTimeout(function () {
      st.dataTimer = null;
      if (self._closed || st.finRecv || st.resetRecv || st.stopSent) return;
      self._fail(SessionError(SESSION_ERROR.DATA_STREAM_TIMEOUT, 'a data stream stalled in the middle of ' + (d ? 'an object' : 'its header')));
    }, this._dataTimeout);
  } else if (!mid && st.use === 'subgroup' && this._idleTimeout) {
    st.idleTimer = setTimeout(function () {
      st.idleTimer = null;
      if (self._closed || st.finRecv || st.resetRecv || st.stopSent) return;
      self._stopSending(st, STREAM_RESET.CANCELLED);
      if (d.track) d.track._dataStreamEnded(st, false, STREAM_RESET.CANCELLED);
      self._forget(st);
    }, this._idleTimeout);
  }
};

// § MAX_REQUEST_UPDATES, our side: a peer that pipelines more updates
// than we allow on one stream — they can pile up only while the request
// waits for our answer — closes the session.
MoqtSession.prototype._holdUpdate = function (held, m) {
  if (this._maxRequestUpdates && held.length >= this._maxRequestUpdates) {
    throw SessionError(SESSION_ERROR.TOO_MANY_REQUEST_UPDATES, 'more than MAX_REQUEST_UPDATES unanswered REQUEST_UPDATEs');
  }
  held.push(m);
};


// ═══════════════════════════════════════════════════════════════════
//  Namespaces (§ Publisher and Namespace Discovery, § Subscribing to
//  Tracks by Prefix)
// ═══════════════════════════════════════════════════════════════════
//
// Three requests, each on its own bidi stream:
//
//   PUBLISH_NAMESPACE    "I have tracks under this prefix"
//   SUBSCRIBE_NAMESPACE  "tell me the namespaces under this prefix, and
//                         their changes" → NAMESPACE / NAMESPACE_DONE
//   SUBSCRIBE_TRACKS     "subscribe me to every track under this prefix,
//                         now and later" → a PUBLISH per track (on its own
//                         stream), PUBLISH_SKIPPED when one cannot be made
//
// Ours:   session.publishNamespace / subscribeNamespace / subscribeTracks
//         → NamespaceAnnouncement / NamespaceWatch / TracksWatch
// Peer's: on('publishNamespace' | 'subscribeNamespace' | 'subscribeTracks')
//         → PublishNamespaceRequest / SubscribeNamespaceRequest /
//           SubscribeTracksRequest — one object each, answered with
//           accept() / reject(), like every incoming request.
//
// All of them end the same way (§ Request Cancellation): close() on the
// requester's object cancels (RESET + STOP_SENDING); on the responder's,
// close() ends it gracefully (FIN) and close(code) cancels with that code.
// 'cancel' (code) = the other side cancelled; 'close' always comes last.
// A FIN from the requester is not a cancellation (it may FIN right after
// the request when it will not update it).
//
// PREFIX_OVERLAP (§ Subscribing to Namespaces): within a session, two
// SUBSCRIBE_NAMESPACEs — or two SUBSCRIBE_TRACKSs — may not have prefixes
// where one is a prefix of the other. Checked both when we receive one
// (against those not yet ended, answered or not) and before we send one.

/**
 * Advertise a namespace prefix (PUBLISH_NAMESPACE).
 *   o.namespace  prefix (array; not under ".session")
 *   o.params     extra raw parameters (AUTHORIZATION_TOKEN …)
 * cb(err, ann) on REQUEST_OK / REQUEST_ERROR. ann.expires: EXPIRES (ms), if sent.
 * @returns {NamespaceAnnouncement}  'cancel' (the peer revoked it), 'close'; close() withdraws
 */
MoqtSession.prototype.publishNamespace = function (o, cb) {
  checkPrefix(o, 'MoqtSession.publishNamespace');
  var resv = reservedNamespace(o.namespace);
  if (resv) throw new Error('MoqtSession.publishNamespace: ' + resv);
  var r = new NamespaceAnnouncement(this, o);
  r._options = o;
  r._start(MSG.PUBLISH_NAMESPACE, o.params || [], cb);
  return r;
};

/**
 * Discover namespaces under a prefix (SUBSCRIBE_NAMESPACE). [] = all.
 * cb(err, watch) on the answer.
 * @returns {NamespaceWatch}  'namespace' (ns), 'done' (ns) — full namespaces;
 *   watch.namespaces; update({ namespace }, cb); close()
 */
MoqtSession.prototype.subscribeNamespace = function (o, cb) {
  checkPrefix(o, 'MoqtSession.subscribeNamespace');
  var w = new NamespaceWatch(this, o);
  w._options = o;
  if (w._overlapping(this._nsOut)) {
    w._failEarly(cb, requestError(REQUEST_ERROR.PREFIX_OVERLAP, 'overlaps a SUBSCRIBE_NAMESPACE of this session'));
    return w;
  }
  this._nsOut.push(w);
  w._start(MSG.SUBSCRIBE_NAMESPACE, o.params || [], cb);
  return w;
};

/**
 * Subscribe to every track under a prefix (SUBSCRIBE_TRACKS). [] = all.
 * The subscription options become each resulting subscription's initial
 * parameters (§ Parameters on SUBSCRIBE_TRACKS):
 *   forward, priority, groupOrder, filter, fill, objectDeliveryTimeout,
 *   subgroupDeliveryTimeout, rangeFilters (object filters, and
 *   TRACK_PROPERTY_FILTER to pick tracks), includeProperties, params.
 * A relative fill without a filter starts the subscriptions at the Next
 * Object, as subscribe() does.
 * cb(err, watch) on the answer.
 * @returns {TracksWatch}  'publish' (track): a Track to accept() / reject(),
 *   as on('publish'); 'skipped' (ns, name); update({ namespace, forward,
 *   rangeFilters, removeFilters }, cb); close()
 */
MoqtSession.prototype.subscribeTracks = function (o, cb) {
  checkPrefix(o, 'MoqtSession.subscribeTracks');
  var w = new TracksWatch(this, o);
  w._options = o;
  var tooMany = this._filtersOverPeerLimit(o.rangeFilters);
  if (tooMany) { w._failEarly(cb, requestError(REQUEST_ERROR.INVALID_FILTER, tooMany)); return w; }
  if (w._overlapping(this._tracksOut)) {
    w._failEarly(cb, requestError(REQUEST_ERROR.PREFIX_OVERLAP, 'overlaps a SUBSCRIBE_TRACKS of this session'));
    return w;
  }
  var hasFill = o.fill !== undefined && o.fill !== null && o.fill !== false;
  var relativeFill = o.fill === true || typeof o.fill === 'number' || (hasFill && o.fill.groups !== undefined);
  if (relativeFill && !o.filter) o = Object.assign({}, o, { filter: { filterType: LOCATION_FILTER.NEXT_OBJECT } });
  var all = o.rangeFilters || [];
  w._rangeFilters = all.filter(function (f) { return f.type !== PARAM.TRACK_PROPERTY_FILTER; });
  w._fill = hasFill ? normalizeFill(o.fill, w._rangeFilters) : null;
  w._groupOrder = o.groupOrder;
  var params = subscriptionParams(o);
  this._tracksOut.push(w);
  w._start(MSG.SUBSCRIBE_TRACKS, params, cb);
  return w;
};

function checkPrefix(o, who) {
  if (!o || !Array.isArray(o.namespace)) throw new TypeError(who + ': namespace (an array, [] for all) required');
  if (o.namespace.length > 32) throw new TypeError(who + ': a namespace has at most 32 fields');
}

// The active SUBSCRIBE_TRACKS of ours whose prefix covers a namespace.
MoqtSession.prototype._tracksWatchFor = function (namespace) {
  for (var i = 0; i < this._tracksOut.length; i++) {
    var w = this._tracksOut[i];
    if (!w._closed && namespaceHasPrefix(namespace, w.namespace)) return w;
  }
  return null;
};

// Did the peer publish this track to us (PUBLISH) in this session? Such a
// track is not offered back to it (§ Subscribing to Tracks by Prefix).
MoqtSession.prototype._peerPublished = function (namespace, name) {
  var t = this._peerTracks.get(namespaceKey(namespace, name));
  return !!t && !t._closed;
};

function removeFrom(list, x) {
  var i = list.indexOf(x);
  if (i >= 0) list.splice(i, 1);
}


// ── Requests we sent ──────────────────────────────────────────────

function OutgoingRequest(session, o) {
  this._ee = new EventEmitter();
  this._session = session;
  this.namespace = o.namespace.slice();
  this._stream = null;
  this._requestId = null;
  this._cb = null;
  this._answered = false;
  this._closed = false;
  this._updates = [];              // { cb, apply } per REQUEST_UPDATE, in order
  this.params = null;              // the REQUEST_OK's parameters
  this._auth = o.auth;
}

OutgoingRequest.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
OutgoingRequest.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };
Object.defineProperty(OutgoingRequest.prototype, 'closed', { get: function () { return this._closed; } });

OutgoingRequest.prototype._overlapping = function (list) {
  for (var i = 0; i < list.length; i++) {
    if (!list[i]._closed && namespacesOverlap(list[i].namespace, this.namespace)) return true;
  }
  return false;
};

OutgoingRequest.prototype._failEarly = function (cb, err) {
  this._closed = true;
  later(cb, err, null);
};

OutgoingRequest.prototype._start = function (type, params, cb) {
  if (typeof cb !== 'function') throw new TypeError('MoqtSession: callback required');
  var s = this._session;
  this._cb = cb;
  if (s._closed) return this._failEarly(cb, SessionError(SESSION_ERROR.NO_ERROR, 'session is closed'));
  if (s._goawayReceived) return this._failEarly(cb, requestError(REQUEST_ERROR.GOING_AWAY, 'peer sent GOAWAY'));
  var st = this._stream = s._openLocal('bidi', 'request-out', ORDER_REQUEST);
  st.request = this;
  this._requestId = s._allocRequestId();
  s._sendRequest(st, { type: type, requestId: this._requestId, namespace: this.namespace, params: params }, this._auth);
};

OutgoingRequest.prototype._answer = function (err) {
  var cb = this._cb;
  this._cb = null;
  if (cb) cb(err, err ? null : this);
};

OutgoingRequest.prototype._onMessage = function (m) {
  if (!this._answered) {
    // § Request streams: REQUEST_OK or REQUEST_ERROR comes first.
    if (m.type === MSG.REQUEST_OK) {
      checkParams(m.params, PARAMS_FOR.ok[this._kind], this._what + ' OK');
      // SUBSCRIBE_TRACKS_OK is not in the draft's list: not checked.
      if (this._kind !== 'subscribeTracks') checkNoProperties(m, this._what + ' OK');
      this._answered = true;
      this.params = m.params;
      noteExpires(this, m.params);
      this._answer(null);
      return;
    }
    if (m.type === MSG.REQUEST_ERROR) {
      this._answered = true;
      this._closed = true;
      this._session._fin(this._stream);
      this._onEnd();
      this._answer(this._session._requestFailed(m, { namespace: this.namespace }, 'namespace'));
      return;
    }
    throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' before the answer to ' + this._what);
  }
  if (m.type === MSG.REQUEST_OK || m.type === MSG.REQUEST_ERROR) {
    var u = this._updates.shift();
    if (!u) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'unexpected ' + MSG_NAMES[m.type]);
    if (m.type === MSG.REQUEST_OK) { checkParams(m.params, PARAMS_FOR.ok.update, 'REQUEST_UPDATE OK'); checkNoProperties(m, 'REQUEST_UPDATE OK'); noteExpires(this, m.params); }
    if (m.type === MSG.REQUEST_OK && u.apply) u.apply(m);
    if (u.cb) u.cb(m.type === MSG.REQUEST_OK ? null : this._session._requestFailed(m, null, 'update'));
    return;
  }
  if (this._closed) return;
  this._onEvent(m);
};

// Messages after the answer, per request type.
OutgoingRequest.prototype._onEvent = function (m) {
  throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' is not valid on ' + this._what);
};

// REQUEST_UPDATE; `apply` runs on its REQUEST_OK (messages after the OK
// follow the new state).
OutgoingRequest.prototype._sendUpdate = function (params, apply, cb, auth) {
  if (!this._answered || this._closed) {
    if (cb) later(cb, new Error(this._what + ': not established'));
    return this;
  }
  var s = this._session;
  var id = s._allocRequestId();
  this._updates.push({ cb: cb || null, apply: apply });
  s._sendRequest(this._stream, { type: MSG.REQUEST_UPDATE, requestId: id, params: params }, auth);
  return this;
};

/** Cancel the request (RESET + STOP_SENDING). */
OutgoingRequest.prototype.close = function () {
  if (this._closed) return;
  var s = this._session;
  if (this._stream) {
    s._reset(this._stream, STREAM_RESET.CANCELLED);
    s._stopSending(this._stream, STREAM_RESET.CANCELLED);
    s._forget(this._stream);
  }
  if (!this._answered) {
    this._closed = true;
    this._onEnd();
    var cb = this._cb;
    this._cb = null;
    if (cb) later(cb, requestError(STREAM_RESET.CANCELLED, 'cancelled before a response', 'stream'), null);
    return;
  }
  this._end(null);
};

OutgoingRequest.prototype._end = function (cancelCode) {
  if (this._closed) return;
  this._closed = true;
  this._onEnd();
  this._failUpdates('the request ended');
  if (cancelCode !== null) this._ee.emit('cancel', cancelCode);
  this._ee.emit('close');
};

OutgoingRequest.prototype._failUpdates = function (why) {
  var u = this._updates;
  this._updates = [];
  for (var i = 0; i < u.length; i++) if (u[i].cb) later(u[i].cb, new Error(this._what + ': ' + why));
};

// Per type: what ending means (forget registrations, NAMESPACE_DONE …).
OutgoingRequest.prototype._onEnd = function () {};

// The responder finished: the request is complete; FIN ours too.
OutgoingRequest.prototype._peerFin = function () {
  if (!this._answered) {
    if (this._closed) return;
    this._closed = true;
    this._onEnd();
    this._answer(SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'request stream closed without a response'));
    return;
  }
  this._session._fin(this._stream);
  this._end(null);
};

OutgoingRequest.prototype._peerCancelled = function (how, code) {
  if (this._closed) return;
  var s = this._session;
  s._reset(this._stream, STREAM_RESET.CANCELLED);
  s._stopSending(this._stream, STREAM_RESET.CANCELLED);
  s._forget(this._stream);
  if (!this._answered) {
    this._closed = true;
    this._onEnd();
    this._answer(requestError(namespaceCancelCode(code), 'request cancelled by peer', 'stream'));
    return;
  }
  this._end(namespaceCancelCode(code));
};

// A namespace subscription the relay closes: § Relay Resource Protection
// names NAMESPACE_TOO_LARGE and CONFLICTING_FILTERS for it, which the
// stream reset table does not list; they are kept, the rest read as
// stream codes.
function namespaceCancelCode(code) {
  var n = Number(code);
  if (n === REQUEST_ERROR.NAMESPACE_TOO_LARGE || n === REQUEST_ERROR.CONFLICTING_FILTERS) return code;
  return knownCode('stream', code);
}

OutgoingRequest.prototype._sessionClosed = function (info) {
  if (this._closed) return;
  if (!this._answered) {
    this._closed = true;
    this._onEnd();
    this._answer(SessionError(info.code, 'session closed'));
    return;
  }
  this._end(null);
};


// PUBLISH_NAMESPACE, ours.
function NamespaceAnnouncement(session, o) { OutgoingRequest.call(this, session, o); this._what = 'PUBLISH_NAMESPACE'; this._kind = 'publishNamespace'; }
NamespaceAnnouncement.prototype = Object.create(OutgoingRequest.prototype);
NamespaceAnnouncement.prototype.constructor = NamespaceAnnouncement;

/** REQUEST_UPDATE with raw parameters (AUTHORIZATION_TOKEN). cb(err). */
NamespaceAnnouncement.prototype.update = function (o, cb) {
  return this._sendUpdate((o && o.params) || [], null, cb, o && o.auth);
};


// SUBSCRIBE_NAMESPACE, ours. The peer names namespaces by their suffix
// after our prefix; we hand out full namespaces.
function NamespaceWatch(session, o) {
  OutgoingRequest.call(this, session, o);
  this._what = 'SUBSCRIBE_NAMESPACE';
  this._kind = 'subscribeNamespace';
  this._active = new Map();        // key → full namespace
}
NamespaceWatch.prototype = Object.create(OutgoingRequest.prototype);
NamespaceWatch.prototype.constructor = NamespaceWatch;

/** The namespaces announced and not yet done. */
Object.defineProperty(NamespaceWatch.prototype, 'namespaces', { get: function () {
  var out = [];
  this._active.forEach(function (ns) { out.push(ns); });
  return out;
} });

NamespaceWatch.prototype._onEvent = function (m) {
  if (m.type !== MSG.NAMESPACE && m.type !== MSG.NAMESPACE_DONE) return OutgoingRequest.prototype._onEvent.call(this, m);
  var ns = this.namespace.concat(textList(m.namespace));
  var key = namespaceKey(ns);
  if (m.type === MSG.NAMESPACE) {
    if (this._active.has(key)) return;                   // already known
    this._active.set(key, ns);
    this._ee.emit('namespace', ns);
    return;
  }
  // § Subscribing to Namespaces: NAMESPACE_DONE before its NAMESPACE.
  if (!this._active.has(key)) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'NAMESPACE_DONE for a namespace never announced');
  this._active.delete(key);
  this._ee.emit('done', ns);
};

/**
 * Change the prefix (TRACK_NAMESPACE_PREFIX). cb(err). Once accepted,
 * namespaces that no longer match get 'done' (the draft has no message
 * that could say so); those that still match stay.
 */
NamespaceWatch.prototype.update = function (o, cb) {
  var self = this;
  if (!o || !Array.isArray(o.namespace)) throw new TypeError('NamespaceWatch.update: namespace required');
  var others = this._session._nsOut.filter(function (w) { return w !== self; });
  var probe = { namespace: o.namespace, _overlapping: OutgoingRequest.prototype._overlapping };
  if (probe._overlapping(others)) {
    if (cb) later(cb, requestError(REQUEST_ERROR.PREFIX_OVERLAP, 'overlaps a SUBSCRIBE_NAMESPACE of this session'));
    return this;
  }
  var prefix = o.namespace.slice();
  return this._sendUpdate([{ type: PARAM.TRACK_NAMESPACE_PREFIX, value: prefix }].concat(o.params || []), function () {
    self.namespace = prefix;
    self._dropOutside();
  }, cb, o.auth);
};

NamespaceWatch.prototype._dropOutside = function () {
  var self = this, gone = [];
  this._active.forEach(function (ns, key) { if (!namespaceHasPrefix(ns, self.namespace)) gone.push(key); });
  gone.forEach(function (key) { var ns = self._active.get(key); self._active.delete(key); self._ee.emit('done', ns); });
};

// § Namespace Subscription State Management: a reset or FIN of the
// stream = NAMESPACE_DONE for every active namespace.
NamespaceWatch.prototype._onEnd = function () {
  removeFrom(this._session._nsOut, this);
  var self = this, all = [];
  this._active.forEach(function (ns) { all.push(ns); });
  this._active.clear();
  all.forEach(function (ns) { self._ee.emit('done', ns); });
};


// SUBSCRIBE_TRACKS, ours. The PUBLISHes it brings arrive on their own
// streams and carry no reference to it: the session routes a PUBLISH by
// its namespace to the one active watch whose prefix covers it (prefixes
// cannot overlap). Without a 'publish' listener here, they go to the
// session's on('publish').
function TracksWatch(session, o) {
  OutgoingRequest.call(this, session, o);
  this._what = 'SUBSCRIBE_TRACKS';
  this._kind = 'subscribeTracks';
  this._rangeFilters = [];
  this._fill = null;
  this._groupOrder = undefined;
}
TracksWatch.prototype = Object.create(OutgoingRequest.prototype);
TracksWatch.prototype.constructor = TracksWatch;

TracksWatch.prototype._onEvent = function (m) {
  if (m.type !== MSG.PUBLISH_SKIPPED) return OutgoingRequest.prototype._onEvent.call(this, m);
  this._ee.emit('skipped', this.namespace.concat(textList(m.namespace)), toText(m.trackName));
};

/**
 * REQUEST_UPDATE: namespace (TRACK_NAMESPACE_PREFIX), forward,
 * rangeFilters / removeFilters (TRACK_PROPERTY_FILTER — what the draft
 * allows here), params. Affects PUBLISHes still to come, not the
 * subscriptions already made. cb(err).
 */
TracksWatch.prototype.update = function (o, cb) {
  var self = this;
  o = o || {};
  noteOptions(this, o);
  var params = [];
  var prefix = null;
  if (o.namespace) {
    var others = this._session._tracksOut.filter(function (w) { return w !== self; });
    var probe = { namespace: o.namespace, _overlapping: OutgoingRequest.prototype._overlapping };
    if (probe._overlapping(others)) {
      if (cb) later(cb, requestError(REQUEST_ERROR.PREFIX_OVERLAP, 'overlaps a SUBSCRIBE_TRACKS of this session'));
      return this;
    }
    prefix = o.namespace.slice();
    params.push({ type: PARAM.TRACK_NAMESPACE_PREFIX, value: prefix });
  }
  if (o.forward !== undefined) params.push({ type: PARAM.FORWARD, value: o.forward ? 1 : 0 });
  params = params.concat(filterParams(o.rangeFilters, o.removeFilters));
  if (o.params) params = params.concat(o.params);
  return this._sendUpdate(params, function () { if (prefix) self.namespace = prefix; }, cb, o.auth);
};

TracksWatch.prototype._onEnd = function () { removeFrom(this._session._tracksOut, this); };


// ── Requests the peer sent ────────────────────────────────────────

function IncomingRequest(session, st, req) {
  this._ee = new EventEmitter();
  this._session = session;
  this._st = st;
  this._answered = false;
  this._closed = false;
  this._heldUpdates = [];
  this._deferred = null;
  exposeRequest(this, req);
}

IncomingRequest.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
IncomingRequest.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };
Object.defineProperty(IncomingRequest.prototype, 'closed', { get: function () { return this._closed; } });

IncomingRequest.prototype._checkAnswer = function (what) {
  if (this._answered) throw new Error(this._what + '.' + what + '(): already answered');
  if (this._closed) throw new Error(this._what + '.' + what + '(): the request is over (cancelled by the peer, or the session closed)');
};

IncomingRequest.prototype._checkOpen = function (what) {
  if (!this._answered) throw new Error(this._what + '.' + what + '(): accept() first');
  if (this._closed) throw new Error(this._what + '.' + what + '(): the request is over');
};

/** REQUEST_OK. o.expires (ms) → EXPIRES; o.params raw. Returns this. */
IncomingRequest.prototype.accept = function (o) {
  this._checkAnswer('accept');
  o = o || {};
  this._answered = true;
  var params = (o.params || []).slice();
  if (o.expires !== undefined) params.push({ type: PARAM.EXPIRES, value: o.expires });
  this._session._send(this._st, buildMessage({ type: MSG.REQUEST_OK, params: params, properties: [] }), false);
  var held = this._heldUpdates;
  this._heldUpdates = null;
  for (var i = 0; i < held.length && !this._closed; i++) this._onUpdate(held[i]);
  return this;
};

/** REQUEST_ERROR (default per type) and FIN. */
IncomingRequest.prototype.reject = function (code, reason, o) {
  this._checkAnswer('reject');
  var m = this._session._errorMessage(code === undefined ? this._defaultError : code, reason, o, 'namespace', 'reject()');
  this._answered = true;
  this._heldUpdates = null;
  this._session._send(this._st, buildMessage(m), true);
  this._session._forget(this._st);
  this._end(null);
};

/**
 * End it: no code = gracefully (FIN, after what was sent); a code =
 * cancel with that code (e.g. EXPIRED_AUTH_TOKEN, NAMESPACE_TOO_LARGE).
 * Before the answer, it rejects.
 */
IncomingRequest.prototype.close = function (code) {
  if (this._closed) return;
  if (!this._answered) return this.reject(code === undefined ? REQUEST_ERROR.INTERNAL_ERROR : code);
  var s = this._session;
  if (code === undefined) {
    s._fin(this._st);
  } else {
    s._reset(this._st, code);
    s._stopSending(this._st, code);
  }
  s._forget(this._st);
  this._end(null);
};

IncomingRequest.prototype._end = function (cancelCode) {
  if (this._closed) return;
  this._closed = true;
  this._onEnd();
  if (cancelCode !== null) this._ee.emit('cancel', cancelCode);
  this._ee.emit('close');
};

IncomingRequest.prototype._onEnd = function () {};

IncomingRequest.prototype._onMessage = function (m) {
  if (m.type !== MSG.REQUEST_UPDATE) {
    throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' is not valid on ' + this._what);
  }
  this._session._checkPeerRequestId(m.requestId);
  if (this._closed) return;
  // REQUEST_OK must be the first message of the answer: updates wait.
  if (this._heldUpdates) { this._session._holdUpdate(this._heldUpdates, m); return; }
  this._onUpdate(m);
};

// § Updating Namespace Subscriptions: a failed update closes the request
// stream (REQUEST_ERROR, then FIN).
IncomingRequest.prototype._onUpdate = function (m) {
  checkParams(m.params, PARAMS_FOR.update[this._kind], 'REQUEST_UPDATE for ' + this._what);
  var r = m.authError ? { error: m.authError.code, reason: m.authError.reason } : this._applyUpdate(m);
  if (r.info) r.info.auth = m.auth;
  var s = this._session;
  if (r.error) {
    s._send(this._st, buildMessage({ type: MSG.REQUEST_ERROR, errorCode: r.error, retryInterval: 0, reason: r.reason || '' }), true);
    s._forget(this._st);
    this._end(null);
    return;
  }
  // The application hears it first; u.expires set there goes into the
  // OK. What it sends meanwhile (NAMESPACE …) follows the OK — those
  // messages are relative to the updated state.
  this._deferred = [];
  try { this._ee.emit('update', r.info); } finally {
    var later_ = this._deferred;
    this._deferred = null;
    if (!this._closed) {
      var ok = r.info.expires !== undefined ? [{ type: PARAM.EXPIRES, value: r.info.expires }] : [];
      s._send(this._st, buildMessage({ type: MSG.REQUEST_OK, params: ok, properties: [] }), false);
      for (var i = 0; i < later_.length; i++) s._send(this._st, later_[i], false);
    }
  }
};

// A message on the request stream; held while an update is being answered.
IncomingRequest.prototype._sendMsg = function (msg) {
  var bytes = buildMessage(msg);
  if (this._deferred) this._deferred.push(bytes);
  else this._session._send(this._st, bytes, false);
};

// Per type: { info } to report as 'update', or { error, reason }.
IncomingRequest.prototype._applyUpdate = function (m) {
  return { info: { params: m.params } };
};

// The requester FINed: not a cancellation (§ Graceful Request Stream Closure).
IncomingRequest.prototype._peerFin = function () {};

IncomingRequest.prototype._peerCancelled = function (how, code) {
  if (this._closed) return;
  var s = this._session;
  this._heldUpdates = null;
  s._reset(this._st, STREAM_RESET.CANCELLED);
  s._stopSending(this._st, STREAM_RESET.CANCELLED);
  s._forget(this._st);
  this._end(knownCode('stream', code));
};

IncomingRequest.prototype._sessionClosed = function () { this._end(null); };

// A prefix update on a namespace subscription: refused when it overlaps
// another of the same type.
function prefixUpdate(req, m, list) {
  var p = getParam(m.params, PARAM.TRACK_NAMESPACE_PREFIX);
  if (p === undefined) return null;
  var prefix = textList(p);
  // The same refusal as such a request would get (§ Session-Level Tracks
  // and Namespaces, § Reserved Namespaces).
  if (reservedNamespace(prefix)) return { error: REQUEST_ERROR.DOES_NOT_EXIST, reason: reservedNamespace(prefix) };
  for (var i = 0; i < list.length; i++) {
    if (list[i] !== req && !list[i]._closed && namespacesOverlap(list[i].namespace, prefix)) {
      return { error: REQUEST_ERROR.PREFIX_OVERLAP, reason: 'the new prefix overlaps another subscription' };
    }
  }
  return { prefix: prefix };
}


// PUBLISH_NAMESPACE from the peer. accept() records nothing: which
// sessions announced what is a relay's table, not the session's.
function PublishNamespaceRequest(session, st, req) {
  IncomingRequest.call(this, session, st, req);
  this._what = 'PublishNamespaceRequest';
  this._kind = 'publishNamespace';
  this._defaultError = REQUEST_ERROR.UNINTERESTED;
}
PublishNamespaceRequest.prototype = Object.create(IncomingRequest.prototype);
PublishNamespaceRequest.prototype.constructor = PublishNamespaceRequest;


// SUBSCRIBE_NAMESPACE from the peer. After accept(): add(ns) → NAMESPACE,
// remove(ns) → NAMESPACE_DONE, with full namespaces under the prefix.
// 'update' (u) with u.namespace when the prefix changed: what no longer
// matches was dropped (both sides do the same); add what matches now.
function SubscribeNamespaceRequest(session, st, req) {
  IncomingRequest.call(this, session, st, req);
  this._what = 'SubscribeNamespaceRequest';
  this._kind = 'subscribeNamespace';
  this._defaultError = REQUEST_ERROR.DOES_NOT_EXIST;
  this._sent = new Map();          // key → namespace announced
}
SubscribeNamespaceRequest.prototype = Object.create(IncomingRequest.prototype);
SubscribeNamespaceRequest.prototype.constructor = SubscribeNamespaceRequest;

/** NAMESPACE for a full namespace under the prefix; again = nothing. */
SubscribeNamespaceRequest.prototype.add = function (ns) {
  this._checkOpen('add');
  this._checkUnder(ns, 'add');
  var resv = reservedNamespace(ns);
  if (resv) throw new Error('SubscribeNamespaceRequest.add(): ' + resv);
  var key = namespaceKey(ns);
  if (this._sent.has(key)) return;
  this._sent.set(key, ns.slice());
  this._sendMsg({ type: MSG.NAMESPACE, namespace: ns.slice(this.namespace.length) });
};

/** NAMESPACE_DONE for one added before. */
SubscribeNamespaceRequest.prototype.remove = function (ns) {
  this._checkOpen('remove');
  var key = namespaceKey(ns);
  if (!this._sent.has(key)) throw new Error('SubscribeNamespaceRequest.remove(): never added: ' + key);
  this._sent.delete(key);
  this._sendMsg({ type: MSG.NAMESPACE_DONE, namespace: ns.slice(this.namespace.length) });
};

/** The namespaces added and not removed. */
Object.defineProperty(SubscribeNamespaceRequest.prototype, 'namespaces', { get: function () {
  var out = [];
  this._sent.forEach(function (ns) { out.push(ns); });
  return out;
} });

SubscribeNamespaceRequest.prototype._checkUnder = function (ns, what) {
  if (!Array.isArray(ns) || !namespaceHasPrefix(ns, this.namespace)) {
    throw new Error('SubscribeNamespaceRequest.' + what + '(): the namespace is not under the prefix');
  }
};

SubscribeNamespaceRequest.prototype._applyUpdate = function (m) {
  var p = prefixUpdate(this, m, this._session._nsIn);
  if (p && p.error) return p;
  if (p) {
    var self = this, gone = [];
    this.namespace = p.prefix;
    this._sent.forEach(function (ns, key) { if (!namespaceHasPrefix(ns, self.namespace)) gone.push(key); });
    gone.forEach(function (key) { self._sent.delete(key); });
  }
  return { info: { namespace: p ? p.prefix : undefined, params: m.params } };
};

SubscribeNamespaceRequest.prototype._onEnd = function () { removeFrom(this._session._nsIn, this); };


// SUBSCRIBE_TRACKS from the peer. After accept(): publish(o) makes the
// PUBLISH for one track, carrying this request's subscription settings;
// skip(ns, name) → PUBLISH_SKIPPED. Fields: namespace (prefix), forward,
// priority, groupOrder, filter, fill, rangeFilters (object filters),
// trackFilters (TRACK_PROPERTY_FILTER), includeProperties, params.
function SubscribeTracksRequest(session, st, req) {
  IncomingRequest.call(this, session, st, req);
  this._what = 'SubscribeTracksRequest';
  this._kind = 'subscribeTracks';
  this._defaultError = REQUEST_ERROR.DOES_NOT_EXIST;
  this._skipped = {};
}
SubscribeTracksRequest.prototype = Object.create(IncomingRequest.prototype);
SubscribeTracksRequest.prototype.constructor = SubscribeTracksRequest;

/**
 * PUBLISH one track under the prefix, as session.publish(o) does (o:
 * namespace, name, properties, largest, delivery, priority, timeouts,
 * params), with this request's parameters written into it and applied.
 * Returns the TrackWriter — its openFill() serves this request's fill —
 * or null when the track is not for this subscriber: its Track Properties
 * fail TRACK_PROPERTY_FILTER, or the subscriber itself published it to us.
 */
SubscribeTracksRequest.prototype.publish = function (o) {
  this._checkOpen('publish');
  if (!o || !Array.isArray(o.namespace) || !namespaceHasPrefix(o.namespace, this.namespace)) {
    throw new Error('SubscribeTracksRequest.publish(): the namespace is not under the prefix');
  }
  if (this._skipped[namespaceKey(o.namespace, o.name)]) {
    throw new Error('SubscribeTracksRequest.publish(): this track was skipped (PUBLISH_SKIPPED)');
  }
  if (!trackFiltersPass(this.trackFilters, o.properties || [])) return null;
  // § Mandatory to Understand Track Properties: not for this subscriber.
  if (this._session._unknownMandatory(o.properties, false) !== null) return null;
  if (this._session._peerPublished(o.namespace, o.name)) return null;
  return this._session._publish(o, this);
};

/** PUBLISH_SKIPPED: no PUBLISH for this track will follow on this request. */
SubscribeTracksRequest.prototype.skip = function (ns, name) {
  this._checkOpen('skip');
  if (!Array.isArray(ns) || !namespaceHasPrefix(ns, this.namespace)) {
    throw new Error('SubscribeTracksRequest.skip(): the namespace is not under the prefix');
  }
  this._skipped[namespaceKey(ns, name)] = true;
  this._sendMsg({ type: MSG.PUBLISH_SKIPPED, namespace: ns.slice(this.namespace.length), trackName: name });
};

SubscribeTracksRequest.prototype._applyUpdate = function (m) {
  var p = prefixUpdate(this, m, this._session._tracksIn);
  if (p && p.error) return p;
  var all = updateRangeFilters(this.trackFilters, m.params);
  var bad = checkRangeFilters(all, this._session._maxFilterRanges, [PARAM.TRACK_PROPERTY_FILTER]);
  if (bad) return { error: REQUEST_ERROR.INVALID_FILTER, reason: bad };
  var d = describeParams(m.params, {});
  if (p) this.namespace = p.prefix;
  if (d.forward !== undefined) this.forward = d.forward;
  this.trackFilters = all;
  return { info: { namespace: p ? p.prefix : undefined, forward: d.forward, trackFilters: all, params: m.params } };
};

SubscribeTracksRequest.prototype._onEnd = function () { removeFrom(this._session._tracksIn, this); };


// Dispatch of the three, from _pumpRequestIn.
MoqtSession.prototype._onNamespaceRequest = function (st, m) {
  var req = { requestId: m.requestId, auth: m.auth, namespace: textList(m.namespace), params: m.params };
  var r, list = null, event;
  if (m.type === MSG.PUBLISH_NAMESPACE) {
    r = new PublishNamespaceRequest(this, st, req);
    event = 'publishNamespace';
  } else if (m.type === MSG.SUBSCRIBE_NAMESPACE) {
    r = new SubscribeNamespaceRequest(this, st, req);
    list = this._nsIn;
    event = 'subscribeNamespace';
  } else {
    describeParams(m.params, req);
    if (req.forward === undefined) req.forward = true;
    var all = rangeFiltersOf(m.params);
    req.rangeFilters = all.filter(function (f) { return f.type !== PARAM.TRACK_PROPERTY_FILTER; });
    req.trackFilters = all.filter(function (f) { return f.type === PARAM.TRACK_PROPERTY_FILTER; });
    var inc = getParam(m.params, PARAM.INCLUDE_PROPERTIES);
    if (inc !== undefined && inc > 1) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'INCLUDE_PROPERTIES must be 0 or 1');
    req.includeProperties = inc === undefined ? 1 : Number(inc);
    var fp = getParam(m.params, PARAM.FILL_PARAMETERS);
    if (fp !== undefined) req.fill = describeFill(fp, req);
    r = new SubscribeTracksRequest(this, st, req);
    list = this._tracksIn;
    event = 'subscribeTracks';
    var bad = checkRangeFilters(all, this._maxFilterRanges, OBJECT_RANGE_FILTERS.concat([PARAM.TRACK_PROPERTY_FILTER])) ||
              (req.fill ? checkRangeFilters(req.fill.rangeFilters, this._maxFilterRanges, OBJECT_RANGE_FILTERS) : null);
    if (bad) { st.request = r; r.reject(REQUEST_ERROR.INVALID_FILTER, bad); return; }
  }
  st.request = r;
  if (list) {
    for (var i = 0; i < list.length; i++) {
      if (namespacesOverlap(list[i].namespace, req.namespace)) {
        r.reject(REQUEST_ERROR.PREFIX_OVERLAP, 'overlaps a request of the same type in this session');
        return;
      }
    }
    list.push(r);
  }
  if (this._ee.listenerCount(event) === 0) {
    r.reject(REQUEST_ERROR.NOT_SUPPORTED, MSG_NAMES[m.type] + ' is not served here');
    return;
  }
  this._ee.emit(event, r);
};


// ═══════════════════════════════════════════════════════════════════
//  Publishing
// ═══════════════════════════════════════════════════════════════════

/**
 * Offer a track to the peer (PUBLISH). Objects may be written at once —
 * the draft allows sending before PUBLISH_OK.
 *
 * @param {object} o
 *   namespace, name     required (not under ".session")
 *   forward             initial state (default true)
 *   properties          Track Properties
 *   largest             { group, object } — LARGEST_OBJECT, when known
 *   delivery            'subgroup' (default) | 'datagram'
 *   priority            default publisher priority
 *   params              extra raw parameters
 * @returns {TrackWriter}  events: 'ok', 'error', 'update', 'cancel'
 */
MoqtSession.prototype.publish = function (o) {
  var w = this._publish(o, null);
  w._options = o;
  return w;
};

// `via`: the peer's SUBSCRIBE_TRACKS this PUBLISH answers. Its parameters
// are the subscription's initial ones — written into the PUBLISH and
// applied to the writer (§ Parameters on SUBSCRIBE_TRACKS); its Range
// Filters and fill apply here, since PUBLISH cannot carry them.
MoqtSession.prototype._publish = function (o, via) {
  if (!o) throw new TypeError('MoqtSession.publish: options required');
  checkNamespace(o.namespace, 'MoqtSession.publish');
  var resv = reservedNamespace(o.namespace);
  if (resv) throw new Error('MoqtSession.publish: ' + resv);
  if (this._closed) throw new Error('MoqtSession.publish: session is closed');
  var notUnderstood = this._unknownMandatory(o.properties, false);
  if (notUnderstood !== null) throw new Error('MoqtSession.publish: the peer does not support track property 0x' + notUnderstood.toString(16));
  // § GOAWAY: no new requests to a peer that sent one — the writer fails
  // the way a refused PUBLISH does ('error', then 'close').
  if (this._goawayReceived) {
    var dead = new TrackWriter(this, null, o.namespace, o.name, true);
    dead._closed = true;
    later(function () {
      dead._ee.emit('error', requestError(REQUEST_ERROR.GOING_AWAY, 'peer sent GOAWAY'));
      dead._ee.emit('close');
    });
    return dead;
  }

  var st = this._openLocal('bidi', 'request-out');
  var writer = new TrackWriter(this, st, o.namespace, o.name, true);
  writer._configure(o);
  writer._alias = this._nextAlias++;
  writer._forward = o.forward !== false;
  writer._requestId = this._allocRequestId();
  writer._established = true;
  st.request = writer;
  var params = [];
  if (via) {
    writer._applySubscriber(via, true);
    writer._filter = via.filter || null;
    writer._rangeFilters = via.rangeFilters || [];
    if (via.fill) writer.fill = via.fill;
    if (via.priority !== undefined) params.push({ type: PARAM.SUBSCRIBER_PRIORITY, value: via.priority });
    if (via.groupOrder !== undefined) params.push({ type: PARAM.GROUP_ORDER, value: via.groupOrder });
    if (via.filter) params.push({ type: PARAM.LOCATION_FILTER, value: via.filter });
    if (via.objectDeliveryTimeout !== undefined) params.push({ type: PARAM.OBJECT_DELIVERY_TIMEOUT, value: via.objectDeliveryTimeout });
    if (via.subgroupDeliveryTimeout !== undefined) params.push({ type: PARAM.SUBGROUP_DELIVERY_TIMEOUT, value: via.subgroupDeliveryTimeout });
  }
  if (!writer._forward) params.push({ type: PARAM.FORWARD, value: 0 });
  if (o.largest) params.push({ type: PARAM.LARGEST_OBJECT, value: o.largest });
  if (o.expires !== undefined) params.push({ type: PARAM.EXPIRES, value: o.expires });
  writer._noteLargest(o.largest);
  writer._resolveRange();
  if (o.params) params = params.concat(o.params);
  // INCLUDE_PROPERTIES 0: the Track Properties field stays, empty.
  var allProps = writer._trackProperties(o.properties);
  writer._dynamicGroups = hasDynamicGroups(allProps);
  var props = via && via.includeProperties === 0 ? [] : allProps;
  // § AUTHORIZATION TOKEN: never copied from a SUBSCRIBE_TRACKS — only o.auth.
  this._sendRequest(st, { type: MSG.PUBLISH, requestId: writer._requestId,
    namespace: o.namespace, trackName: o.name, trackAlias: writer._alias,
    params: params, properties: props }, o.auth);
  return writer;
};

// PUBLISH from the peer: we are the subscriber. The Track IS the
// request: the application gets it at once ('publish' event) and answers
// with track.accept() / track.reject().
MoqtSession.prototype._onPublish = function (st, m) {
  var inUse = this._tracksByAlias.get(m.trackAlias);
  if (inUse) {
    var users = inUse instanceof SharedAlias ? inUse.members : [inUse];
    var named = { namespace: textList(m.namespace), name: toText(m.trackName) };
    if (!users.every(function (t) { return sameTrack(t, named); })) {
      throw SessionError(SESSION_ERROR.DUPLICATE_TRACK_ALIAS, 'Track Alias ' + m.trackAlias + ' already in use by another track');
    }
  }
  var req = describeParams(m.params, {
    requestId: m.requestId, auth: m.auth,
    namespace: textList(m.namespace),
    name: toText(m.trackName),
    forward: true,
    params: m.params,
  });
  var track = new Track(this, req.namespace, req.name);
  track._stream = st;
  track._requestId = m.requestId;
  track.properties = m.properties;
  var unknown = this._unknownMandatory(m.properties, true);
  track.alias = m.trackAlias;
  track.largest = req.largest || null;
  track._filter = req.filter || null;
  track._incoming = true;
  track._answered = false;
  exposeRequest(track, req);
  st.request = track;
  if (unknown !== null) {
    // § Mandatory to Understand Track Properties: a PUBLISH we cannot
    // process is refused, before the application sees it.
    track.reject(REQUEST_ERROR.UNSUPPORTED_EXTENSION, 'mandatory track property 0x' + unknown.toString(16));
    return;
  }
  this._peerTracks.set(namespaceKey(req.namespace, req.name), track);

  // A PUBLISH under the prefix of one of our SUBSCRIBE_TRACKS answers it.
  var watch = this._tracksWatchFor(req.namespace);
  if (watch && watch._ee.listenerCount('publish') > 0) {
    track.via = watch;
    track._groupOrder = watch._groupOrder;
    track._rangeFilters = watch._rangeFilters;
    if (watch._fill) {
      // Its fill comes on a fetch stream named by the PUBLISH's Request ID.
      track._fill = watch._fill;
      this._fetchTargets.set(m.requestId, { requestId: m.requestId, target: track, fill: watch._fill });
    }
    watch._ee.emit('publish', track);
    return;
  }
  if (this._ee.listenerCount('publish') === 0) {
    track.reject(REQUEST_ERROR.UNINTERESTED, 'not accepting PUBLISH');
    return;
  }
  this._ee.emit('publish', track);
};


// ═══════════════════════════════════════════════════════════════════
//  Receiving objects
// ═══════════════════════════════════════════════════════════════════

MoqtSession.prototype._pumpSubgroup = function (st) {
  var d = st.data;
  if (!d) {
    var h = st.q.parse(parseSubgroupHeader);
    if (h === null) return this._endCheck(st);
    d = st.data = { header: h, prev: null, pending: null, track: null };
    var track = this._tracksByAlias.get(h.trackAlias);
    if (track) {
      d.track = track;
      track._dataStreamOpened(st);
    } else if (this._lateForRetired(h.trackAlias)) {
      this._stopSending(st, STREAM_RESET.CANCELLED);
      return this._forget(st);
    }
  }

  for (;;) {
    if (!d.pending) {
      var o = st.q.parse(parseSubgroupObjectHeader, d.header, d.prev);
      if (o === null) break;
      var inParts = o.payloadLength > 0 && d.track instanceof Track && d.track._partialFor();
      if (this._maxObjectSize && o.payloadLength > this._maxObjectSize && !inParts) return this._dropLarge(st);
      d.pending = o;
    }
    var p = d.pending;
    if (d.partialObj || (p.payloadLength > 0 && d.track instanceof Track && d.track._partialFor())) {
      if (!d.partialObj) {
        if (d.ended) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'object after End of Group / End of Track on a subgroup stream');
        var pfirst = d.prev === null && d.header.firstObject;
        d.prev = p.objectId;
        if (d.header.subgroupId === null) d.header.subgroupId = p.objectId;
        var meta = {
          groupId: d.header.groupId, subgroupId: d.header.subgroupId, objectId: p.objectId,
          publisherPriority: d.header.publisherPriority, properties: p.properties, status: p.status,
          payloadLength: p.payloadLength, datagram: false,
        };
        if (pfirst) meta.first = true;
        d.partialObj = new PartialObject(meta);
        gapRanges(d.track, meta);
        d.track._receiveStart(d.partialObj);
        if (st.stopSent || this._closed || !d.partialObj) return;
      }
      if (!this._feedPartial(st, d)) break;              // the rest is to come
      var whole = d.partialObj;
      d.partialObj = null;
      d.pending = null;
      if (!checkObject(d.track, whole._asObject())) { whole._abort(STREAM_RESET.MALFORMED_TRACK); return; }
      whole._end();
      if (st.stopSent || this._closed) return;
      continue;
    }
    if (p.payloadLength > st.q.length) break;       // wait for the rest of the payload
    d.pending = null;
    // § Closing Subgroup Streams: after End of Group / End of Track
    // "further objects on the stream would be a protocol violation".
    if (d.ended) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'object after End of Group / End of Track on a subgroup stream');
    if (p.status === OBJECT_STATUS.END_OF_GROUP || p.status === OBJECT_STATUS.END_OF_TRACK) d.ended = true;
    // § Subgroups: FIRST_OBJECT — this stream starts with the first object
    // ever published in the subgroup.
    var first = d.prev === null && d.header.firstObject;
    d.prev = p.objectId;
    if (d.header.subgroupId === null) d.header.subgroupId = p.objectId;   // SUBGROUP_ID_MODE 1
    var obj = {
      groupId: d.header.groupId, subgroupId: d.header.subgroupId, objectId: p.objectId,
      publisherPriority: d.header.publisherPriority, properties: p.properties, status: p.status,
      payload: p.payloadLength ? st.q.take(p.payloadLength) : EMPTY, datagram: false,
    };
    if (first) obj.first = true;
    this._deliver(d.header.trackAlias, obj, st);
    if (st.stopSent || this._closed) return;
  }

  if (st.finRecv) {
    if (d.pending || st.q.length) {
      throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'subgroup stream ended mid-object');
    }
    if (d.track && d.header.subgroupId !== null &&
        !checkSubgroupEnd(d.track, d.header.groupId, d.header.subgroupId, d.prev, d.header.endOfGroup)) return;
    // § Subgroup Header END_OF_GROUP + FIN: nothing after the last object
    // of this stream exists in the group.
    if (d.track && d.header.endOfGroup && d.prev !== null) {
      d.track._range('nonexistent', { group: Number(d.header.groupId), object: Number(d.prev) + 1 },
                     { group: Number(d.header.groupId), object: Infinity });
    }
    if (d.track) d.track._dataStreamEnded(st, true);
    this._forget(st);
  }
};

// ── Fetch streams (§ Fetch Streams) ──
//
// Today the only fetch streams we expect are fills of our own
// subscriptions; a stream naming any other Request ID is refused. A
// fill may arrive before SUBSCRIBE_OK: it waits (only the header is
// read) until the subscription is established, because its group order
// can depend on the publisher's default from SUBSCRIBE_OK.

MoqtSession.prototype._pumpFetch = function (st) {
  var d = st.data;
  if (!d) {
    var h = st.q.parse(parseFetchHeader);
    if (h === null) return this._endCheck(st);
    var entry = this._fetchTargets.get(h.requestId);
    if (!entry || entry.target._closed) {
      this._stopSending(st, STREAM_RESET.CANCELLED);
      return this._forget(st);
    }
    if (entry.stream) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'second fetch stream for request ' + h.requestId);
    entry.stream = st;
    d = st.data = { fetch: true, entry: entry, track: entry.target, prior: null, pending: null, last: null, descending: null };
    entry.target._dataStreamOpened(st);
  }
  var t = d.track, e2 = d.entry;
  if (t._closed) return;
  if (!t._fetchReady(e2)) {                          // resumed when its response arrives
    if (this._maxObjectSize && st.q.length > this._maxObjectSize) this._dropLarge(st);
    return;
  }
  if (d.descending === null) d.descending = t._fetchDescending(e2);

  for (;;) {
    if (!d.pending) {
      var e = st.q.parse(parseFetchObjectHeader, d.prior, d.descending);
      if (e === null) break;
      if (e.range !== undefined) {
        this._fetchMarker(t, d, e.range === FETCH_RANGE.NONEXISTENT ? 'nonexistent' : e.range === FETCH_RANGE.UNKNOWN ? 'unknown' : 'timedout',
                          { group: Number(e.groupId), object: Number(e.objectId) });
        d.prior = nextFetchPrior(d.prior, e);
        d.last = { group: Number(e.groupId), object: Number(e.objectId) };
        continue;
      }
      var partsHere = e.payloadLength > 0 && t._partialFor();
      if (this._maxObjectSize && e.payloadLength > this._maxObjectSize && !partsHere) return this._dropLarge(st);
      d.pending = e;
    }
    var p = d.pending;
    if (d.partialObj || (p.payloadLength > 0 && t._partialFor())) {
      if (!d.partialObj) {
        this._fetchGapBefore(t, d, p.groupId, p.objectId);
        d.prior = nextFetchPrior(d.prior, p);
        d.last = { group: Number(p.groupId), object: Number(p.objectId) };
        var fmeta = {
          groupId: p.groupId, subgroupId: p.subgroupId, objectId: p.objectId,
          publisherPriority: p.publisherPriority, properties: p.properties, status: OBJECT_STATUS.NORMAL,
          payloadLength: p.payloadLength, datagram: p.subgroupId === null, fill: true,
        };
        d.partialObj = new PartialObject(fmeta);
        gapRanges(t, fmeta);
        t._receiveStart(d.partialObj);
        if (st.stopSent || this._closed || t._closed || !d.partialObj) return;
      }
      if (!this._feedPartial(st, d)) break;
      var fwhole = d.partialObj;
      d.partialObj = null;
      d.pending = null;
      if (!checkObject(t, fwhole._asObject())) { fwhole._abort(STREAM_RESET.MALFORMED_TRACK); return; }
      fwhole._end();
      if (st.stopSent || this._closed || t._closed) return;
      continue;
    }
    if (p.payloadLength > st.q.length) break;
    d.pending = null;
    this._fetchGapBefore(t, d, p.groupId, p.objectId);
    d.prior = nextFetchPrior(d.prior, p);
    d.last = { group: Number(p.groupId), object: Number(p.objectId) };
    var fo = {
      groupId: p.groupId, subgroupId: p.subgroupId, objectId: p.objectId,
      publisherPriority: p.publisherPriority, properties: p.properties, status: OBJECT_STATUS.NORMAL,
      payload: p.payloadLength ? st.q.take(p.payloadLength) : EMPTY,
      datagram: p.subgroupId === null, fill: true,
    };
    if (!checkObject(t, fo)) return;
    gapRanges(t, fo);
    t._receive(fo);
    if (st.stopSent || this._closed || t._closed) return;
  }

  if (st.finRecv) {
    if (d.pending || st.q.length) {
      throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'fetch stream ended mid-object');
    }
    d.finished = true;
    t._dataStreamEnded(st, true);
    t._fetchStreamDone(e2, d);
    this._forget(st);
  }
};

// § Gaps in a Fetch Stream. What a fetch stream says about Locations it
// did not carry is reported as 'range' events, always in ascending terms
// ({from, to} inclusive, object Infinity = to the end of the group), in
// either group order. In a descending stream groups come newest first
// while objects within a group still ascend, so a span that crosses
// groups is reported per part: the tail of one group, the whole groups
// in between, the head of the last.
//
// An unmarked gap between consecutive entries does not exist — or, when
// the request carried Range Filters, is unknown (it may simply not have
// matched): the tail of the earlier entry's group and the head of the
// later one's.
MoqtSession.prototype._fetchGapKind = function (d) {
  return d.entry.fill && d.entry.fill.rangeFilters && d.entry.fill.rangeFilters.length ? 'unknown' : 'nonexistent';
};

MoqtSession.prototype._fetchGapBefore = function (t, d, group, object) {
  var kind = this._fetchGapKind(d);
  var g = Number(group), o = Number(object);
  if (!d.last) {
    var start = this._fetchFirst(t, d);
    if (start && start.group === g && o > start.object) t._range(kind, start, { group: g, object: o - 1 });
    return;
  }
  var from = nextLocation(d.last);
  if (from.group === g && from.object === o) return;
  if (g === d.last.group) { t._range(kind, from, { group: g, object: o - 1 }); return; }
  // Tail of the last group (unless a marker already ran to its end), and
  // the head of this one.
  if (d.last.object < Number.MAX_SAFE_INTEGER) t._range(kind, from, { group: d.last.group, object: Infinity });
  if (o > 0) t._range(kind, { group: g, object: 0 }, { group: g, object: o - 1 });
};

// The first Location of the stream, in its own order: the range's start
// ascending; descending, object 0 of the newest group (when known).
MoqtSession.prototype._fetchFirst = function (t, d) {
  if (!d.descending) return t._fetchStart(d.entry);
  var top = t._fetchEnd(d.entry);
  return top ? { group: Number(top.group), object: 0 } : null;
};

// A marker (End of Range): every Location after the previous entry up to
// `to`, inclusive, in stream order.
MoqtSession.prototype._fetchMarker = function (t, d, kind, to) {
  var from = d.last ? afterLocation(d.last, d.descending) : this._fetchFirst(t, d);
  if (from) this._fetchSpan(t, kind, from, to, d.descending);
};

// Report the span from `from` to `to` (both inclusive, stream order).
MoqtSession.prototype._fetchSpan = function (t, kind, from, to, descending) {
  if (!descending) {
    if (from.group < to.group || (from.group === to.group && from.object <= to.object)) t._range(kind, from, to);
    return;
  }
  if (from.group < to.group) return;
  if (from.group === to.group) { if (from.object <= to.object) t._range(kind, from, to); return; }
  if (from.object < Infinity && from.object <= Number.MAX_SAFE_INTEGER) t._range(kind, from, { group: from.group, object: Infinity });
  if (to.group + 1 <= from.group - 1) t._range(kind, { group: to.group + 1, object: 0 }, { group: from.group - 1, object: Infinity });
  t._range(kind, { group: to.group, object: 0 }, to);
};

// The stream's end: unmarked Locations after the last entry up to the end
// of the range do not exist (or are unknown, with Range Filters).
MoqtSession.prototype._fetchTail = function (t, d, end) {
  if (!d.last) return;
  this._fetchRest(t, d, this._fetchGapKind(d), end);
};

// Everything after the last entry (or from the start, when there was
// none) to the stream's last Location: ascending `end` (Largest Object /
// End Location); descending the oldest group of the range, to its end.
MoqtSession.prototype._fetchRest = function (t, d, kind, end) {
  var from = d.last ? afterLocation(d.last, d.descending) : this._fetchFirst(t, d);
  if (!from) return;
  var to;
  if (!d.descending) {
    if (!end) return;
    to = { group: Number(end.group), object: Number(end.object) };
  } else {
    var start = t._fetchStart(d.entry);
    if (!start) return;
    to = { group: Number(start.group), object: Infinity };
  }
  if (from.object > Number.MAX_SAFE_INTEGER && from.object !== Infinity) return;
  this._fetchSpan(t, kind, from, to, d.descending);
};

// § Fetch State Management / § Opening and Closing Fill Fetch Streams: a
// reset fetch stream ends the fetch (or fails the fill). What did not
// arrive is unknown.
MoqtSession.prototype._fetchStreamReset = function (st, code) {
  var d = st.data, t = d.track;
  if (t._closed || d.finished) return;
  d.finished = true;
  if (d.descending !== null) this._fetchRest(t, d, 'unknown', t._fetchEnd(d.entry));
  t._fetchStreamFailed(d.entry, code);
};

function afterLocation(l, descending) {
  if (l.object >= Number.MAX_SAFE_INTEGER) return { group: descending ? l.group - 1 : l.group + 1, object: 0 };
  return { group: l.group, object: l.object + 1 };
}

function nextLocation(l) { return { group: l.group, object: l.object + 1 }; }

// § Prior Group ID Gap / Prior Object ID Gap: what an object says does
// not exist reaches the application as 'range' (nonexistent), the same
// signal as a fetch stream's gaps — before the object itself. Values that
// cannot be right (larger than the ID) are left to the malformed check.
function gapRanges(target, obj) {
  if (obj.status !== undefined && obj.status !== OBJECT_STATUS.NORMAL) return;
  var g = Number(obj.groupId), o = Number(obj.objectId);
  var gg = getProperty(obj.properties, PROPERTY.PRIOR_GROUP_ID_GAP);
  if (gg !== undefined && Number(gg) > 0 && Number(gg) <= g) {
    target._range('nonexistent', { group: g - Number(gg), object: 0 }, { group: g - 1, object: Infinity });
  }
  var og = getProperty(obj.properties, PROPERTY.PRIOR_OBJECT_ID_GAP);
  if (og !== undefined && Number(og) > 0 && Number(og) <= o) {
    target._range('nonexistent', { group: g, object: o - Number(og) }, { group: g, object: o - 1 });
  }
}

// DEFAULT_PUBLISHER_GROUP_ORDER among Track Properties, or undefined.
function defaultGroupOrder(props) {
  var v = getProperty(props, PROPERTY.DEFAULT_PUBLISHER_GROUP_ORDER);
  return v === undefined ? undefined : Number(v);
}

// Routes an object to its Track, or holds it while the alias is unknown.
MoqtSession.prototype._deliver = function (alias, obj, st) {
  var track = this._tracksByAlias.get(alias);
  if (track) {
    if (st && !st.data.track) { st.data.track = track; track._dataStreamOpened(st); }
    if (!checkObject(track, obj)) return;
    gapRanges(track, obj);
    track._receive(obj);
    return;
  }
  if (this._lateForRetired(alias)) {
    if (st) { this._stopSending(st, STREAM_RESET.CANCELLED); this._forget(st); }
    return;
  }
  var held = this._unknownAlias.get(alias);
  if (!held) {
    if (this._unknownAlias.size >= UNKNOWN_ALIAS_MAX_ALIASES) {
      if (st) { this._stopSending(st, STREAM_RESET.CANCELLED); this._forget(st); }
      return;
    }
    var self = this;
    held = { objects: [], streams: [], timer: null };
    // § Unknown Track Alias: held "briefly".
    if (this._unknownAliasTimeout) {
      held.timer = setTimeout(function () { held.timer = null; self._dropHeld(alias); }, this._unknownAliasTimeout);
    }
    this._unknownAlias.set(alias, held);
  }
  held.objects.push(obj);
  this._heldBytes += heldSize(obj);
  if (st && held.streams.indexOf(st) < 0) held.streams.push(st);
  // Over the byte budget: the oldest held objects go, across aliases.
  var it = this._unknownAlias.values(), cur = it.next();
  while (this._unknownAliasBytes && this._heldBytes > this._unknownAliasBytes && !cur.done) {
    if (cur.value.objects.length) this._heldBytes -= heldSize(cur.value.objects.shift());
    else cur = it.next();
  }
};

function heldSize(obj) { return obj.payload ? obj.payload.length : 0; }

// Data for an unknown alias leaves the hold: given to its subscription
// (returned), or dropped with its streams stopped.
MoqtSession.prototype._releaseHeld = function (alias) {
  var held = this._unknownAlias.get(alias);
  if (!held) return null;
  this._unknownAlias.delete(alias);
  if (held.timer) { clearTimeout(held.timer); held.timer = null; }
  for (var i = 0; i < held.objects.length; i++) this._heldBytes -= heldSize(held.objects[i]);
  return held;
};
MoqtSession.prototype._dropHeld = function (alias) {
  var held = this._releaseHeld(alias);
  if (!held || this._closed) return;
  for (var i = 0; i < held.streams.length; i++) {
    this._stopSending(held.streams[i], STREAM_RESET.CANCELLED);
    this._forget(held.streams[i]);
  }
};

MoqtSession.prototype._registerAlias = function (alias, track) {
  var cur = this._tracksByAlias.get(alias);
  if (cur) {
    // § Track Alias: the same alias for another subscription to the same
    // Track is allowed; for a different Track it is DUPLICATE_TRACK_ALIAS.
    var members = cur instanceof SharedAlias ? cur.members : [cur];
    if (!members.every(function (t) { return sameTrack(t, track); })) {
      throw SessionError(SESSION_ERROR.DUPLICATE_TRACK_ALIAS, 'Track Alias ' + alias + ' already in use by another track');
    }
    var shared = cur instanceof SharedAlias ? cur : new SharedAlias(alias, [cur]);
    if (shared !== cur) {
      cur._openData.forEach(function (st) { shared._open.add(st); });
      this._tracksByAlias.set(alias, shared);
      this._streamsOf(cur).forEach(function (st) { st.data.track = shared; });
    }
    shared.members.push(track);
    shared._open.forEach(function (st) { track._dataStreamOpened(st); });
    return;
  }
  // § Track Alias: a publisher may reuse an alias once the earlier
  // subscription is over — it is alive again.
  this._retiredAliases.delete(alias);
  this._tracksByAlias.set(alias, track);
  var held = this._releaseHeld(alias);
  if (!held) return;
  for (var i = 0; i < held.streams.length; i++) {
    var s = held.streams[i];
    if (s.data && !s.data.track) {
      s.data.track = track;
      track._dataStreamOpened(s);
      // Already over (it ended while the alias was unknown): counted for
      // PUBLISH_DONE's Stream Count, but not open.
      if (s.finRecv || s.resetRecv) track._openData.delete(s);
    }
  }
  // Registration happens inside accept()/the subscribe callback path,
  // before the app has attached 'object'. Hand the held objects over on
  // the next tick; anything arriving meanwhile queues behind them.
  track._backlog = held.objects;
  later(function () { track._flushBacklog(); });
};

// The data streams currently pointing at a target.
MoqtSession.prototype._streamsOf = function (target) {
  var out = [], streams = this._streams;
  Object.keys(streams).forEach(function (sid) { var st = streams[sid]; if (st.data && st.data.track === target) out.push(st); });
  return out;
};

// `track`: the subscription giving up the alias. Others sharing it keep
// it; an alias held by someone else is left alone.
// Data for an alias whose subscription ended is late — dropped quickly
// (§ Track Alias) — unless a SUBSCRIBE of ours is still unanswered: the
// publisher may be reusing the alias for it, and its objects can arrive
// before SUBSCRIBE_OK; then they are held like any unknown alias.
MoqtSession.prototype._lateForRetired = function (alias) {
  return this._retiredAliases.has(alias) && this._awaitingOk.size === 0;
};

MoqtSession.prototype._retireAlias = function (alias, track) {
  if (alias === null || alias === undefined) return;
  var cur = this._tracksByAlias.get(alias);
  if (cur instanceof SharedAlias) {
    var i = cur.members.indexOf(track);
    if (i < 0) return;
    cur.members.splice(i, 1);
    if (cur.members.length > 1) return;
    var last = cur.members[0];
    this._tracksByAlias.set(alias, last);
    this._streamsOf(cur).forEach(function (st) { st.data.track = last; });
    return;
  }
  if (cur && cur !== track) return;
  this._tracksByAlias.delete(alias);
  this._retiredAliases.add(alias);
  this._dropHeld(alias);
};


// ═══════════════════════════════════════════════════════════════════
//  Malformed Tracks (§ Malformed Tracks)
// ═══════════════════════════════════════════════════════════════════
//
// Every object a subscription or fetch receives — on subgroup streams,
// in datagrams, on fill and fetch streams — passes here first, with
// every FIN of a subgroup stream. What makes a track malformed:
//
//   § Malformed Tracks
//     1 a subgroup's objects with different Publisher Priorities
//     2 an object above a subgroup's final object (the last before FIN)
//     3 one subgroup FINed on several streams with different finals
//     4 an object above a group's final object (END_OF_GROUP status, or
//       the last before FIN on a stream with the END_OF_GROUP bit)
//     5 an object above the track's final object (END_OF_TRACK status;
//       a FETCH saying End of Track is another request — not compared)
//     6 the same object again with another payload or Immutable Properties
//     7 the same object again by another Delivery Mode (subgroup /
//       datagram) — read per object: a track may mix both (§ Objects)
//   § Immutable Properties: 0xB inside 0xB, contents that cannot be
//     parsed, 0xB more than once
//   § Prior Group ID Gap / Prior Object ID Gap: more than once in an
//     object, larger than the ID, covering something received, something
//     received inside a gap already given; groups: different values in
//     one group
//   § Mandatory to Understand Track Properties: one as an Object Property
//
// What a fetch gap said does not exist and then arrives is NOT malformed
// (§ Object States). State is kept for the newest `window` groups only:
// a conflict with anything older goes unnoticed.

function TrackValidator(window) {
  this._window = window;
  this._groups = new Map();       // groupId → GroupState
  this._newest = null;
  this._groupGaps = [];           // [from, to] groups said not to exist
  this._trackEnd = null;          // { group, object }: nothing above exists
}

function GroupState() {
  this.objs = new Map();          // objectId → { hash, mode, subgroup, priority }
  this.subgroups = new Map();     // subgroupId → { priority, final }
  this.final = null;              // largest Object ID that may exist
  this.objGaps = [];              // [from, to] objects said not to exist
  this.groupGap = undefined;      // Prior Group ID Gap value seen in this group
}

TrackValidator.prototype._group = function (g) {
  var st = this._groups.get(g);
  if (!st) {
    st = new GroupState();
    this._groups.set(g, st);
    if (this._newest === null || g > this._newest) {
      this._newest = g;
      var floor = g - this._window, self = this;
      this._groups.forEach(function (x, id) { if (id <= floor) self._groups.delete(id); });
    }
  }
  return st;
};

function inSpans(spans, v) {
  for (var i = 0; i < spans.length; i++) if (v >= spans[i][0] && v <= spans[i][1]) return true;
  return false;
}

function addSpan(spans, from, to) {
  spans.push([from, to]);
  if (spans.length > 64) spans.shift();
}

// 32-bit FNV-1a over bytes: enough to tell two payloads apart.
function fingerprint(bytes) {
  var h = 0x811c9dc5;
  if (!bytes) return h;
  for (var i = 0; i < bytes.length; i++) { h ^= bytes[i]; h = Math.imul(h, 0x01000193) >>> 0; }
  return (h ^ bytes.length) >>> 0;
}

/** The reason `obj` makes the track malformed, or null (then it is recorded). */
TrackValidator.prototype.object = function (obj) {
  var g = Number(obj.groupId), o = Number(obj.objectId);
  var status = obj.status === undefined ? OBJECT_STATUS.NORMAL : obj.status;
  var props = obj.properties || [];
  var bad = propertyListProblem(props);
  if (bad) return bad;
  for (var i = 0; i < props.length; i++) {
    if (isMandatory(Number(props[i].type))) return 'a Mandatory Track Property as an Object Property';
  }
  if (inSpans(this._groupGaps, g)) return 'an object in group ' + g + ', which a Prior Group ID Gap said does not exist';
  var te = this._trackEnd;
  if (te && (g > te.group || (g === te.group && o > te.object)) && status === OBJECT_STATUS.NORMAL) {
    return 'an object after the end of the track';
  }
  var gs = this._group(g);
  if (gs.final !== null && o > gs.final && status === OBJECT_STATUS.NORMAL) return 'an object after the end of group ' + g;
  var mode = obj.datagram ? 'datagram' : 'subgroup';
  var sgId = obj.datagram ? null : (obj.subgroupId === undefined ? 0 : Number(obj.subgroupId));
  var pri = obj.publisherPriority;

  // 6, 7: the same object again
  var seen = gs.objs.get(o);
  var hash = ((obj._payloadHash !== undefined ? obj._payloadHash : fingerprint(obj.payload)) ^ fingerprint(immutableBytes(props))) >>> 0;
  if (seen) {
    if (seen.hash !== hash) return 'object ' + g + ':' + o + ' again with another payload or Immutable Properties';
    if (seen.mode !== mode) return 'object ' + g + ':' + o + ' again by another Delivery Mode';
    if (seen.subgroup !== sgId) return 'object ' + g + ':' + o + ' again in another subgroup';
    if (pri !== undefined && seen.priority !== undefined && seen.priority !== pri) return 'object ' + g + ':' + o + ' again with another priority';
    return null;
  }

  // 1, 2: per subgroup
  if (sgId !== null) {
    var sg = gs.subgroups.get(sgId);
    if (!sg) { sg = { priority: pri, final: null }; gs.subgroups.set(sgId, sg); }
    else if (pri !== undefined && sg.priority !== undefined && sg.priority !== pri) return 'subgroup ' + g + ':' + sgId + ' with two Publisher Priorities';
    if (sg.final !== null && o > sg.final) return 'an object after the end of subgroup ' + g + ':' + sgId;
  }

  if (status === OBJECT_STATUS.NORMAL) {
    // § Prior Object ID Gap
    if (inSpans(gs.objGaps, o)) return 'object ' + g + ':' + o + ', which a Prior Object ID Gap said does not exist';
    var og = getProperty(props, PROPERTY.PRIOR_OBJECT_ID_GAP);
    if (og !== undefined) {
      og = Number(og);
      if (og > o) return 'a Prior Object ID Gap larger than the Object ID';
      for (var k = o - og; k < o; k++) if (gs.objs.has(k)) return 'a Prior Object ID Gap covering object ' + g + ':' + k + ', already received';
      if (og) addSpan(gs.objGaps, o - og, o - 1);
    }
    // § Prior Group ID Gap
    var gg = getProperty(props, PROPERTY.PRIOR_GROUP_ID_GAP);
    if (gg !== undefined) {
      gg = Number(gg);
      if (gg > g) return 'a Prior Group ID Gap larger than the Group ID';
      if (gs.groupGap !== undefined && gs.groupGap !== gg) return 'group ' + g + ' with two Prior Group ID Gaps';
      gs.groupGap = gg;
      for (var x = g - gg; x < g; x++) {
        var other = this._groups.get(x);
        if (other && other.objs.size) return 'a Prior Group ID Gap covering group ' + x + ', already received';
      }
      if (gg) addSpan(this._groupGaps, g - gg, g - 1);
    }
  } else if (status === OBJECT_STATUS.END_OF_GROUP) {
    // 4: nothing at or after this ID — not before it either, once received
    var maxEog = maxKey(gs.objs);
    if (maxEog !== null && maxEog >= o) return 'END_OF_GROUP at ' + g + ':' + o + ' below an object already received';
    gs.final = gs.final === null ? o - 1 : Math.min(gs.final, o - 1);
  } else if (status === OBJECT_STATUS.END_OF_TRACK) {
    // 5
    var self = this, above = false;
    this._groups.forEach(function (st, id) {
      if (id > g && st.objs.size) above = true;
      if (id === g) { var m = maxKey(st.objs); if (m !== null && m >= o) above = true; }
    });
    if (above) return 'END_OF_TRACK at ' + g + ':' + o + ' below an object already received';
    this._trackEnd = { group: g, object: o - 1 };
  }

  gs.objs.set(o, { hash: hash, mode: mode, subgroup: sgId, priority: pri });
  return null;
};

/** A subgroup stream ended with FIN after `last` (null = no object). */
TrackValidator.prototype.subgroupEnd = function (g, sgId, last, endOfGroup) {
  if (last === null) return null;
  g = Number(g); sgId = Number(sgId); last = Number(last);
  var gs = this._group(g);
  var sg = gs.subgroups.get(sgId);
  if (!sg) { sg = { priority: undefined, final: null }; gs.subgroups.set(sgId, sg); }
  if (sg.final !== null && sg.final !== last) return 'subgroup ' + g + ':' + sgId + ' ended twice with different final objects';
  sg.final = last;
  var problem = null;
  gs.objs.forEach(function (e, id) { if (e.subgroup === sgId && id > last) problem = 'an object after the end of subgroup ' + g + ':' + sgId; });
  if (problem) return problem;
  if (endOfGroup) {
    var m = maxKey(gs.objs);
    if (m !== null && m > last) return 'an object after the end of group ' + g;
    gs.final = gs.final === null ? last : Math.min(gs.final, last);
  }
  return null;
};

function maxKey(map) {
  var m = null;
  map.forEach(function (v, k) { if (m === null || k > m) m = k; });
  return m;
}

function immutableBytes(props) {
  for (var i = 0; i < props.length; i++) if (props[i].type === PROPERTY.IMMUTABLE_PROPERTIES) return props[i].value;
  return null;
}


// The checks a Track / SharedAlias / Fetch runs (see TrackValidator).
function checkObject(target, obj) {
  if (!target._validator) target._validator = new TrackValidator(target._session ? target._session._malformedWindow : 16);
  var why = target._validator.object(obj);
  if (why) { target._malformed(why); return false; }
  return true;
}
function checkSubgroupEnd(target, g, sg, last, eog) {
  if (!target._validator) target._validator = new TrackValidator(target._session ? target._session._malformedWindow : 16);
  var why = target._validator.subgroupEnd(g, sg, last, eog);
  if (why) { target._malformed(why); return false; }
  return true;
}


// ═══════════════════════════════════════════════════════════════════
//  Objects in parts, received (partialObjects: true)
// ═══════════════════════════════════════════════════════════════════
//
// 'objectStart' (obj) as soon as an object's header is in: its fields
// (groupId, objectId, subgroupId, properties, payloadLength, …), then
//   obj.on('data', fn(bytes))   each part as it arrives
//   obj.on('end', fn())          complete
//   obj.on('abort', fn(code))    it will not complete (its stream was
//                                reset, the track was malformed, …)
// What a relay needs to forward an object while it arrives. The malformed
// checks that compare payloads run at the end; maxObjectSize does not
// apply, since nothing is held.

function PartialObject(meta) {
  for (var k in meta) if (Object.prototype.hasOwnProperty.call(meta, k)) this[k] = meta[k];
  this.received = 0;
  this._ee = new EventEmitter();
  this._left = meta.payloadLength;
  this._hash = 0x811c9dc5;          // fingerprint(), a part at a time
  this._over = false;
}
PartialObject.prototype.on = function (ev, fn) { this._ee.on(ev, fn); return this; };
PartialObject.prototype.off = function (ev, fn) { this._ee.off(ev, fn); return this; };
PartialObject.prototype._data = function (bytes) {
  var h = this._hash;
  for (var i = 0; i < bytes.length; i++) { h ^= bytes[i]; h = Math.imul(h, 0x01000193) >>> 0; }
  this._hash = h;
  this._left -= bytes.length;
  this.received += bytes.length;
  this._ee.emit('data', bytes);
};
PartialObject.prototype._end = function () {
  if (this._over) return;
  this._over = true;
  this._ee.emit('end');
};
PartialObject.prototype._abort = function (code) {
  if (this._over) return;
  this._over = true;
  this._ee.emit('abort', code);
};
// For the malformed checks: the object, with its payload's fingerprint.
PartialObject.prototype._asObject = function () {
  var o = {};
  for (var k in this) if (Object.prototype.hasOwnProperty.call(this, k) && k.charAt(0) !== '_') o[k] = this[k];
  o.payload = null;
  o._payloadHash = (this._hash ^ this.payloadLength) >>> 0;
  return o;
};

// The bytes of the current part-object that are in; true when complete.
MoqtSession.prototype._feedPartial = function (st, d) {
  var po = d.partialObj, n = Math.min(st.q.length, po._left);
  if (n) po._data(st.q.take(n));
  return po._left === 0;
};
// Its stream is gone: the object will not complete.
function abortPartial(st, code) {
  if (st.data && st.data.partialObj) { var po = st.data.partialObj; st.data.partialObj = null; po._abort(code); }
}


// ═══════════════════════════════════════════════════════════════════
//  Track — the subscriber's view of one subscription
// ═══════════════════════════════════════════════════════════════════
//
// Events:
//   'object'  (obj)    { groupId, subgroupId, objectId, payload, properties,
//                        status, publisherPriority, datagram, endOfGroup?,
//                        fill? (true: came on the fill fetch stream),
//                        first? (true: the first object ever published in
//                        its subgroup — FIRST_OBJECT) }
//   'range'   (r)      { kind: 'nonexistent' | 'unknown' | 'timedout',
//                        from: {group, object}, to: {group, object} }
//                      inclusive; what a fill stream says about Locations
//                      it did not carry (marked, or an unmarked gap,
//                      which § Gaps in a Fetch Stream defines as
//                      non-existent)
//   'fill'    (err)    the fill fetch stream ended: null = complete (FIN),
//                      an error (code: the reset code) = failed; what did
//                      not arrive was reported 'unknown' first
//   'done'    (info)   { statusCode, streamCount, reason } — PUBLISH_DONE
//   'state'   (info)   PUBLISH_STATE_NOTIFY, friendly view + raw params
//   'error'   (err)    the subscription failed after being established
//   'cancel'  (code)   a PUBLISH from the peer was withdrawn before we answered
//   'update'  (u)      the publisher updated its PUBLISH (REQUEST_UPDATE)
//
// Also: expires / expiresAt (§ EXPIRES, from SUBSCRIBE_OK, PUBLISH or an
// update's answer), dynamicGroups, requestNewGroup(cb), auth (a PUBLISH's
// tokens, resolved).
//   'close'   ()       all state for it is gone
//
// obj.payload may be a view into the buffer the binding passed in;
// copy it (slice()) to keep it past the current event.

function Track(session, namespace, name) {
  this._ee = new EventEmitter();
  this._session = session;
  this.namespace = namespace;
  this.name = name;
  this.alias = null;
  this.properties = [];
  this.largest = null;
  this._stream = null;
  this._requestId = null;
  this._cb = null;
  this._established = false;
  this._closed = false;
  this._done = null;              // PUBLISH_DONE info once received
  this._backlog = null;           // held objects being handed over (see _registerAlias)
  this._dataStreams = 0;          // data streams seen
  this._openData = new Set();     // data streams still open
  this._updates = [];             // callbacks of outstanding REQUEST_UPDATEs
  this._heldUpdates = [];         // a PUBLISH's updates that came before our answer
  this._maxGroup = null;          // largest Group ID received
  this._incoming = false;         // established by the peer's PUBLISH
  this._groupOrder = undefined;   // as requested in SUBSCRIBE
  this._fill = null;              // fill request, if any
}

Track.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
Track.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };

/**
 * Change the subscription (REQUEST_UPDATE). Same options as subscribe():
 * forward, priority, filter, params.  cb(err) when answered.
 */
Track.prototype.update = function (o, cb) {
  var s = this._session;
  o = o || {};
  if (!this._established || this._closed) {
    if (cb) later(cb, new Error('Track.update: subscription is not established'));
    return this;
  }
  var filters = updateRangeFilters(this._rangeFilters, filterParams(o.rangeFilters, o.removeFilters));
  var tooMany = s._filtersOverPeerLimit(filters);
  if (tooMany) { if (cb) later(cb, requestError(REQUEST_ERROR.INVALID_FILTER, tooMany)); return this; }
  this._rangeFilters = filters;
  noteOptions(this, o);
  if (o.priority !== undefined) s._requestOrder(this._stream, o.priority);   // our request stream follows
  var id = s._allocRequestId();
  if (o.fill) {
    // § Updating Subscriptions: a fill on REQUEST_UPDATE opens a fetch
    // stream named by this update's Request ID.
    s._fetchTargets.set(id, { requestId: id, target: this, fill: normalizeFill(o.fill, filters) });
  }
  this._updates.push({ cb: cb || null, requestId: id, filter: o.filter });
  s._sendRequest(this._stream, { type: MSG.REQUEST_UPDATE,
    requestId: id, params: subscriptionParams(o) }, o.auth);
  return this;
};

// ── Answering a PUBLISH (the Track is the request) ────────────────

// § REQUEST_UPDATE: Range Filters come from the subscriber only.
var PUBLISHER_UPDATE_PARAMS = PARAMS_FOR.update.subscription.filter(function (t) {
  return t < PARAM.SUBGROUP_FILTER || t > PARAM.TRACK_PROPERTY_FILTER;
});

// The publisher's REQUEST_UPDATE of its PUBLISH: reported as 'update'
// (friendly view + raw params), answered with REQUEST_OK.
Track.prototype._onPublisherUpdate = function (m) {
  checkParams(m.params, PUBLISHER_UPDATE_PARAMS, 'the publisher\'s REQUEST_UPDATE');
  if (m.authError) {
    this._session._send(this._stream, buildMessage({ type: MSG.REQUEST_ERROR, errorCode: m.authError.code,
      retryInterval: 0, reason: m.authError.reason }), false);
    return;
  }
  var info = describeParams(m.params, { requestId: m.requestId, auth: m.auth, params: m.params });
  this._session._send(this._stream, buildMessage({ type: MSG.REQUEST_OK, params: [], properties: [] }), false);
  this._ee.emit('update', info);
};

/** PUBLISH_OK (REQUEST_OK). o.expires (ms) → EXPIRES; o.params raw. Returns this. */
Track.prototype.accept = function (o) {
  this._checkAnswer('accept');
  this._answered = true;
  o = o || {};
  this._acceptOptions = o;
  this._partial = !!o.partialObjects;
  var params = (o.params || []).slice();
  if (o.expires !== undefined) params.push({ type: PARAM.EXPIRES, value: o.expires });
  this._session._send(this._stream, buildMessage({ type: MSG.REQUEST_OK,
    params: params, properties: [] }), false);
  this._resolveFilter();
  this._establish(this.alias);
  var held = this._heldUpdates;
  this._heldUpdates = [];
  for (var i = 0; i < held.length && !this._closed; i++) this._onPublisherUpdate(held[i]);
  return this;
};

/** REQUEST_ERROR (default UNINTERESTED); its data is not read. */
Track.prototype.reject = function (code, reason, o) {
  this._checkAnswer('reject');
  var m = this._session._errorMessage(code === undefined ? REQUEST_ERROR.UNINTERESTED : code, reason, o, 'track', 'Track.reject()');
  this._answered = true;
  this._closed = true;
  this._session._send(this._stream, buildMessage(m), true);
  this._stopData();
  this._session._forget(this._stream);
  this._finish();
};

Track.prototype._checkAnswer = function (what) {
  if (!this._incoming) throw new Error('Track.' + what + '(): only for a PUBLISH from the peer');
  if (this._answered) throw new Error('Track.' + what + '(): the publish was already answered');
  if (this._closed) throw new Error('Track.' + what + '(): the publish is over (cancelled by the publisher, or the session closed)');
};

/** true once the subscription is over (or was cancelled before the answer). */
Object.defineProperty(Track.prototype, 'closed', { get: function () { return this._closed; } });

/** DYNAMIC_GROUPS: the publisher starts a group on request (requestNewGroup()). */
Object.defineProperty(Track.prototype, 'dynamicGroups', { get: function () { return hasDynamicGroups(this.properties); } });

/**
 * Ask the original publisher for a new group (REQUEST_UPDATE with
 * NEW_GROUP_REQUEST = the largest group known + 1, or 0). Refused here
 * when the track did not declare DYNAMIC_GROUPS 1 — the draft forbids
 * sending it then. cb(err).
 */
Track.prototype.requestNewGroup = function (cb) {
  if (!this.dynamicGroups) {
    if (cb) later(cb, new Error('Track.requestNewGroup: the track does not declare DYNAMIC_GROUPS'));
    return this;
  }
  var known = this._maxGroup;
  if (this.largest && (known === null || Number(this.largest.group) > known)) known = Number(this.largest.group);
  return this.update({ newGroup: known === null ? 0 : known + 1 }, cb);
};

/** Unsubscribe: cancel the request stream and stop reading its data. */
Track.prototype.close = function () {
  if (this._closed) return;
  if (this._incoming && !this._answered) return this.reject();
  var s = this._session;
  this._closed = true;
  s._awaitingOk.delete(this);
  if (this._cb) {
    var cb = this._cb;
    this._cb = null;
    later(cb, requestError(STREAM_RESET.CANCELLED, 'cancelled before a response', 'stream'), null);
  }
  if (this._stream) {
    s._reset(this._stream, STREAM_RESET.CANCELLED);
    s._stopSending(this._stream, STREAM_RESET.CANCELLED);
    s._forget(this._stream);
  }
  this._stopData();
  this._finish();
};

Track.prototype._establish = function (alias) {
  this.alias = alias;
  this._established = true;
  this._session._registerAlias(alias, this);
  // A fill that arrived before SUBSCRIBE_OK can be read now — on the next
  // tick, like held objects (_registerAlias): the subscribe callback
  // runs right after this and is where 'object' gets its listener.
  var self = this, s = this._session;
  later(function () {
    if (self._closed) return;
    self._openData.forEach(function (st) { if (st.data && st.data.fetch) s._pump(st); });
  });
};

// ── The fetch streams of this subscription (fills) ──
// The interface the session's fetch-stream reader uses; Fetch has its own.

// Readable once established: the group order can come from SUBSCRIBE_OK.
Track.prototype._fetchReady = function () { return this._established; };

// Group order of a fill: the one asked for inside FILL_PARAMETERS, else
// the subscription's, else the publisher's default (§ GROUP_ORDER).
Track.prototype._fetchDescending = function (entry) {
  var order = entry.fill && entry.fill.groupOrder !== undefined ? entry.fill.groupOrder : this._groupOrder;
  if (order === undefined) order = defaultGroupOrder(this.properties);
  return order === GROUP_ORDER.DESCENDING;
};

// Where a fill range starts (§ Fill Semantics): { Largest Object.Group +
// 1 − StartGroup, 0 } for a relative fill, the filter's start for an
// absolute one, the track's start for the whole track.
Track.prototype._fetchStart = function (entry) {
  var f = entry.fill;
  if (f && f.groups !== undefined) {
    return this.largest ? { group: Math.max(0, Number(this.largest.group) + 1 - f.groups), object: 0 } : null;
  }
  if (f && f.filter && f.filter.startGroup !== undefined && f.filter.filterType !== LOCATION_FILTER.RELATIVE_START_GROUP) {
    return { group: Number(f.filter.startGroup), object: Number(f.filter.startObject || 0) };
  }
  return { group: 0, object: 0 };
};

// The fill's stream ended: the unmarked tail up to Largest Object (as of
// the response that started it), then 'fill'.
Track.prototype._fetchStreamDone = function (entry, d) {
  this._session._fetchTail(this, d, this.largest);
  this._session._fetchTargets.delete(entry.requestId);
  this._ee.emit('fill', null);
};

// The fill's last Location: Largest Object as of the response.
Track.prototype._fetchEnd = function () { return this.largest; };

// The fill failed (its stream was reset); the subscription goes on.
Track.prototype._fetchStreamFailed = function (entry, code) {
  this._session._fetchTargets.delete(entry.requestId);
  if (!this._closed) this._ee.emit('fill', requestError(code, 'fill stream reset', 'stream'));
};

Track.prototype._range = function (kind, from, to) {
  if (this._closed) return;
  if (this._backlog) { this._backlog.push({ _range: { kind: kind, from: from, to: to } }); return; }
  this._ee.emit('range', { kind: kind, from: from, to: to });
};

/** Stop the fill fetch stream (STOP_SENDING); the subscription goes on. */
Track.prototype.cancelFill = function () {
  var s = this._session, self = this, fills = [];
  this._openData.forEach(function (st) { if (st.data && st.data.fetch) fills.push(st); });
  fills.forEach(function (st) {
    s._stopSending(st, STREAM_RESET.CANCELLED);
    s._forget(st);
    self._dataStreamEnded(st);          // seen and done, as far as Stream Count goes
  });
};

Track.prototype._onMessage = function (m) {
  var s = this._session;
  if (this._incoming && m.type === MSG.REQUEST_UPDATE) {
    // The publisher updates its PUBLISH (§ REQUEST_UPDATE: the sender of
    // a request can). Before our answer it waits, like any update.
    s._checkPeerRequestId(m.requestId);
    if (this._closed) return;
    if (!this._answered) { s._holdUpdate(this._heldUpdates, m); return; }
    this._onPublisherUpdate(m);
    return;
  }
  if (!this._established && !this._incoming) {
    // First response to our SUBSCRIBE.
    if (m.type === MSG.SUBSCRIBE_OK) {
      var unknownProp = s._unknownMandatory(m.properties, true);
      if (unknownProp !== null) {
        // § Mandatory to Understand Track Properties: cancel the subscription.
        var cb0 = this._cb; this._cb = null;
        this.close();
        if (cb0) cb0(requestError(REQUEST_ERROR.UNSUPPORTED_EXTENSION, 'mandatory track property 0x' + unknownProp.toString(16)), null);
        return;
      }
      this.properties = m.properties;
      describeParams(m.params, this);
      this._resolveFilter();
      this._establish(m.trackAlias);
      this._callback(null);
      return;
    }
    if (m.type === MSG.REQUEST_ERROR) {
      this._closed = true;
      s._fin(this._stream);
      this._callback(s._requestFailed(m, this, 'track'));
      return;
    }
    throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' before SUBSCRIBE_OK');
  }

  switch (m.type) {
    case MSG.REQUEST_OK:
    case MSG.REQUEST_ERROR: {
      if (!this._updates.length) {
        throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'unexpected ' + MSG_NAMES[m.type]);
      }
      var u = this._updates.shift();
      if (m.type === MSG.REQUEST_OK) {
        checkParams(m.params, PARAMS_FOR.ok.update, 'REQUEST_UPDATE OK');
        checkNoProperties(m, 'REQUEST_UPDATE OK');
        describeParams(m.params, this);
        if (u.filter !== undefined) { this._filter = u.filter; this._resolveFilter(); }
      }
      else s._fetchTargets.delete(u.requestId);
      if (u.cb) u.cb(m.type === MSG.REQUEST_OK ? null : s._requestFailed(m, null, 'update'));
      return;
    }
    case MSG.PUBLISH_STATE_NOTIFY:
      // The state now: Largest Object (always there when known) and the rest.
      describeParams(m.params, this);
      this._ee.emit('state', describeParams(m.params, { params: m.params }));
      return;
    case MSG.PUBLISH_DONE:
      if (this._done) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'second PUBLISH_DONE');
      this._done = { statusCode: knownCode('publishDone', m.statusCode), streamCount: m.streamCount, reason: m.reason };
      if (this._done.statusCode !== m.statusCode) this._done.receivedCode = m.statusCode;
      this._checkStreamCount();
      this._ee.emit('done', this._done);
      this._maybeFinish();
      return;
  }
  throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' is not valid on a subscription');
};

Track.prototype._callback = function (err) {
  this._session._awaitingOk.delete(this);
  var cb = this._cb;
  this._cb = null;
  if (cb) cb(err, err ? null : this);
};

Track.prototype._peerFin = function () {
  var s = this._session;
  if (!this._established && !this._closed) {
    this._closed = true;
    this._callback(SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'request stream closed without a response'));
    return;
  }
  // Responder finished: answer with our FIN (§ Graceful Request Stream Closure).
  s._fin(this._stream);
  if (!this._done && !this._closed) {
    // FIN without PUBLISH_DONE on an established subscription: failed.
    this._ee.emit('error', SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'subscription stream closed without PUBLISH_DONE'));
  }
};

Track.prototype._peerCancelled = function (how, code) {
  if (this._closed) return;
  // Our side of the request stream closes too, as every request does.
  this._session._reset(this._stream, STREAM_RESET.CANCELLED);
  this._session._stopSending(this._stream, STREAM_RESET.CANCELLED);
  this._session._forget(this._stream);
  if (this._incoming && !this._answered) {
    // The publisher withdrew its PUBLISH before we answered.
    this._closed = true;
    this._stopData();
    this._session._retireAlias(this.alias, this);
    this._session._forget(this._stream);
    this._ee.emit('cancel', knownCode('stream', code));
    this._finish();
    return;
  }
  if (!this._established) {
    this._closed = true;
    this._callback(requestError(code, 'request cancelled by peer', 'stream'));
    return;
  }
  this._ee.emit('error', requestError(code, 'subscription cancelled by peer', 'stream'));
  this._closed = true;
  this._stopData();
  this._finish();
};

Track.prototype._sessionClosed = function (info) {
  if (!this._established && this._cb) {
    this._closed = true;
    this._callback(SessionError(info.code, 'session closed'));
    return;
  }
  if (!this._closed) { this._closed = true; this._finish(); }
};

// ── Shared Track Aliases (§ Track Alias) ──
// Subscriptions to the same Track may share an alias. Objects on it are
// then sorted by re-applying each subscription's filters, and a copy
// sent once per matching subscription is delivered once per subscription.

Track.prototype._resolveFilter = function () {
  this._filterRange = this._filter ? resolveLocationFilter(this._filter, this.largest, false) : null;
};

var SEEN_KEPT = 1024;

Track.prototype._wants = function (obj) {
  if (this._filterRange && !inLocationRange(this._filterRange, Number(obj.groupId), Number(obj.objectId))) return false;
  if (this._rangeFilters && this._rangeFilters.length) {
    var e = { subgroupId: obj.datagram ? null : obj.subgroupId, objectId: obj.objectId,
              publisherPriority: obj.publisherPriority, properties: obj.properties };
    if (!rangeFiltersPass(this._rangeFilters, e, defaultPublisherPriority(this.properties))) return false;
  }
  var k = obj.groupId + ':' + obj.objectId;
  if (!this._seen) this._seen = new Set();
  if (this._seen.has(k)) return false;
  this._seen.add(k);
  if (this._seen.size > SEEN_KEPT) this._seen.delete(this._seen.values().next().value);
  return true;
};

function defaultPublisherPriority(props) {
  var v = getProperty(props, PROPERTY.DEFAULT_PUBLISHER_PRIORITY);
  return v === undefined ? DEFAULT_PRIORITY : Number(v);
}

// What an alias shared by several subscriptions maps to: the same
// interface the data paths use for one Track.
function SharedAlias(alias, members) {
  this._session = members[0]._session;
  this.alias = alias;
  this.members = members;
  this._closed = false;
  this._open = new Set();            // data streams seen, given to members that join later
}
SharedAlias.prototype._receive = function (obj) {
  var list = this.members.slice();
  for (var i = 0; i < list.length; i++) if (!list[i]._closed && list[i]._wants(obj)) list[i]._receive(obj);
};
SharedAlias.prototype._malformed = function (why) {
  this.members.slice().forEach(function (t) { t._malformed(why); });
};
SharedAlias.prototype._range = function (kind, from, to) {
  this.members.forEach(function (t) { t._range(kind, from, to); });
};
SharedAlias.prototype._dataStreamOpened = function (st) {
  this._open.add(st);
  this.members.forEach(function (t) { t._dataStreamOpened(st); });
};
SharedAlias.prototype._dataStreamEnded = function (st, fin, code) {
  this._open.delete(st);
  this.members.forEach(function (t) { t._dataStreamEnded(st, fin, code); });
};

function sameTrack(a, b) {
  return namespaceKey(a.namespace, a.name) === namespaceKey(b.namespace, b.name);
}

// § Malformed Tracks: cancel the subscription, tell the application.
Track.prototype._malformed = function (why) {
  if (this._closed) return;
  this._ee.emit('error', requestError(PUBLISH_DONE.MALFORMED_TRACK, 'malformed track: ' + why, 'publishDone'));
  this.close();
};

Track.prototype._receive = function (obj) {
  if (this._closed) return;
  var g = Number(obj.groupId);
  if (this._maxGroup === null || g > this._maxGroup) this._maxGroup = g;
  var loc = { group: g, object: Number(obj.objectId) };
  if (!this._lastLoc || cmpLoc(loc, this._lastLoc) > 0) this._lastLoc = loc;   // what came, at most (Migration)
  if (this._backlog) { this._backlog.push(obj); return; }
  this._ee.emit('object', obj);
};

// An object arriving in parts (partialObjects): 'objectStart'.
Track.prototype._receiveStart = function (po) {
  if (this._closed) return;
  var g = Number(po.groupId);
  if (this._maxGroup === null || g > this._maxGroup) this._maxGroup = g;
  var loc = { group: g, object: Number(po.objectId) };
  if (!this._lastLoc || cmpLoc(loc, this._lastLoc) > 0) this._lastLoc = loc;
  this._ee.emit('objectStart', po);
};
Track.prototype._partialFor = function () { return !!this._partial && this._established && !this._backlog && !this._closed; };

Track.prototype._flushBacklog = function () {
  var list = this._backlog;
  if (!list) return;
  for (var i = 0; i < list.length && !this._closed; i++) {
    if (list[i]._range) this._ee.emit('range', list[i]._range);
    else this._ee.emit('object', list[i]);
  }
  this._backlog = null;
  this._maybeFinish();
};

Track.prototype._dataStreamOpened = function (st) {
  this._dataStreams++;
  this._openData.add(st);
  this._checkStreamCount();
};

// § PUBLISH_DONE: more streams than its Stream Count MAY close the
// session. Not when the count is "unknown" (2^64 − 1, any count past
// 2^53), nor for a shared alias, where the draft does not say which
// subscription a stream is counted for.
Track.prototype._checkStreamCount = function () {
  var d = this._done;
  if (!d || this._dataStreams <= d.streamCount) return;           // 2^64 − 1 is a BigInt: never below
  if (this._session._tracksByAlias.get(this.alias) instanceof SharedAlias) return;
  throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'more data streams than PUBLISH_DONE\'s Stream Count (' + d.streamCount + ')');
};

Track.prototype._dataStreamEnded = function (st) {
  this._openData.delete(st);
  this._maybeFinish();
};

// After PUBLISH_DONE, state goes once every announced stream was seen and closed.
Track.prototype._maybeFinish = function () {
  if (!this._done || this._closed || this._backlog) return;
  if (this._openData.size === 0 && (this._dataStreams >= this._done.streamCount || this._doneExpired)) {
    this._closed = true;
    if (this._doneTimer) { clearTimeout(this._doneTimer); this._doneTimer = null; }
    this._finish();
    return;
  }
  // § PUBLISH_DONE: wait for late streams at least the larger delivery
  // timeout (and publishDoneTimeout); then only for those already open.
  if (!this._doneTimer && !this._doneExpired) {
    var self = this, s = this._session, o = this._options || {};
    var pubO = getProperty(this.properties, PROPERTY.OBJECT_DELIVERY_TIMEOUT);
    var pubS = getProperty(this.properties, PROPERTY.SUBGROUP_DELIVERY_TIMEOUT);
    var wait = Math.max(minTimeout(pubO === undefined ? 0 : Number(pubO), o.objectDeliveryTimeout || 0),
                        minTimeout(pubS === undefined ? 0 : Number(pubS), o.subgroupDeliveryTimeout || 0),
                        s._doneTimeout);
    this._doneTimer = setTimeout(function () {
      self._doneTimer = null;
      self._doneExpired = true;
      if (!s._closed) self._maybeFinish();
    }, wait);
  }
};

Track.prototype._stopData = function () {
  var s = this._session;
  this._openData.forEach(function (st) { s._stopSending(st, STREAM_RESET.CANCELLED); s._forget(st); });
  this._openData.clear();
};

Track.prototype._finish = function () {
  if (this._finished) return;
  this._finished = true;
  if (this._doneTimer) { clearTimeout(this._doneTimer); this._doneTimer = null; }
  var targets = this._session._fetchTargets;
  var self = this;
  targets.forEach(function (e, id) { if (e.target === self) targets.delete(id); });
  this._session._retireAlias(this.alias, this);
  if (this._incoming) {
    var key = namespaceKey(this.namespace, this.name), peer = this._session._peerTracks;
    if (peer.get(key) === this) peer.delete(key);
  }
  this._ee.emit('close');
};


// ═══════════════════════════════════════════════════════════════════
//  Data streams: outgoing queue, drain, expiry
// ═══════════════════════════════════════════════════════════════════
//
// While a data stream is writable, objects go straight to the binding.
// While it is blocked, they wait here — not in the transport — so that
// OBJECT_DELIVERY_TIMEOUT can still drop them. An entry is one object
// (header + payload) or the stream's FIN; objects are never split.

// Bytes handed to the binding, counted for RESET_STREAM_AT (see _reset).
MoqtSession.prototype._emitData = function (st, bytes) {
  st.sent = (st.sent || 0) + bytes.length;
  this._ee.emit('stream_data', st.sid, bytes, false);
};

MoqtSession.prototype._dataWrite = function (st, chunks, at) {
  if (this._closed || st.finSent || st.resetSent || st.finQueued) return;
  if (!st.blocked && !st.outq) {
    for (var i = 0; i < chunks.length; i++) this._emitData(st, chunks[i]);
    return;
  }
  var bytes = 0;
  for (var j = 0; j < chunks.length; j++) bytes += chunks[j].length;
  if (!st.outq) { st.outq = []; st.writer._queued.add(st); }
  st.outq.push({ chunks: chunks, bytes: bytes, at: at, fin: false });
  this._bufferedBytes += bytes;
  st.writer._buffer(bytes);
  if (this._maxBuffered && this._bufferedBytes > this._maxBuffered) this._shedLater();
};

// § Resource Exhaustion: "the publisher ... MUST cancel a stream,
// preferably the one with the lowest priority, after reaching a resource
// limit" — above maxBufferedBytes queued, the lowest-priority streams
// with queued data are reset (EXCESSIVE_LOAD) until it fits. A subgroup
// so reset is not reopened, like an expired one. On its own turn: never
// inside the write that crossed the line.
MoqtSession.prototype._shedLater = function () {
  if (this._shedPending) return;
  var self = this;
  this._shedPending = true;
  later(function () { self._shedPending = false; self._shed(); });
};
MoqtSession.prototype._shed = function () {
  var streams = this._streams;
  while (!this._closed && this._maxBuffered && this._bufferedBytes > this._maxBuffered) {
    var victim = null;
    Object.keys(streams).forEach(function (sid) {
      var x = streams[sid];
      if (!x.outq || x.resetSent || !x.outq.some(function (e) { return e.bytes > 0; })) return;
      if (!victim || x.sendOrder < victim.sendOrder) victim = x;
    });
    if (!victim) return;
    if (victim.writer instanceof TrackWriter) {
      victim.writer._expired(victim);
      this._reset(victim, STREAM_RESET.EXCESSIVE_LOAD);
    } else {
      victim.writer._abort(STREAM_RESET.EXCESSIVE_LOAD);
    }
  }
};

MoqtSession.prototype._dataFin = function (st) {
  if (this._closed || st.finSent || st.resetSent || st.finQueued) return;
  if (st.outq) {
    st.finQueued = true;
    st.outq.push({ fin: true, bytes: 0 });
    if (st.writer instanceof TrackWriter) this._startSubgroupTimer(st);
    return;
  }
  this._fin(st);
  this._startSubgroupTimer(st);
};

MoqtSession.prototype._drain = function (st) {
  var w = st.writer;
  var limit = w._objectTimeout(st);
  while (st.outq && st.outq.length && !st.blocked) {
    var e = st.outq[0];
    if (e.fin) {
      st.outq.shift();
      this._fin(st);
      this._startSubgroupTimer(st);
      continue;
    }
    if (limit && e.at !== null && now() - e.at > limit) {
      // § Delivery Timeouts: reset with DELIVERY_TIMEOUT, do not reopen.
      w._expired(st);
      this._reset(st, STREAM_RESET.DELIVERY_TIMEOUT);
      return;
    }
    st.outq.shift();
    this._bufferedBytes -= e.bytes;
    w._unbuffer(e.bytes);
    for (var i = 0; i < e.chunks.length; i++) this._emitData(st, e.chunks[i]);
  }
  if (st.outq && !st.outq.length) this._queueEmptied(st);
};

MoqtSession.prototype._dropQueue = function (st) {
  var n = 0;
  for (var i = 0; i < st.outq.length; i++) n += st.outq[i].bytes;
  this._bufferedBytes -= n;
  st.writer._unbuffer(n);
  this._queueEmptied(st);
};

MoqtSession.prototype._queueEmptied = function (st) {
  st.outq = null;
  st.writer._streamFlushed(st);
  this._forget(st);
};

// § Delivery Timeouts: SUBGROUP_DELIVERY_TIMEOUT runs from the moment
// the subgroup is known complete — the FIN asked for, even while queued
// behind a blocked stream — until the binding reports all data
// delivered; on expiry the stream is reset.
MoqtSession.prototype._startSubgroupTimer = function (st) {
  var self = this;
  if (st.subgroupTimerStarted) return this._forget(st);
  st.subgroupTimerStarted = true;
  var limit = st.writer ? st.writer._subgroupTimeout(st) : 0;
  if (!limit || st.delivered) return this._forget(st);
  st.timer = setTimeout(function () {
    st.timer = null;
    if (!st.delivered) self._reset(st, STREAM_RESET.DELIVERY_TIMEOUT, true);
    self._forget(st);
  }, limit);
};


// ═══════════════════════════════════════════════════════════════════
//  TrackWriter — the publisher's side of one subscription
// ═══════════════════════════════════════════════════════════════════
//
// Handed to on('subscribe') — it is the request too: accept() / reject()
// it — or returned by session.publish().
//
// Events:
//   'ok'      ()        PUBLISH accepted (session.publish only)
//   'error'   (err)     PUBLISH rejected, or the subscription failed
//   'update'  (u)       subscriber sent REQUEST_UPDATE (already applied);
//                       set u.expires to grant an extension (EXPIRES in the OK)
//   'newGroup' (value)  a subscriber asked for a new group (the track
//                       declared DYNAMIC_GROUPS; requests already met are
//                       left out) — TrackPublisher's onNewGroup
//   'cancel'  (code)    subscriber cancelled (also before the answer);
//                       nothing more will be sent
//   'drain'   ()        bufferedAmount went back to 0
//   'close'   ()        all state for it is gone
//
// Delivery:
//   'subgroup' — one stream per (group, subgroup). A write to a newer
//                group FINs the streams of older groups, so a caller that
//                writes group after group never manages streams by hand.
//   'datagram' — one datagram per object (keep objects small).
//
// Flow: objects queue inside the session while the transport is blocked
// (bufferedAmount counts them). Live media sets objectDeliveryTimeout and
// lets expired objects drop; bulk data watches bufferedAmount / 'drain'.

function TrackWriter(session, st, namespace, name, isPublish) {
  this._ee = new EventEmitter();
  this._session = session;
  this._stream = st;
  this.namespace = namespace;
  this.name = name;
  this._isPublish = isPublish;
  this._alias = null;
  this._requestId = null;
  this._forward = true;
  this._established = false;
  this._closed = false;
  this._closing = null;              // { statusCode, reason } while waiting for queues
  this._delivery = 'subgroup';

  // Priorities (§ Priorities)
  this._publisherPriority = DEFAULT_PRIORITY;
  this._subscriberPriority = DEFAULT_PRIORITY;
  this._publisherGroupOrder = undefined;   // DEFAULT_PUBLISHER_GROUP_ORDER
  this._subscriberGroupOrder = undefined;  // GROUP_ORDER from SUBSCRIBE (fixed)

  // Delivery timeouts in ms, 0 = none (§ Delivery Timeouts)
  this._pubObjectTimeout = 0;
  this._pubSubgroupTimeout = 0;
  this._subObjectTimeout = 0;
  this._subSubgroupTimeout = 0;

  this._subgroups = new Map();       // 'group:subgroup' → { st, header, prev, group, rank }
  this._ended = new Map();           // 'group:subgroup' → group: subgroups over (see _isEnded)
  this._endedBelow = null;           // every group below is over (endGroupsOnNewer)
  this._endedGroups = new Set();     // groups ended by endGroup()
  this._endGroupsOnNewer = true;
  this._trackEnded = false;          // END_OF_TRACK written
  this._groupRanks = new Map();      // groupId → rank, for groups with open streams
  this._nextRank = 1;                // rank 0 is the fill's (see _fillOrder)
  this._newestGroup = null;
  this._queued = new Set();          // data streams with a non-empty queue
  this._fills = new Set();           // FetchWriters of fills not yet finished
  // § Combining Filters: Pass = Forward AND Location Filter AND Range Filters
  this._filter = null;               // the subscription's Location filter (as sent)
  this._range = null;                // ... resolved against Largest Object
  this._rangeFilters = [];
  this._largest = null;              // largest Location written (or told, at accept)
  this._buffered = 0;
  this.streamCount = 0;
  this._answered = isPublish;        // a SUBSCRIBE from the peer waits for accept()/reject()
  this._ownUpdates = [];             // callbacks of our REQUEST_UPDATEs of a PUBLISH
  this._heldUpdates = isPublish ? null : [];
  this._fillTaken = false;
}

TrackWriter.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
TrackWriter.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };

Object.defineProperty(TrackWriter.prototype, 'alias', { get: function () { return this._alias; } });
/** false while the subscriber has paused the subscription (FORWARD 0). */
Object.defineProperty(TrackWriter.prototype, 'forward', { get: function () { return this._forward; } });
/** Bytes of objects waiting inside the session for a blocked stream. */
Object.defineProperty(TrackWriter.prototype, 'bufferedAmount', { get: function () { return this._buffered; } });

// ── Answering a SUBSCRIBE (the TrackWriter is the request) ─────────

/**
 * SUBSCRIBE_OK. Returns this writer.
 *   o.properties  Track Properties [{type, value}]
 *   o.largest     { group, object } — LARGEST_OBJECT, when known
 *   o.expires     ms — EXPIRES
 *   o.delivery    'subgroup' (default) | 'datagram'
 *   o.priority    default publisher priority for this track
 *   o.groupOrder, o.objectDeliveryTimeout, o.subgroupDeliveryTimeout
 *                 see _configure
 * Throws once answered, or when the subscriber already cancelled
 * (listen for 'cancel', or check `closed`, before answering late).
 */
TrackWriter.prototype.accept = function (o) {
  this._checkAnswer('accept');
  var s = this._session;
  this._answered = true;
  o = o || {};
  this._configure(o);
  this._alias = s._nextAlias++;
  this._noteLargest(o.largest);
  this._resolveRange();
  var params = [];
  if (o.expires !== undefined) params.push({ type: PARAM.EXPIRES, value: o.expires });
  if (o.largest) params.push({ type: PARAM.LARGEST_OBJECT, value: o.largest });
  var props = this._trackProperties(o.properties);
  var notUnderstood = s._unknownMandatory(props, false);
  if (notUnderstood !== null) {
    // § Mandatory to Understand Track Properties: the subscriber cannot
    // process this track — refuse instead (SHOULD).
    this._answered = false;
    this.reject(REQUEST_ERROR.UNSUPPORTED_EXTENSION, 'the peer does not support track property 0x' + notUnderstood.toString(16));
    return this;
  }
  this._dynamicGroups = hasDynamicGroups(props);
  // § INCLUDE PROPERTIES 0: the field stays, empty.
  s._send(this._stream, buildMessage({ type: MSG.SUBSCRIBE_OK, trackAlias: this._alias,
    params: params, properties: this.includeProperties === 0 ? [] : props }), false);
  this._established = true;
  // REQUEST_UPDATEs that arrived before the answer, in order.
  var held = this._heldUpdates || [];
  this._heldUpdates = null;
  for (var i = 0; i < held.length && !this._closed; i++) this._onUpdate(held[i]);
  return this;
};

/** REQUEST_ERROR (default DOES_NOT_EXIST). */
TrackWriter.prototype.reject = function (code, reason, o) {
  this._checkAnswer('reject');
  var m = this._session._errorMessage(code === undefined ? REQUEST_ERROR.DOES_NOT_EXIST : code, reason, o, 'track', 'TrackWriter.reject()');
  this._answered = true;
  this._closed = true;
  this._heldUpdates = null;
  this._session._send(this._stream, buildMessage(m), true);
  this._session._forget(this._stream);
  this._ee.emit('close');
};

TrackWriter.prototype._checkAnswer = function (what) {
  if (this._isPublish) throw new Error('TrackWriter.' + what + '(): only for a SUBSCRIBE from the peer');
  if (this._answered) throw new Error('TrackWriter.' + what + '(): the subscribe was already answered');
  if (this._closed) throw new Error('TrackWriter.' + what + '(): the subscribe is over (cancelled by the subscriber, or the session closed)');
};

/** true once the subscription is over (or was cancelled before the answer). */
Object.defineProperty(TrackWriter.prototype, 'closed', { get: function () { return this._closed; } });

/**
 * The fill fetch stream, after accept() — or of a PUBLISH answering a
 * SUBSCRIBE_TRACKS that asked for a fill — when `this.fill` asked for one:
 * a FetchWriter to write the objects of the fill range into (in group
 * order, then Object ID). null when there is nothing to open: no fill
 * requested, or the subscription is paused (§ Opening and Closing Fill
 * Fetch Streams). Not calling it at all = an empty fill range.
 */
TrackWriter.prototype.openFill = function () {
  if (!this._established) throw new Error('TrackWriter.openFill(): comes after accept()');
  if (this._fillTaken) throw new Error('TrackWriter.openFill(): already called');
  this._fillTaken = true;
  if (!this.fill || !this._forward || this._closed || this._closing) return null;
  return this._openFill(this.fill, this._requestId);
};

/**
 * Publisher-side options (accept() / session.publish()):
 *   delivery                 'subgroup' | 'datagram'
 *   priority                 default publisher priority 0..255 (128)
 *   groupOrder               GROUP_ORDER.ASCENDING | DESCENDING — preference
 *   objectDeliveryTimeout    ms, 0 = none
 *   subgroupDeliveryTimeout  ms, 0 = none
 *   endGroupsOnNewer         default true: writing a newer group ends (FINs)
 *                            the older ones. false: groups stay open until
 *                            endGroup() / close() — several at once
 */
TrackWriter.prototype._configure = function (o) {
  if (o.delivery !== undefined && o.delivery !== 'subgroup' && o.delivery !== 'datagram') {
    throw new TypeError("TrackWriter: delivery must be 'subgroup' or 'datagram'");
  }
  if (o.groupOrder !== undefined && o.groupOrder !== GROUP_ORDER.ASCENDING && o.groupOrder !== GROUP_ORDER.DESCENDING) {
    throw new TypeError('TrackWriter: groupOrder must be GROUP_ORDER.ASCENDING or DESCENDING');
  }
  if (o.delivery) this._delivery = o.delivery;
  if (o.priority !== undefined) this._publisherPriority = o.priority;
  if (o.groupOrder !== undefined) this._publisherGroupOrder = o.groupOrder;
  if (o.maxBufferedBytes !== undefined) this._maxBuffered = o.maxBufferedBytes;
  if (o.objectDeliveryTimeout) this._pubObjectTimeout = o.objectDeliveryTimeout;
  if (o.subgroupDeliveryTimeout) this._pubSubgroupTimeout = o.subgroupDeliveryTimeout;
  if (o.endGroupsOnNewer === false) this._endGroupsOnNewer = false;
};

// The publisher's own settings travel as Track Properties.
TrackWriter.prototype._trackProperties = function (appProps) {
  // What the writer's options say goes in; the application's property of
  // the same type would only contradict it (the options are what it does).
  var mine = {};
  if (this._pubObjectTimeout) mine[PROPERTY.OBJECT_DELIVERY_TIMEOUT] = true;
  if (this._pubSubgroupTimeout) mine[PROPERTY.SUBGROUP_DELIVERY_TIMEOUT] = true;
  if (this._publisherPriority !== DEFAULT_PRIORITY) mine[PROPERTY.DEFAULT_PUBLISHER_PRIORITY] = true;
  if (this._publisherGroupOrder !== undefined) mine[PROPERTY.DEFAULT_PUBLISHER_GROUP_ORDER] = true;
  var p = (appProps || []).filter(function (x) { return !mine[Number(x.type)]; });
  if (this._pubObjectTimeout) p.push({ type: PROPERTY.OBJECT_DELIVERY_TIMEOUT, value: this._pubObjectTimeout });
  if (this._pubSubgroupTimeout) p.push({ type: PROPERTY.SUBGROUP_DELIVERY_TIMEOUT, value: this._pubSubgroupTimeout });
  if (this._publisherPriority !== DEFAULT_PRIORITY) p.push({ type: PROPERTY.DEFAULT_PUBLISHER_PRIORITY, value: this._publisherPriority });
  if (this._publisherGroupOrder !== undefined) p.push({ type: PROPERTY.DEFAULT_PUBLISHER_GROUP_ORDER, value: this._publisherGroupOrder });
  return p;
};

// Subscriber settings from SUBSCRIBE / REQUEST_UPDATE (friendly view).
TrackWriter.prototype._applySubscriber = function (info, initial) {
  var reprioritize = false;
  if (info.forward !== undefined) {
    // § Closing Subgroup Streams: pausing leaves objects out, so the open
    // subgroup streams are reset, not FINed later as if complete.
    if (!initial && this._forward && !info.forward) this._resetSubgroups(STREAM_RESET.CANCELLED);
    this._forward = info.forward;
  }
  if (info.priority !== undefined && info.priority !== this._subscriberPriority) {
    this._subscriberPriority = info.priority;
    reprioritize = !initial;
  }
  // § Priorities: the group order of a subscription cannot be changed.
  if (initial && info.groupOrder !== undefined) this._subscriberGroupOrder = info.groupOrder;
  if (info.objectDeliveryTimeout !== undefined) this._subObjectTimeout = info.objectDeliveryTimeout;
  if (info.subgroupDeliveryTimeout !== undefined) this._subSubgroupTimeout = info.subgroupDeliveryTimeout;
  if (reprioritize) this._reprioritize();
};

TrackWriter.prototype._ascending = function () {
  var order = this._subscriberGroupOrder !== undefined ? this._subscriberGroupOrder : this._publisherGroupOrder;
  return order !== GROUP_ORDER.DESCENDING;
};

TrackWriter.prototype._noteLargest = function (l) {
  if (!l) return;
  var g = Number(l.group), o = Number(l.object);
  if (!this._largest || g > this._largest.group || (g === this._largest.group && o > this._largest.object)) {
    this._largest = { group: g, object: o };
  }
};

// The Location filter is relative to Largest Object when it is resolved:
// at accept, and again when REQUEST_UPDATE changes it.
TrackWriter.prototype._resolveRange = function () {
  this._range = this._filter ? resolveLocationFilter(this._filter, this._largest, false) : null;
};

TrackWriter.prototype._passes = function (obj) {
  if (this._range && !inLocationRange(this._range, Number(obj.groupId), Number(obj.objectId))) return false;
  if (!this._rangeFilters.length) return true;
  var sg = this._delivery === 'datagram' ? null : (obj.subgroupId || 0);
  return rangeFiltersPass(this._rangeFilters, { subgroupId: sg, objectId: obj.objectId, priority: obj.priority,
                                                properties: obj.properties }, this._publisherPriority);
};

// § Delivery Timeouts: the publisher's value is the subgroup's first
// object's property when it has one (kept on the stream), else the
// track's; the smaller of it and the subscriber's non-zero value applies.
TrackWriter.prototype._objectTimeout = function (st) {
  var pub = st && st.pubObjectTimeout !== undefined ? st.pubObjectTimeout : this._pubObjectTimeout;
  return minTimeout(pub, this._subObjectTimeout);
};
TrackWriter.prototype._subgroupTimeout = function (st) {
  var pub = st && st.pubSubgroupTimeout !== undefined ? st.pubSubgroupTimeout : this._pubSubgroupTimeout;
  return minTimeout(pub, this._subSubgroupTimeout);
};

// The Object Property overrides on a subgroup's first object (or a datagram).
function timeoutOverrides(target, props) {
  var o = getProperty(props, PROPERTY.OBJECT_DELIVERY_TIMEOUT);
  var g = getProperty(props, PROPERTY.SUBGROUP_DELIVERY_TIMEOUT);
  if (o !== undefined) target.pubObjectTimeout = Number(o);
  if (g !== undefined) target.pubSubgroupTimeout = Number(g);
  return target;
}

TrackWriter.prototype._orderFor = function (sg) {
  var pub = sg.header.publisherPriority !== undefined ? sg.header.publisherPriority : this._publisherPriority;
  return dataSendOrder(this._subscriberPriority, pub, this._ascending(), sg.rank, sg.header.subgroupId);
};

// § Priorities: a changed subscriber priority applies, best effort, to
// what has not been sent yet — i.e. to the streams still open.
TrackWriter.prototype._reprioritize = function () {
  var self = this;
  var ee = this._session._ee;
  this._subgroups.forEach(function (sg) { sg.st.sendOrder = self._orderFor(sg); ee.emit('stream_priority', sg.st.sid, sg.st.sendOrder); });
  // The fill follows, unless it set a priority of its own; so does the
  // request stream (§ Priorities: "by Subscriber Priority if specified").
  this._fills.forEach(function (fw) {
    if (fw._done || fw._fillPriority !== undefined) return;
    fw._st.sendOrder = self._fillOrder(fw._fillDescending, undefined);
    ee.emit('stream_priority', fw._st.sid, fw._st.sendOrder);
  });
  if (this._stream) this._session._requestOrder(this._stream, this._subscriberPriority);
};

TrackWriter.prototype._rankOf = function (groupId) {
  var r = this._groupRanks.get(groupId);
  if (r === undefined) { r = this._nextRank++; this._groupRanks.set(groupId, r); }
  return r;
};

/**
 * Send one object.
 *   obj: { groupId, objectId, subgroupId=0, payload, properties, status, priority }
 * Returns false when it will not be sent (paused, closed, or that
 * subgroup was stopped / timed out). True means sent or queued. The
 * payload is handed over as-is — do not modify it afterwards.
 */
TrackWriter.prototype.write = function (obj) {
  return this._write(obj, false);
};

/**
 * Send an object in parts (§ Objects: "begin sending incomplete objects
 * when available"). meta: what write() takes, with `length` (the payload's
 * size, which the object header carries) instead of `payload`. Returns an
 * ObjectSink — write(bytes), end(), abort(code) — or null when this
 * writer does not send the object (paused, filtered out, its group or the
 * track over). Datagrams are one packet: not in parts. Until end(), the
 * subgroup takes no other object.
 */
TrackWriter.prototype.writeStart = function (meta) {
  if (!meta || !(meta.length > 0)) throw new TypeError('TrackWriter.writeStart(): length (> 0) required');
  if (meta.payload) throw new TypeError('TrackWriter.writeStart(): the payload follows with write(), not in meta');
  return this._write(meta, true);
};

// 'fit' when the binding has not said what its transport carries: what a
// QUIC DATAGRAM frame holds in the smallest packet every path allows (1200
// bytes, RFC 9000 § 14), less packet and WebTransport framing.
var FIT_DATAGRAM_SIZE = 1100;

// The OBJECT_DATAGRAM this object would be on this writer.
TrackWriter.prototype._datagramBytes = function (obj, groupId) {
  var dp = obj.priority !== undefined ? obj.priority : this._publisherPriority;
  var status = obj.status === undefined ? OBJECT_STATUS.NORMAL : obj.status;
  return buildDatagram({
    trackAlias: this._alias, groupId: groupId, objectId: obj.objectId,
    publisherPriority: dp === DEFAULT_PRIORITY ? undefined : dp, properties: obj.properties,
    status: status === OBJECT_STATUS.NORMAL ? undefined : status,
    endOfGroup: obj.endOfGroup, payload: obj.payload,
  });
};

TrackWriter.prototype._write = function (obj, partial) {
  var s = this._session;
  if (!this._answered && !this._closed) throw new Error('TrackWriter.write(): accept() first');
  if (this._closed || this._closing || s._closed || !this._established) return false;
  var groupId = obj.groupId;
  // § Objects: the Delivery Mode is the object's — obj.datagram, else the
  // writer's default (accept({ delivery })). 'fit': a datagram if it fits
  // in one on this transport, else the subgroup's stream — the original
  // publisher's choice to make, object by object; true insists (a relay
  // passing an object on in the mode it came), and throws if it cannot.
  var fit = obj.datagram === 'fit';
  var asDatagram = obj.datagram !== undefined ? !!obj.datagram : this._delivery === 'datagram';
  var dg = null;
  if (fit) {
    if (partial) asDatagram = false;
    else {
      dg = this._datagramBytes(obj, groupId);
      if (dg.length > (s._maxDatagramSize || FIT_DATAGRAM_SIZE)) { asDatagram = false; dg = null; }
    }
  }
  var subgroupId = obj.subgroupId || 0;
  var key = asDatagram ? groupId + ':d' : groupId + ':' + subgroupId;
  var bad = propertyListProblem(obj.properties);
  if (bad) throw new Error('TrackWriter.write(): ' + bad);
  if (!this._forward) {
    // § Closing Subgroup Streams: an object left out while paused makes
    // its subgroup incomplete — it may not be FINed or reopened later.
    if (!asDatagram) this._markEnded(key);
    return partial ? null : false;
  }
  if (this._trackEnded || this._isEnded(groupId, key)) return partial ? null : false;
  var open = this._subgroups.get(key);
  if (open && open.partial) throw new Error('TrackWriter.write(): subgroup ' + key + ' is in the middle of an object sent in parts');
  var status = obj.status === undefined ? OBJECT_STATUS.NORMAL : obj.status;
  this._noteLargest({ group: groupId, object: obj.objectId });
  // An object outside the subscriber's own filters is not sent — and not
  // a refusal: the subscriber asked for exactly that (returns true).
  if (!this._passes(obj)) return partial ? null : true;

  // A newer group closes the streams of the older ones (unless the
  // application keeps several groups open: endGroupsOnNewer false).
  if (this._newestGroup === null || groupId > this._newestGroup) {
    if (this._newestGroup !== null && this._endGroupsOnNewer) this._finGroupsBefore(groupId);
    this._newestGroup = groupId;
  }

  if (asDatagram && partial) throw new Error('TrackWriter.writeStart(): a datagram cannot be sent in parts');
  if (asDatagram) {
    // § Delivery Timeouts: for a datagram both timeouts bound how long it
    // may wait; the binding passes that on (WebTransport outgoingMaxAge).
    var dt = timeoutOverrides({}, obj.properties);
    var maxAge = minTimeout(this._objectTimeout(dt), this._subgroupTimeout(dt));
    if (!dg) dg = this._datagramBytes(obj, groupId);
    // A datagram is one packet: an object that does not fit cannot go so.
    if (s._maxDatagramSize && dg.length > s._maxDatagramSize) {
      throw new Error('TrackWriter.write(): a datagram of ' + dg.length + ' bytes, over the ' + s._maxDatagramSize + ' the transport allows');
    }
    s._ee.emit('datagram', dg, maxAge || 0);
    this._afterStatus(status, groupId);
    return true;
  }

  var sg = this._subgroups.get(key);
  if (!sg) {
    // Publisher priority in the header only when it differs from the
    // track default (DEFAULT_PRIORITY flag otherwise).
    var pp = obj.priority !== undefined && obj.priority !== this._publisherPriority ? obj.priority : undefined;
    var header = { trackAlias: this._alias, groupId: groupId, subgroupId: subgroupId,
                   subgroupIdMode: subgroupId === 0 ? SUBGROUP_ID_MODE.ZERO : SUBGROUP_ID_MODE.PRESENT,
                   publisherPriority: pp, hasProperties: true,
                   // § Subgroup Header: END_OF_GROUP — this subgroup will hold the
                   // group's last object (the writer cannot know; obj.lastSubgroup says).
                   endOfGroup: !!obj.lastSubgroup,
                   // § Subgroups: FIRST_OBJECT only when this stream starts with the
                   // first object ever published in the subgroup — obj.first says so
                   // (TrackPublisher sets it); object 0 of a group always is.
                   firstObject: obj.first !== undefined ? !!obj.first : Number(obj.objectId) === 0 };
    sg = { st: null, header: header, prev: null, group: groupId, rank: this._rankOf(groupId) };
    var st = s._openLocal('uni', 'subgroup', this._orderFor(sg));
    st.writer = this;
    st.key = key;
    timeoutOverrides(st, obj.properties);
    sg.st = st;
    this._subgroups.set(key, sg);
    this.streamCount++;
    var hb = buildSubgroupHeader(header);
    st.headerLen = hb.length;
    s._dataWrite(st, [hb], null);
  }

  if (partial) {
    var at = now();
    s._dataWrite(sg.st, [buildSubgroupObjectHeader(sg.header, sg.prev, { objectId: obj.objectId,
      properties: obj.properties, payloadLength: obj.length })], at);
    sg.prev = obj.objectId;
    var self = this;
    sg.partial = new ObjectSink(obj.length, at, {
      data: function (bytes, t) { s._dataWrite(sg.st, [bytes], t); },
      end: function () { sg.partial = null; },
      abort: function (code) {
        sg.partial = null;
        if (self._subgroups.get(key) !== sg) return;
        s._reset(sg.st, code === undefined ? STREAM_RESET.CANCELLED : code);
        self._dropSubgroup(key, sg);
      },
    });
    return sg.partial;
  }
  var oh = buildSubgroupObjectHeader(sg.header, sg.prev, obj);
  s._dataWrite(sg.st, obj.payload && obj.payload.length ? [oh, obj.payload] : [oh], now());
  sg.prev = obj.objectId;
  this._afterStatus(status, groupId);
  return true;
};

// A subgroup's stream ends: FIN — unless an object sent in parts is not
// complete, which a FIN would claim; then reset (§ Closing Subgroup Streams).
TrackWriter.prototype._endSubgroup = function (key, sg) {
  if (sg.partial) {
    var sink = sg.partial;
    sg.partial = null;
    sink._dead = true;
    this._session._reset(sg.st, STREAM_RESET.CANCELLED);
  } else {
    this._session._dataFin(sg.st);
  }
  this._dropSubgroup(key, sg);
};

/**
 * The rest of an object sent in parts (writeStart()): write(bytes) until
 * `length` bytes, then end(). abort(code) gives up — the stream is reset,
 * since a stream cannot end in the middle of an object. write() returns
 * false once the object can no longer go (the stream ended meanwhile).
 */
function ObjectSink(length, at, ops) {
  this.length = length;
  this.written = 0;
  this._at = at;
  this._ops = ops;
  this._done = false;
  this._dead = false;
}
ObjectSink.prototype.write = function (bytes) {
  if (this._done) throw new Error('ObjectSink.write(): ended');
  if (this._dead) return false;
  if (this.written + bytes.length > this.length) throw new Error('ObjectSink.write(): more than the ' + this.length + ' bytes announced');
  this.written += bytes.length;
  if (bytes.length) this._ops.data(bytes, this._at);
  return true;
};
ObjectSink.prototype.end = function () {
  if (this._done) return;
  if (!this._dead && this.written !== this.length) throw new Error('ObjectSink.end(): ' + this.written + ' of ' + this.length + ' bytes written');
  this._done = true;
  if (!this._dead) this._ops.end();
};
ObjectSink.prototype.abort = function (code) {
  if (this._done) return;
  this._done = true;
  if (!this._dead) this._ops.abort(code);
};

// § Object Status: after END_OF_GROUP nothing more of that group; after
// END_OF_TRACK nothing more at all.
TrackWriter.prototype._afterStatus = function (status, groupId) {
  if (status === OBJECT_STATUS.END_OF_GROUP) {
    this._endedGroups.add(Number(groupId));
    if (this._endedGroups.size > ENDED_GROUPS_KEPT) this._endedGroups.delete(this._endedGroups.values().next().value);
  } else if (status === OBJECT_STATUS.END_OF_TRACK) {
    this._trackEnded = true;
  }
};

/** FIN every open stream of this group (after whatever is still queued); the group is over. */
TrackWriter.prototype.endGroup = function (groupId) {
  var self = this;
  this._subgroups.forEach(function (sg, key) {
    if (sg.group === groupId) self._endSubgroup(key, sg);
  });
  this._endedGroups.add(Number(groupId));
  if (this._endedGroups.size > ENDED_GROUPS_KEPT) this._endedGroups.delete(this._endedGroups.values().next().value);
};

TrackWriter.prototype._finGroupsBefore = function (groupId) {
  var self = this;
  this._subgroups.forEach(function (sg, key) {
    if (sg.group < groupId) self._endSubgroup(key, sg);
  });
  // Everything below is over: one number instead of a key per subgroup.
  this._endedBelow = groupId;
  this._ended.forEach(function (g, key) { if (g < groupId) self._ended.delete(key); });
};

// § Subgroups: "Objects from the same Subgroup MUST NOT be sent on
// different streams" — once a subgroup's stream is closed (FIN, reset,
// paused, timed out, STOP_SENDING) the subgroup is over for this
// subscription; later writes to it are refused (false).
TrackWriter.prototype._isEnded = function (groupId, key) {
  var g = Number(groupId);
  return (this._endedBelow !== null && g < this._endedBelow) || this._endedGroups.has(g) || this._ended.has(key);
};

TrackWriter.prototype._markEnded = function (key) {
  if (this._ended.has(key)) return;
  this._ended.set(key, Number(key.split(':')[0]));
};

// Reset open subgroup streams (all, or those `which` picks): they will
// not carry every object of their subgroup.
TrackWriter.prototype._resetSubgroups = function (code, which) {
  var self = this, s = this._session;
  this._subgroups.forEach(function (sg, key) {
    if (which && !which(sg)) return;
    s._reset(sg.st, code);
    self._dropSubgroup(key, sg);
  });
};

TrackWriter.prototype._dropSubgroup = function (key, sg) {
  if (sg.partial) { sg.partial._dead = true; sg.partial = null; }   // the object will not complete
  this._markEnded(key);
  this._subgroups.delete(key);
  var stillOpen = false;
  this._subgroups.forEach(function (o) { if (o.group === sg.group) stillOpen = true; });
  if (!stillOpen) this._groupRanks.delete(sg.group);
  this._session._forget(sg.st);
};

TrackWriter.prototype._buffer = function (n) {
  this._buffered += n;
  // § Delivery Timeouts: a subscriber that cannot keep up (maxBufferedBytes
  // of this subscription queued) ends with TOO_FAR_BEHIND.
  if (this._maxBuffered && this._buffered > this._maxBuffered && !this._tooFar) {
    var self = this;
    this._tooFar = true;
    later(function () { if (!self._closed && !self._closing) self.close(PUBLISH_DONE.TOO_FAR_BEHIND, 'subscriber too far behind'); });
  }
};

TrackWriter.prototype._unbuffer = function (n) {
  if (!n) return;
  this._buffered -= n;
  if (this._buffered === 0) this._ee.emit('drain');
};

// A stream's queue emptied (sent, expired or reset).
TrackWriter.prototype._streamFlushed = function (st) {
  this._queued.delete(st);
  if (this._closing && this._queued.size === 0 && this._fills.size === 0) this._sendDone();
};

// OBJECT_DELIVERY_TIMEOUT hit on this stream: never reopen that subgroup.
TrackWriter.prototype._expired = function (st) {
  this._markEnded(st.key);
  var sg = this._subgroups.get(st.key);
  if (sg && sg.st === st) this._dropSubgroup(st.key, sg);
};

/**
 * End the subscription. Data streams are FINed (after their queues), and
 * PUBLISH_DONE goes out only once every one of them is closed — the
 * draft forbids PUBLISH_DONE before that (§ PUBLISH_DONE).
 */
TrackWriter.prototype.close = function (statusCode, reason) {
  if (this._closed || this._closing) return;
  if (!this._answered) return this.reject(REQUEST_ERROR.INTERNAL_ERROR, reason);
  var s = this._session;
  var self = this;
  var code = statusCode === undefined ? PUBLISH_DONE.TRACK_ENDED : statusCode;
  // § Closing Subgroup Streams: the track ended → its open subgroups are
  // complete (FIN); any other end is early → reset.
  if (code === PUBLISH_DONE.TRACK_ENDED) {
    this._subgroups.forEach(function (sg, key) { self._endSubgroup(key, sg); });
  } else if (code === PUBLISH_DONE.TOO_FAR_BEHIND) {
    // What is queued is the problem: none of it goes.
    this._resetSubgroups(STREAM_RESET.TOO_FAR_BEHIND);
    this._queued.forEach(function (st) { s._reset(st, STREAM_RESET.TOO_FAR_BEHIND); });
  } else {
    this._resetSubgroups(STREAM_RESET.CANCELLED);
  }
  this._closing = { statusCode: code, reason: reason || '' };
  // A fill the application finished (close()) goes out whole; one still
  // being written is cut short — reset, since a FIN would say it is
  // complete (§ Opening and Closing Fill Fetch Streams). PUBLISH_DONE
  // waits for both.
  this._fills.forEach(function (f) { if (!f._finished) f._abort(STREAM_RESET.CANCELLED); });
  if (this._closing && this._queued.size === 0 && this._fills.size === 0) this._sendDone();
};

// § Fill Semantics: one fetch stream carrying the fill range, named by the
// SUBSCRIBE's Request ID, counted in PUBLISH_DONE's Stream Count. Its
// scheduling inherits the subscription's priorities (and the fill's own
// SUBSCRIBER_PRIORITY / GROUP_ORDER when it set them); as the oldest data
// of the subscription it ranks like the first group.
TrackWriter.prototype._openFill = function (fill, requestId) {
  var self = this;
  var order = fill.groupOrder !== undefined ? fill.groupOrder
    : (this._subscriberGroupOrder !== undefined ? this._subscriberGroupOrder : this._publisherGroupOrder);
  var descending = order === GROUP_ORDER.DESCENDING;
  var fw = new FetchWriter(this._session, requestId, {
    descending: descending,
    rangeFilters: fill.rangeFilters,
    sendOrder: this._fillOrder(descending, fill.ownPriority === false ? undefined : fill.priority),
    datagram: this._delivery === 'datagram',
    priority: this._publisherPriority,
    onDone: function () {
      self._fills.delete(fw);
      if (self._closing && self._queued.size === 0 && self._fills.size === 0) self._sendDone();
    },
  });
  fw._fillDescending = descending;
  fw._fillPriority = fill.ownPriority === false ? undefined : fill.priority;   // its own SUBSCRIBER_PRIORITY, if FILL_PARAMETERS had one
  this._fills.add(fw);
  this.streamCount++;
  return fw;
};

// § Scheduling Algorithm, rules 3 and 4, for the fill's one stream: with
// the subscription's group order, ascending, its (older) objects go first —
// above every group of the subscription (rank 0, the groups count from 1);
// with another order "the subscription-delivered object is scheduled
// first" — below them all. (Descending, a group both carry would want the
// fill first; one stream cannot be ranked by part.)
TrackWriter.prototype._fillOrder = function (descending, ownPriority) {
  var subPri = ownPriority !== undefined ? ownPriority : this._subscriberPriority;
  if (!descending && this._ascending()) return dataSendOrder(subPri, this._publisherPriority, true, 0, 0);
  return dataSendOrder(subPri, this._publisherPriority, false, 0, 0);   // rank 0 is below every group
};

TrackWriter.prototype._sendDone = function () {
  var s = this._session;
  var c = this._closing;
  this._closing = null;
  this._closed = true;
  if (this._established) {
    s._send(this._stream, buildMessage({ type: MSG.PUBLISH_DONE,
      statusCode: c.statusCode, streamCount: this.streamCount, reason: c.reason }), true);
  } else {
    s._fin(this._stream);
  }
  s._forget(this._stream);
  this._ee.emit('close');
};

/**
 * PUBLISH only: update it (REQUEST_UPDATE from the publisher) —
 * objectDeliveryTimeout, subgroupDeliveryTimeout, params. cb(err).
 */
TrackWriter.prototype.update = function (o, cb) {
  if (!this._isPublish) throw new Error('TrackWriter.update(): only for a PUBLISH (a subscriber updates its own subscription)');
  o = o || {};
  if (this._closed || this._closing) { if (cb) later(cb, new Error('TrackWriter.update(): the publication is over')); return this; }
  var params = [];
  if (o.objectDeliveryTimeout !== undefined) { this._pubObjectTimeout = o.objectDeliveryTimeout; params.push({ type: PARAM.OBJECT_DELIVERY_TIMEOUT, value: o.objectDeliveryTimeout }); }
  if (o.subgroupDeliveryTimeout !== undefined) { this._pubSubgroupTimeout = o.subgroupDeliveryTimeout; params.push({ type: PARAM.SUBGROUP_DELIVERY_TIMEOUT, value: o.subgroupDeliveryTimeout }); }
  if (o.params) params = params.concat(o.params);
  var s = this._session;
  this._ownUpdates.push(cb || function () {});
  s._sendRequest(this._stream, { type: MSG.REQUEST_UPDATE, requestId: s._allocRequestId(), params: params }, o.auth);
  return this;
};

/** Tell the subscriber about a state change (PUBLISH_STATE_NOTIFY). */
TrackWriter.prototype.notify = function (o) {
  if (this._closed) return;
  var params = [];
  if (o.forward !== undefined) params.push({ type: PARAM.FORWARD, value: o.forward ? 1 : 0 });
  // § PUBLISH_STATE_NOTIFY: LARGEST_OBJECT "MUST" be in it, if known.
  var largest = o.largest || this._largest;
  if (largest) params.push({ type: PARAM.LARGEST_OBJECT, value: largest });
  if (o.params) params = params.concat(o.params);
  this._session._send(this._stream, buildMessage({ type: MSG.PUBLISH_STATE_NOTIFY, params: params }), false);
};

TrackWriter.prototype._onMessage = function (m) {
  var s = this._session;
  switch (m.type) {
    case MSG.REQUEST_OK:
      if (!this._isPublish) break;
      if (this._accepted) {
        // The answer to our own REQUEST_UPDATE of the PUBLISH.
        var pu = this._ownUpdates.shift();
        if (!pu) break;
        checkParams(m.params, PARAMS_FOR.ok.update, 'REQUEST_UPDATE OK');
        checkNoProperties(m, 'REQUEST_UPDATE OK');
        noteExpires(this, m.params);
        pu(null);
        return;
      }
      checkParams(m.params, PARAMS_FOR.ok.publish, 'PUBLISH_OK');
      checkNoProperties(m, 'PUBLISH_OK');
      this._accepted = true;
      noteExpires(this, m.params);
      this._ee.emit('ok', m.params);
      return;
    case MSG.REQUEST_ERROR:
      if (!this._isPublish) break;
      if (this._accepted) {
        var pe = this._ownUpdates.shift();
        if (!pe) break;
        pe(s._requestFailed(m, null, 'update'));
        return;
      }
      this._abort(STREAM_RESET.CANCELLED);
      this._ee.emit('error', s._requestFailed(m, this, 'track'));
      return;
    case MSG.REQUEST_UPDATE:
      s._checkPeerRequestId(m.requestId);
      // Before our answer the update waits: SUBSCRIBE_OK must be the
      // first message on the stream, and the application decides first.
      if (this._heldUpdates) { this._session._holdUpdate(this._heldUpdates, m); return; }
      this._onUpdate(m);
      return;
  }
  throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' is not valid here');
};

// REQUEST_UPDATE from the subscriber (§ Updating Subscriptions), applied
// here; the application hears it as 'update'(u): u.forward, u.priority,
// u.filter, u.rangeFilters … and u.fill / u.openFill() when it asked for
// a fill (a FetchWriter, as openFill() at subscribe time).
TrackWriter.prototype._onUpdate = function (m) {
  var s = this._session;
  var self = this;
  checkParams(m.params, PARAMS_FOR.update.subscription, 'REQUEST_UPDATE of a subscription');
  var info = describeParams(m.params, { requestId: m.requestId, auth: m.auth, params: m.params });
  var filters = updateRangeFilters(this._rangeFilters, m.params);
  var fp = getParam(m.params, PARAM.FILL_PARAMETERS);
  var fill = fp !== undefined ? describeFill(fp, {
    filter: info.filter !== undefined ? info.filter : this._filter,
    priority: info.priority !== undefined ? info.priority : this._subscriberPriority,
    groupOrder: this._subscriberGroupOrder, rangeFilters: filters,
  }) : null;
  var bad = checkRangeFilters(filters, s._maxFilterRanges, OBJECT_RANGE_FILTERS) ||
            (fill ? checkRangeFilters(fill.rangeFilters, s._maxFilterRanges, OBJECT_RANGE_FILTERS) : null);
  if (bad || m.authError) {
    // § Updating Subscriptions: a failed update also ends the
    // subscription, with PUBLISH_DONE UPDATE_FAILED.
    if (!bad) bad = m.authError.reason;
    s._send(this._stream, buildMessage({ type: MSG.REQUEST_ERROR,
      errorCode: m.authError ? m.authError.code : REQUEST_ERROR.INVALID_FILTER,
      retryInterval: 0, reason: bad }), false);
    this.close(PUBLISH_DONE.UPDATE_FAILED, bad);
    return;
  }
  this._rangeFilters = filters;
  if (info.filter !== undefined) {
    this._filter = info.filter;
    this._resolveRange();
    // § Closing Subgroup Streams: a later Start or an earlier End leaves
    // objects of open subgroups out — reset those streams.
    var r = this._range;
    if (r) this._resetSubgroups(STREAM_RESET.CANCELLED, function (sg) {
      var next = sg.prev === null ? 0 : Number(sg.prev) + 1;
      if (sg.group < r.start.group || (r.end && sg.group > r.end.group)) return true;
      return sg.group === r.start.group && r.start.object > next;
    });
  }
  this._applySubscriber(info, false);
  info.rangeFilters = filters;
  var fillTaken = false;
  if (fill) info.fill = fill;
  info.openFill = function () {
    if (fillTaken) throw new Error('TrackWriter: openFill() already called for this update');
    fillTaken = true;
    if (!fill || !self._forward || self._closed || self._closing) return null;
    return self._openFill(fill, m.requestId);
  };
  // The application hears it first, so it can grant an extension: it
  // sets u.expires, which goes into the REQUEST_OK (§ EXPIRES).
  this._ee.emit('update', info);
  var okParams = this._largest ? [{ type: PARAM.LARGEST_OBJECT, value: this._largest }] : [];
  if (info.expires !== undefined) okParams.push({ type: PARAM.EXPIRES, value: info.expires });
  if (!this._closed) s._send(this._stream, buildMessage({ type: MSG.REQUEST_OK, params: okParams, properties: [] }), false);
  if (info.newGroupRequest !== undefined) this._newGroupRequested(info.newGroupRequest);
};

// § NEW GROUP REQUEST: 'newGroup' (value) when the track declared
// DYNAMIC_GROUPS 1 and the request is not already met (0, or above the
// current group). The application (TrackPublisher) starts the group.
TrackWriter.prototype._newGroupRequested = function (value) {
  if (!this._dynamicGroups || this._closed) return;
  if (value !== 0 && this._largest && value <= this._largest.group) return;
  this._ee.emit('newGroup', value);
};

function hasDynamicGroups(props) {
  return Number(getProperty(props, PROPERTY.DYNAMIC_GROUPS)) === 1;
}

// The subscriber finished its direction. Not a cancellation.
TrackWriter.prototype._peerFin = function () {};

TrackWriter.prototype._peerCancelled = function (how, code) {
  if (this._closed) return;
  this._abort(STREAM_RESET.CANCELLED);
  this._ee.emit('cancel', knownCode('stream', code));
};

TrackWriter.prototype._abort = function (code) {
  var s = this._session;
  var self = this;
  this._closed = true;
  this._closing = null;
  this._subgroups.forEach(function (sg, key) { s._reset(sg.st, code); self._dropSubgroup(key, sg); });
  // Streams already FIN-queued but not yet drained: drop them too.
  this._queued.forEach(function (st) { s._reset(st, code); });
  // § Opening and Closing Fill Fetch Streams: a cancelled subscription
  // MUST reset its fill streams.
  this._fills.forEach(function (f) { f._abort(code); });
  this._fills.clear();
  s._reset(this._stream, code);
  s._stopSending(this._stream, code);
  s._forget(this._stream);
  this._ee.emit('close');
};

TrackWriter.prototype._dataStreamStopped = function (st, code) {
  // § Closing Subgroup Streams: answer STOP_SENDING with a reset, and do
  // not reopen that subgroup.
  this._session._reset(st, STREAM_RESET.CANCELLED, true);
  var sg = this._subgroups.get(st.key);
  if (sg && sg.st === st) this._dropSubgroup(st.key, sg);
  this._markEnded(st.key);
};

TrackWriter.prototype._sessionClosed = function () {
  if (this._closed) return;
  this._closed = true;
  this._closing = null;
  this._ee.emit('close');
};


// ═══════════════════════════════════════════════════════════════════
//  FetchWriter — one outgoing fetch stream
// ═══════════════════════════════════════════════════════════════════
//
// A subscription's fill (openFill()) and a FETCH response (FetchRequest) —
// the stream format is the same (§ Fetch Streams). Write entries in the
// stream's group order, then Object ID order:
//
//   write(obj)                 { groupId, subgroupId, objectId, payload,
//                                properties, priority } — subgroupId
//                                null for an object sent as a datagram
//   markRange(kind, g, o)      everything after the last entry up to
//                                {g, o} inclusive: FETCH_RANGE.NONEXISTENT
//                                / UNKNOWN / TIMED_OUT. An unmarked gap
//                                already means non-existent.
//   close()                    FIN, after whatever is queued
//
// Writing can be spread over time (a relay fetching upstream writes as
// objects come in). Entries queue inside the session while the transport
// is blocked; they never expire — a fetch delivers everything it starts.
//
// Events: 'drain' (bufferedAmount back to 0), 'cancel' (code: the peer
// sent STOP_SENDING), 'close' (finished, either way).

function FetchWriter(session, requestId, o) {
  this._ee = new EventEmitter();
  this._session = session;
  this._descending = !!o.descending;
  this._datagram = !!o.datagram;
  this._defaultPriority = o.priority === undefined ? DEFAULT_PRIORITY : o.priority;
  this._onDone = o.onDone || null;
  this._rangeFilters = o.rangeFilters || [];
  this._prior = null;
  this._buffered = 0;
  this._queued = new Set();
  this._finished = false;    // close() called
  this._done = false;        // 'close' emitted
  var st = this._st = session._openLocal('uni', 'fetch-out', o.sendOrder);
  st.writer = this;
  var fh = buildFetchHeader(requestId);
  st.headerLen = fh.length;
  session._dataWrite(st, [fh], null);
}

FetchWriter.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
FetchWriter.prototype._order = function (subscriberPriority) {
  return dataSendOrder(subscriberPriority, this._defaultPriority, !this._descending, 0, 0);
};
FetchWriter.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };
Object.defineProperty(FetchWriter.prototype, 'bufferedAmount', { get: function () { return this._buffered; } });
/** true when entries must be written in descending group order. */
Object.defineProperty(FetchWriter.prototype, 'descending', { get: function () { return this._descending; } });

FetchWriter.prototype.write = function (obj) {
  return this._write(obj, false);
};

/** An object in parts, as TrackWriter.writeStart(): meta with `length`; an ObjectSink, or null if filtered out. */
FetchWriter.prototype.writeStart = function (meta) {
  if (!meta || !(meta.length > 0)) throw new TypeError('FetchWriter.writeStart(): length (> 0) required');
  if (meta.payload) throw new TypeError('FetchWriter.writeStart(): the payload follows with write(), not in meta');
  return this._write(meta, true);
};

FetchWriter.prototype._write = function (obj, partial) {
  if (this._partial) throw new Error('FetchWriter.write(): in the middle of an object sent in parts');
  if (this._finished || this._session._closed) return partial ? null : false;
  var bad = propertyListProblem(obj.properties);
  if (bad) throw new Error('FetchWriter.write(): ' + bad);
  var e = {
    groupId: obj.groupId, objectId: obj.objectId,
    subgroupId: (obj.datagram !== undefined ? obj.datagram : this._datagram) ? null : (obj.subgroupId === undefined ? 0 : obj.subgroupId),
    publisherPriority: obj.priority !== undefined ? obj.priority
      : (obj.publisherPriority !== undefined ? obj.publisherPriority : this._defaultPriority),
    properties: obj.properties, payload: obj.payload,
  };
  // The request's Range Filters: what does not match is left out (the
  // subscriber reads such gaps as unknown, § Gaps in a Fetch Stream).
  if (this._rangeFilters.length && !rangeFiltersPass(this._rangeFilters, e, this._defaultPriority)) return partial ? null : true;
  if (partial) { e.payload = null; e.payloadLength = obj.length; }
  var h = buildFetchObjectHeader(this._prior, e, this._descending);
  this._prior = nextFetchPrior(this._prior, e);
  var s = this._session, st = this._st, self = this;
  if (partial) {
    s._dataWrite(st, [h], null);
    this._partial = new ObjectSink(obj.length, null, {
      data: function (bytes) { s._dataWrite(st, [bytes], null); },
      end: function () { self._partial = null; },
      abort: function (code) { self._partial = null; self._abort(code === undefined ? STREAM_RESET.INTERNAL_ERROR : code); },
    });
    return this._partial;
  }
  s._dataWrite(st, e.payload && e.payload.length ? [h, e.payload] : [h], null);
  return true;
};

FetchWriter.prototype.markRange = function (kind, groupId, objectId) {
  if (this._partial) throw new Error('FetchWriter.markRange(): in the middle of an object sent in parts');
  if (this._finished || this._session._closed) return false;
  var e = { range: kind, groupId: groupId, objectId: objectId };
  var h = buildFetchObjectHeader(this._prior, e, this._descending);
  this._prior = nextFetchPrior(this._prior, e);
  this._session._dataWrite(this._st, [h], null);
  return true;
};

FetchWriter.prototype.close = function () {
  if (this._finished) return;
  // An object sent in parts not complete: a FIN would claim it is.
  if (this._partial) return this._partial.abort(STREAM_RESET.INTERNAL_ERROR);
  this._finished = true;
  this._session._dataFin(this._st);
  if (!this._st.outq) this._end();
};

/** Give up: reset the stream (§ a fill failure is signalled by a reset). */
FetchWriter.prototype.reset = function (code) {
  this._abort(code === undefined ? STREAM_RESET.INTERNAL_ERROR : code);
};

FetchWriter.prototype._abort = function (code) {
  if (this._done) return;
  if (this._partial) { this._partial._dead = true; this._partial = null; }
  this._finished = true;
  this._session._reset(this._st, code, true);
  this._session._forget(this._st);
  this._end();
};

FetchWriter.prototype._end = function () {
  if (this._done) return;
  this._done = true;
  if (this._onDone) this._onDone();
  this._ee.emit('close');
};

// Hooks the session's data-stream queue calls (shared with TrackWriter).
FetchWriter.prototype._buffer = function (n) { this._buffered += n; };
FetchWriter.prototype._unbuffer = function (n) {
  if (!n) return;
  this._buffered -= n;
  if (this._buffered === 0) this._ee.emit('drain');
};
FetchWriter.prototype._streamFlushed = function (st) {
  this._queued.delete(st);
  if (this._finished && st.finSent) this._end();
};
FetchWriter.prototype._objectTimeout = function () { return 0; };
FetchWriter.prototype._subgroupTimeout = function () { return 0; };
FetchWriter.prototype._expired = function () {};
FetchWriter.prototype._dataStreamStopped = function (st, code) {
  if (this._done) return;
  this._session._reset(st, STREAM_RESET.CANCELLED, true);
  this._finished = true;
  this._ee.emit('cancel', knownCode('stream', code));
  this._end();
};


// ═══════════════════════════════════════════════════════════════════
//  FetchRequest — a FETCH from the peer: request, answer, data stream
// ═══════════════════════════════════════════════════════════════════
//
// Handed to on('fetch'). The request's fields are on it (namespace, name,
// filter, groupOrder, priority, rangeFilters, timeout, params). Answer:
//
//   accept({ end, endOfTrack, properties })   FETCH_OK + the data stream
//   ok({ ... }) / write() … separately        objects may go out before the
//                                             End Location is known
//   reject(code, reason)                      default INVALID_RANGE
//
// Data, as a FetchWriter (§ Fetch Streams): write(obj), markRange(kind,
// g, o), close(), reset(code); `descending`, `bufferedAmount`. The stream
// opens on the first of them. The request stream gets its FIN once
// FETCH_OK is out and the data stream is done.
//
// Events: 'update' ({ priority }), 'cancel' (the subscriber gave up —
// also before the answer), 'drain', 'close' (finished, either way).

function FetchRequest(session, st, req) {
  this._ee = new EventEmitter();
  this._session = session;
  this._st = st;
  exposeRequest(this, req);
  this._fw = null;
  this._answered = false;
  this._okSent = false;
  this._closed = false;
  this._heldUpdates = [];
}

FetchRequest.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
FetchRequest.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };
Object.defineProperty(FetchRequest.prototype, 'closed', { get: function () { return this._closed; } });
Object.defineProperty(FetchRequest.prototype, 'descending', { get: function () { return this.groupOrder === GROUP_ORDER.DESCENDING; } });
Object.defineProperty(FetchRequest.prototype, 'bufferedAmount', { get: function () { return this._fw ? this._fw.bufferedAmount : 0; } });

FetchRequest.prototype._data = function () {
  if (this._fw) return this._fw;
  if (this._closed) return null;
  var self = this;
  this._fw = new FetchWriter(this._session, this.requestId, {
    descending: this.descending,
    sendOrder: dataSendOrder(this.priority, DEFAULT_PRIORITY, !this.descending, 0, 0),
    rangeFilters: this.rangeFilters,
    onDone: function () { self._maybeFinish(); },
  });
  this._fw.on('drain', function () { self._ee.emit('drain'); });
  return this._fw;
};

FetchRequest.prototype.write = function (obj) {
  var fw = this._data();
  return fw ? fw.write(obj) : false;
};
/** An object in parts (see TrackWriter.writeStart): an ObjectSink, or null. */
FetchRequest.prototype.writeStart = function (meta) {
  var fw = this._data();
  return fw ? fw.writeStart(meta) : null;
};
FetchRequest.prototype.markRange = function (kind, groupId, objectId) {
  var fw = this._data();
  return fw ? fw.markRange(kind, groupId, objectId) : false;
};
/** FIN the data stream (after what is queued). */
FetchRequest.prototype.close = function () {
  var fw = this._data();
  if (fw) fw.close();
};
/** Give up on the data: reset the stream. */
FetchRequest.prototype.reset = function (code) {
  var fw = this._data();
  if (fw) fw.reset(code);
};

/** FETCH_OK: { end: {group, object}, endOfTrack, properties } — once the End Location is known. */
FetchRequest.prototype.ok = function (o) {
  this._checkAnswer('ok');
  if (!o || !o.end) throw new TypeError('FetchRequest.ok(): needs end: { group, object }');
  var notUnderstood = this._session._unknownMandatory(o.properties, false);
  if (notUnderstood !== null) {
    // § Mandatory to Understand Track Properties: refuse instead (SHOULD).
    return this.reject(REQUEST_ERROR.UNSUPPORTED_EXTENSION, 'the peer does not support track property 0x' + notUnderstood.toString(16));
  }
  this._answered = true;
  this._session._send(this._st, buildMessage({ type: MSG.FETCH_OK, endOfTrack: !!o.endOfTrack, endLocation: o.end,
    params: [], properties: this.includeProperties === 0 ? [] : (o.properties || []) }), false);
  this._okSent = true;
  var held = this._heldUpdates;
  this._heldUpdates = null;
  for (var i = 0; i < held.length; i++) this._onUpdate(held[i]);
  this._maybeFinish();
};

/** ok() and the data stream together: the usual case. Returns this. */
FetchRequest.prototype.accept = function (o) {
  this.ok(o);
  this._data();
  return this;
};

/** REQUEST_ERROR (default INVALID_RANGE); a data stream already open is reset. */
FetchRequest.prototype.reject = function (code, reason, o) {
  this._checkAnswer('reject');
  var m = this._session._errorMessage(code === undefined ? REQUEST_ERROR.INVALID_RANGE : code, reason, o, 'track', 'FetchRequest.reject()');
  this._answered = true;
  this._heldUpdates = null;
  if (this._fw) this._fw._abort(STREAM_RESET.INTERNAL_ERROR);
  this._session._send(this._st, buildMessage(m), true);
  this._session._forget(this._st);
  this._end();
};

FetchRequest.prototype._checkAnswer = function (what) {
  if (this._answered) throw new Error('FetchRequest.' + what + '(): the fetch was already answered');
  if (this._closed) throw new Error('FetchRequest.' + what + '(): the fetch is over (cancelled by the subscriber, or the session closed)');
};

FetchRequest.prototype._maybeFinish = function () {
  if (this._okSent && this._fw && this._fw._done && !this._closed) {
    this._session._fin(this._st);
    this._session._forget(this._st);
    this._end();
  }
};

FetchRequest.prototype._end = function () {
  if (this._closed) return;
  this._closed = true;
  this._ee.emit('close');
};

FetchRequest.prototype._onMessage = function (m) {
  if (m.type !== MSG.REQUEST_UPDATE) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' is not valid on a FETCH');
  this._session._checkPeerRequestId(m.requestId);
  // FETCH_OK must be the first message of the answer: updates wait for it.
  if (this._heldUpdates) { this._session._holdUpdate(this._heldUpdates, m); return; }
  this._onUpdate(m);
};

FetchRequest.prototype._onUpdate = function (m) {
  if (this._closed) return;
  checkParams(m.params, PARAMS_FOR.update.fetch, 'REQUEST_UPDATE of a FETCH');
  if (m.authError) {
    // § Updating Subscriptions: a failed update of a FETCH resets its data stream.
    if (this._fw) this._fw._abort(STREAM_RESET.INTERNAL_ERROR);
    this._session._send(this._st, buildMessage({ type: MSG.REQUEST_ERROR, errorCode: m.authError.code,
      retryInterval: 0, reason: m.authError.reason }), false);
    return;
  }
  var pri = getParam(m.params, PARAM.SUBSCRIBER_PRIORITY);
  if (pri !== undefined) {
    this.priority = pri;
    if (this._fw && !this._fw._done) {
      this._fw._st.sendOrder = this._fw._order(pri);
      this._session._ee.emit('stream_priority', this._fw._st.sid, this._fw._st.sendOrder);
    }
  }
  this._session._send(this._st, buildMessage({ type: MSG.REQUEST_OK, params: [], properties: [] }), false);
  this._ee.emit('update', { priority: pri, params: m.params, auth: m.auth });
};

FetchRequest.prototype._peerFin = function () {};

// § Fetch State Management: cancelled → reset the request stream and the
// data stream.
FetchRequest.prototype._peerCancelled = function (how, code) {
  if (this._closed) return;
  this._heldUpdates = null;
  if (this._fw) this._fw._abort(STREAM_RESET.CANCELLED);
  this._session._reset(this._st, STREAM_RESET.CANCELLED);
  this._session._forget(this._st);
  this._closed = true;
  this._ee.emit('cancel', knownCode('stream', code));
  this._ee.emit('close');
};

FetchRequest.prototype._sessionClosed = function () { this._end(); };


// ═══════════════════════════════════════════════════════════════════
//  Fetch — the subscriber's view of one FETCH
// ═══════════════════════════════════════════════════════════════════
//
// Events:
//   'object' (obj)   as Track 'object' (fill: true)
//   'range'  (r)     what the stream says about Locations it skipped
//   'end'    ()      FETCH_OK received and the data stream finished
//   'error'  (err)   failed after FETCH_OK
//   'close'  ()      all state is gone
// After FETCH_OK: fetch.end ({group, object}), fetch.endOfTrack,
// fetch.properties.

function Fetch(session, o) {
  this._ee = new EventEmitter();
  this._session = session;
  this.namespace = o.namespace;
  this.name = o.name;
  this.end = null;
  this.endOfTrack = false;
  this.properties = [];
  this._groupOrder = o.groupOrder;
  this._filter = o.filter || null;
  this._stream = null;
  this._requestId = null;
  this._cb = null;
  this._ok = false;
  this._streamDone = null;     // the finished data stream's state, until 'end'
  this._data = null;
  this._closed = false;
  this._updates = [];
}

Fetch.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
Fetch.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };

/** Cancel (§ Fetch State Management: STOP_SENDING on the request stream, and the data stream). */
Fetch.prototype.close = function () {
  if (this._closed) return;
  var s = this._session;
  if (this._cb) { var cb = this._cb; this._cb = null; later(cb, requestError(STREAM_RESET.CANCELLED, 'cancelled', 'stream')); }
  if (this._stream) {
    s._reset(this._stream, STREAM_RESET.CANCELLED);
    s._stopSending(this._stream, STREAM_RESET.CANCELLED);
    s._forget(this._stream);
  }
  if (this._data && !this._data.finRecv) { s._stopSending(this._data, STREAM_RESET.CANCELLED); s._forget(this._data); }
  this._finish();
};

/** REQUEST_UPDATE for a FETCH: { priority }. */
Fetch.prototype.update = function (o, cb) {
  var s = this._session;
  if (this._closed) { if (cb) later(cb, new Error('Fetch.update: closed')); return this; }
  var params = [];
  if (o && o.priority !== undefined) params.push({ type: PARAM.SUBSCRIBER_PRIORITY, value: o.priority });
  noteOptions(this, o || {});
  this._updates.push(cb || null);
  s._sendRequest(this._stream, { type: MSG.REQUEST_UPDATE, requestId: s._allocRequestId(), params: params }, o && o.auth);
  return this;
};

Fetch.prototype._onMessage = function (m) {
  switch (m.type) {
    case MSG.FETCH_OK:
      if (this._ok) throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'second FETCH_OK');
      var unknownProp = this._session._unknownMandatory(m.properties, true);
      if (unknownProp !== null) {
        // § Mandatory to Understand Track Properties: cancel the fetch.
        var cb0 = this._cb; this._cb = null;
        this.close();
        if (cb0) cb0(requestError(REQUEST_ERROR.UNSUPPORTED_EXTENSION, 'mandatory track property 0x' + unknownProp.toString(16)), null);
        return;
      }
      this._ok = true;
      this.end = m.endLocation;
      this.endOfTrack = m.endOfTrack;
      this.properties = m.properties;
      var start = this._filter && this._filter.startGroup !== undefined && this._filter.filterType !== LOCATION_FILTER.RELATIVE_START_GROUP
        ? { group: this._filter.startGroup, object: this._filter.startObject || 0 } : null;
      if (start && (Number(this.end.group) < Number(start.group) ||
          (Number(this.end.group) === Number(start.group) && Number(this.end.object) < Number(start.object)))) {
        throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'FETCH_OK End Location before the Start Location');
      }
      var cb = this._cb; this._cb = null;
      if (cb) cb(null, this);
      if (this._data && !this._streamDone) this._session._pump(this._data);   // held for the group order
      this._maybeEnd();
      return;
    case MSG.REQUEST_ERROR:
      if (!this._ok) {
        var c = this._cb; this._cb = null;
        if (c) c(this._session._requestFailed(m, this, 'track'), null);
        this._finish();
        return;
      }
      if (this._updates.length) { var u = this._updates.shift(); if (u) u(this._session._requestFailed(m, null, 'update')); return; }
      break;
    case MSG.REQUEST_OK:
      if (this._updates.length) {
        checkParams(m.params, PARAMS_FOR.ok.update, 'REQUEST_UPDATE OK');
        checkNoProperties(m, 'REQUEST_UPDATE OK');
        var u2 = this._updates.shift(); if (u2) u2(null); return;
      }
      break;
  }
  throw SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, MSG_NAMES[m.type] + ' is not valid on a FETCH');
};

Fetch.prototype._peerFin = function () {
  var s = this._session;
  s._fin(this._stream);
  if (!this._ok && !this._closed) {
    var cb = this._cb; this._cb = null;
    if (cb) cb(SessionError(SESSION_ERROR.PROTOCOL_VIOLATION, 'FETCH stream closed without a response'), null);
    this._finish();
  }
};

Fetch.prototype._peerCancelled = function (how, code) {
  if (this._closed) return;
  var cb = this._cb; this._cb = null;
  if (cb) cb(requestError(code, 'FETCH cancelled by peer', 'stream'), null);
  else this._ee.emit('error', requestError(code, 'FETCH cancelled by peer', 'stream'));
  this._finish();
};

Fetch.prototype._sessionClosed = function (info) {
  if (this._closed) return;
  var cb = this._cb; this._cb = null;
  if (cb) cb(SessionError(info.code, 'session closed'), null);
  this._finish();
};

// ── The fetch-stream reader's interface (see Track) ──
Fetch.prototype._fetchReady = function () { return this._groupOrder !== undefined || this._ok; };
Fetch.prototype._fetchDescending = function () {
  var order = this._groupOrder !== undefined ? this._groupOrder : defaultGroupOrder(this.properties);
  return order === GROUP_ORDER.DESCENDING;
};
Fetch.prototype._fetchStart = function () {
  var f = this._filter;
  if (!f || f.filterType === LOCATION_FILTER.NONE) return { group: 0, object: 0 };
  if (f.filterType === LOCATION_FILTER.RELATIVE_START_GROUP || f.filterType === LOCATION_FILTER.NEXT_OBJECT) return null;
  return { group: Number(f.startGroup), object: Number(f.startObject || 0) };
};
Fetch.prototype._dataStreamOpened = function (st) { this._data = st; };
Fetch.prototype._dataStreamEnded = function () {};
// § Malformed Tracks: cancel the fetch, tell the application.
Fetch.prototype._malformed = function (why) {
  if (this._closed) return;
  var err = requestError(PUBLISH_DONE.MALFORMED_TRACK, 'malformed track: ' + why, 'publishDone');
  var cb = this._cb; this._cb = null;
  if (cb) cb(err, null); else this._ee.emit('error', err);
  this.close();
};
Fetch.prototype._fetchEnd = function () { return this.end; };
// The data stream was reset: the fetch is over (§ Fetch State Management).
Fetch.prototype._fetchStreamFailed = function (entry, code) {
  if (this._closed) return;
  var err = requestError(code, 'FETCH data stream reset', 'stream');
  var cb = this._cb; this._cb = null;
  if (cb) cb(err, null);
  else this._ee.emit('error', err);
  this._session._fin(this._stream);
  this._finish();
};
Fetch.prototype._fetchStreamDone = function (entry, d) { this._streamDone = d; this._maybeEnd(); };
Fetch.prototype._receiveStart = function (po) {
  if (this._closed) return;
  this._lastLoc = { group: Number(po.groupId), object: Number(po.objectId) };
  this._ee.emit('objectStart', po);
};
Fetch.prototype._partialFor = function () { return !!this._partial && !this._closed; };

Fetch.prototype._receive = function (obj) {
  if (this._closed) return;
  this._lastLoc = { group: Number(obj.groupId), object: Number(obj.objectId) };   // in fetch order (Migration)
  this._ee.emit('object', obj);
};
Fetch.prototype._range = function (kind, from, to) { if (!this._closed) this._ee.emit('range', { kind: kind, from: from, to: to }); };

Fetch.prototype._maybeEnd = function () {
  if (!this._ok || !this._streamDone || this._closed) return;
  this._session._fetchTail(this, this._streamDone, this.end);
  this._ee.emit('end');
  this._finish();
};

Fetch.prototype._finish = function () {
  if (this._closed) return;
  this._closed = true;
  this._session._fetchTargets.delete(this._requestId);
  this._ee.emit('close');
};


// § GOAWAY on a request stream (see requestGoaway): every long-lived
// request, on both sides. goaway(uri, timeoutMs) → true when sent.
TrackWriter.prototype.goaway = function (uri, timeoutMs) { return requestGoaway(this, this._stream, uri, timeoutMs, 'TrackWriter.goaway()'); };
Track.prototype.goaway = function (uri, timeoutMs) { return requestGoaway(this, this._stream, uri, timeoutMs, 'Track.goaway()'); };
FetchRequest.prototype.goaway = function (uri, timeoutMs) { return requestGoaway(this, this._st, uri, timeoutMs, 'FetchRequest.goaway()'); };
Fetch.prototype.goaway = function (uri, timeoutMs) { return requestGoaway(this, this._stream, uri, timeoutMs, 'Fetch.goaway()'); };
OutgoingRequest.prototype.goaway = function (uri, timeoutMs) { return requestGoaway(this, this._stream, uri, timeoutMs, 'goaway()'); };
IncomingRequest.prototype.goaway = function (uri, timeoutMs) { return requestGoaway(this, this._st, uri, timeoutMs, 'goaway()'); };


// ═══════════════════════════════════════════════════════════════════
//  Migration (§ Graceful Session Migration, § Graceful Subscriber /
//  Publisher Relay Switchover)
// ═══════════════════════════════════════════════════════════════════
//
// x.moveTo(session, o, cb) sends the same request on another session —
// one the application opened, typically after a GOAWAY — and moves the
// object the application holds over to it. Its events keep coming and its
// methods act on the new request; the old request ends once the new one
// has taken over. While both run, each object (each namespace) reaches the
// application once. `o` overrides options (auth: tokens are per session).
// cb(err) when the new request is answered; on error the old one goes on.
//
//   Track (ours)     takes over once the old subscription has reached the
//                    first object the new one delivered (beyond what the
//                    old one delivered or knew), or when the old one ends —
//                    a publisher may start a new subscriber at its next
//                    group, so the answer alone proves nothing. Until then
//                    both run; an idle track stays on the old session until
//                    it publishes again or that session ends. No fill.
//   Track (a PUBLISH from the peer) track.continueWith(newTrack): the
//                    publisher re-published on another session.
//   Fetch            the same range again; objects up to the last one
//                    delivered (in the fetch's order) are not delivered twice
//   NamespaceAnnouncement / NamespaceWatch / TracksWatch   at the answer;
//                    a TracksWatch's PUBLISH for a track already open is
//                    accepted and joined to that Track (continueWith)
//   TrackWriter (our PUBLISH)  writes go to both until PUBLISH_OK; then
//                    the old one ends with PUBLISH_DONE GOING_AWAY
//
// session.migrateTo(session, cb) moves every request of ours.

var MOVE_END = { close: true, error: true, done: true, cancel: true, end: true };

// An object, whole or in parts: the same Location.
function isObjectEvent(ev) { return ev === 'object' || ev === 'objectStart'; }
function locKey(o) { return o.groupId + ':' + o.objectId; }
function cmpLoc(a, b) {
  var ag = Number(a.group), bg = Number(b.group);
  if (ag !== bg) return ag < bg ? -1 : 1;
  var ao = Number(a.object), bo = Number(b.object);
  return ao === bo ? 0 : (ao < bo ? -1 : 1);
}

// What the application gave, plus what updates changed since.
function noteOptions(target, o) {
  var keep = target._options || {};
  var next = Object.assign({}, keep);
  ['forward', 'priority', 'objectDeliveryTimeout', 'subgroupDeliveryTimeout'].forEach(function (k) {
    if (o[k] !== undefined) next[k] = o[k];
  });
  if (o.rangeFilters || o.removeFilters) next.rangeFilters = updateRangeFilters(keep.rangeFilters || [], filterParams(o.rangeFilters, o.removeFilters));
  target._options = next;
}

// Tokens registered on one session mean nothing on another: by value.
function portableAuth(auth) {
  if (!auth) return auth;
  var list = Array.isArray(auth) ? auth : [auth];
  return list.map(function (t) { return t instanceof AuthToken ? { type: t.type, value: t.value } : t; });
}

// The machinery: `holder` is what the application holds, `next` the same
// request on the new session. kind: 'track' | 'fetch' | 'namespace' |
// 'tracks' | 'writer'.
function Move(holder, next, kind, cb) {
  var self = this;
  this.holder = holder;
  this.next = next;
  this.kind = kind;
  this.cb = cb || null;
  this.seen = new Set();          // objects / namespaces the application got
  this.switched = false;
  this.failed = false;
  this.holderEnded = false;
  this.nextReady = false;
  this.published = new Map();     // TracksWatch: key → Track the application has
  if (kind === 'track') {
    // Delivered or known (Largest Object) by the old one: the new one's
    // copies of these are not delivered.
    var c = holder.largest || null, l = holder._lastLoc || null;
    this.start = c && l ? (cmpLoc(c, l) >= 0 ? c : l) : (c || l);
    this.covered = this.start;
  }
  if (kind === 'fetch') {
    this.frontier = holder._lastLoc || null;
    this.descending = holder._fetchDescending();
  }
  if (holder._active) {           // NamespaceWatch: what the application knows
    var seen = this.seen;
    holder._active.forEach(function (ns) { seen.add('ns:' + namespaceKey(ns, '')); });
  }
  if (kind === 'tracks') {
    var pub = this.published;
    holder._session._peerTracks.forEach(function (t, key) {
      if (namespaceHasPrefix(t.namespace, holder.namespace)) pub.set(key, t);
    });
  }

  var hee = holder._ee, nee = next._ee;
  this.appEmit = function () { return EventEmitter.prototype.emit.apply(hee, arguments); };
  hee.emit = function (ev) { return self._fromHolder(ev, arguments); };
  nee.emit = function (ev) { return self._fromNext(ev, arguments); };
  // Whoever asks whether anyone listens to the new request asks the holder.
  nee.listenerCount = function (ev) { return hee.listenerCount(ev); };
  holder._move = this;
}

Move.prototype._key = function (ev, a) {
  if (isObjectEvent(ev)) return a && a.groupId !== undefined ? locKey(a) : null;
  if (ev === 'namespace') return 'ns:' + namespaceKey(a, '');
  return null;
};

Move.prototype._fromHolder = function (ev, args) {
  if (this.switched) return false;                      // the old request is over
  if (this.failed) return this.appEmit.apply(null, args);
  if (MOVE_END[ev]) {                                   // held: the new one may take over
    this.holderEnded = true;
    if (!this.held) this.held = [];
    this.held.push(args);
    if (this.nextReady) this._switch();
    return true;
  }
  if (isObjectEvent(ev) && this.kind === 'track' && args[1] && args[1].groupId !== undefined) {
    var loc = { group: Number(args[1].groupId), object: Number(args[1].objectId) };
    if (!this.covered || cmpLoc(loc, this.covered) > 0) this.covered = loc;
    var fresh = !this.seen.has(locKey(args[1]));
    if (fresh) { this.seen.add(locKey(args[1])); this.appEmit.apply(null, args); }
    this._maybeSwitch();
    return fresh;
  }
  // Until the new one answers it is silent: what the old one delivers is
  // only recorded, so the new one's copy is dropped.
  var key = this._key(ev, args[1]);
  if (key) this.seen.add(key);
  if (isObjectEvent(ev) && this.kind === 'fetch' && !this._fetchNew(args[1])) return false;
  if (ev === 'publish' && this.kind === 'tracks') this.published.set(namespaceKey(args[1].namespace, args[1].name), args[1]);
  return this.appEmit.apply(null, args);
};

Move.prototype._fromNext = function (ev, args) {
  if (this.failed) return false;
  if (!this.switched && MOVE_END[ev]) {                 // the move failed after its answer
    if (ev === 'close' && this.nextReady === 'closing') return false;
    if (args[1] instanceof Error) return this._fail(args[1]);
    // 'close' may come before the 'error' that says why: give it a turn.
    var self = this;
    later(function () { self._fail(requestError(REQUEST_ERROR.INTERNAL_ERROR, 'the new request ended')); });
    return false;
  }
  if (isObjectEvent(ev) && this.kind === 'fetch' && !this._fetchNew(args[1])) return false;
  var trackObj = isObjectEvent(ev) && this.kind === 'track' && args[1] && args[1].groupId !== undefined;
  var loc = trackObj ? { group: Number(args[1].groupId), object: Number(args[1].objectId) } : null;
  if (trackObj && !this.switched) {
    // Where the new one delivers from — copies of what came already count.
    if (!this.nextFirst || cmpLoc(loc, this.nextFirst) < 0) this.nextFirst = loc;
    if ((this.start && cmpLoc(loc, this.start) <= 0) || this.seen.has(locKey(args[1]))) { this._maybeSwitch(); return false; }
  }
  if (trackObj && this.start && cmpLoc(loc, this.start) <= 0) return false;
  var key = this._key(ev, args[1]);
  if (key) {
    if (this.seen.has(key)) return false;
    if (!this.switched) this.seen.add(key);
  }
  if (trackObj && !this.switched) {
    var r = this.appEmit.apply(null, args);
    this._maybeSwitch();
    return r;
  }
  if (ev === 'publish' && this.kind === 'tracks') {
    var t = args[1], old = this.published.get(namespaceKey(t.namespace, t.name));
    if (old && old._answered && !old._closed && old._incoming) {
      t.accept(old._acceptOptions);
      old.continueWith(t);
      return true;
    }
  }
  if (ev === 'ok' && this.kind === 'writer' && !this.switched) {
    this.nextReady = true;
    var okCb = this.cb; this.cb = null;
    if (okCb) okCb(null);
    this._switch();
    return true;
  }
  if (ev === 'update' && this.kind === 'track' && !this.switched) return false;   // the old one's updates count until then
  return this.appEmit.apply(null, args);
};

// The new request was answered.
Move.prototype.answered = function (err) {
  var cb = this.cb; this.cb = null;
  if (err) { this._fail(err, true); if (cb) cb(err); return; }
  this.nextReady = true;
  if (cb) cb(null);
  if (this.kind !== 'track' || this.holderEnded) this._switch();
  else this._maybeSwitch();
};

// Track: the old one has reached where the new one started delivering.
Move.prototype._maybeSwitch = function () {
  if (this.switched || this.failed || !this.nextReady || !this.nextFirst || !this.covered) return;
  if (cmpLoc(this.covered, this.nextFirst) >= 0) this._switch();
};

// A fetch delivers in order: only what lies beyond the last object
// delivered, by either request, is new.
Move.prototype._fetchNew = function (o) {
  if (!o || o.groupId === undefined) return true;
  var loc = { group: Number(o.groupId), object: Number(o.objectId) }, f = this.frontier;
  if (f) {
    var ahead = loc.group === f.group ? loc.object > f.object : (this.descending ? loc.group < f.group : loc.group > f.group);
    if (!ahead) return false;
  }
  this.frontier = loc;
  return true;
};

Move.prototype._fail = function (err, quiet) {
  if (this.failed || this.switched) return false;
  this.failed = true;
  var holder = this.holder, next = this.next;
  delete holder._ee.emit;
  delete next._ee.listenerCount;
  if (Object.prototype.hasOwnProperty.call(holder, 'write')) delete holder.write;
  holder._move = null;
  if (!next._closed && next.close) { this.nextReady = 'closing'; try { next.close(); } catch (e) { /* already gone */ } }
  var cb = this.cb; this.cb = null;
  if (cb && !quiet) cb(err);
  var held = this.held || [];
  this.held = null;
  for (var i = 0; i < held.length; i++) EventEmitter.prototype.emit.apply(holder._ee, held[i]);
  return false;
};

// The new request takes over: the old one ends quietly, the holder
// becomes a view of the new one.
Move.prototype._switch = function () {
  if (this.switched || this.failed) return;
  this.switched = true;
  var holder = this.holder, next = this.next;
  this.held = null;
  if (!holder._closed) {
    if (this.kind === 'writer') holder.close(PUBLISH_DONE.GOING_AWAY, 'moved to another session');
    else holder.close();
  }
  delegateTo(holder, next);
  holder._move = null;
};

// Every public method, accessor and field of the holder now reads the
// new request (methods returning it return the holder).
function delegateTo(holder, next) {
  var seen = {};
  for (var proto = Object.getPrototypeOf(next); proto && proto !== Object.prototype; proto = Object.getPrototypeOf(proto)) {
    Object.getOwnPropertyNames(proto).forEach(function (k) {
      if (seen[k] || k === 'constructor' || k === 'on' || k === 'off' || k.charAt(0) === '_') return;
      seen[k] = true;
      var d = Object.getOwnPropertyDescriptor(proto, k);
      if (d.get) {
        Object.defineProperty(holder, k, { configurable: true, get: function () { return next[k]; } });
      } else if (typeof d.value === 'function') {
        holder[k] = function () {
          var r = next[k].apply(next, arguments);
          return r === next ? holder : r;
        };
      }
    });
  }
  Object.keys(next).forEach(function (k) {
    if (k.charAt(0) === '_') return;
    Object.defineProperty(holder, k, { configurable: true, enumerable: true, get: function () { return next[k]; } });
  });
}

function checkMove(holder, session, what) {
  if (!(session instanceof MoqtSession)) throw new TypeError(what + ': a MoqtSession is required');
  if (session === holder._session) throw new Error(what + ': already on that session');
  if (holder._closed) throw new Error(what + ': closed');
  if (holder._move) throw new Error(what + ': already moving');
}

/** Move this subscription to another session (see Migration). */
Track.prototype.moveTo = function (session, o, cb) {
  if (typeof o === 'function') { cb = o; o = null; }
  checkMove(this, session, 'Track.moveTo()');
  if (this._incoming) throw new Error('Track.moveTo(): a PUBLISH from the peer moves when the publisher re-publishes (continueWith)');
  if (!this._established) throw new Error('Track.moveTo(): not established yet');
  var opts = Object.assign({}, this._options, { filter: this._filter || undefined, rangeFilters: this._rangeFilters,
    fill: undefined, newGroup: undefined }, o || {});
  opts.auth = portableAuth(opts.auth);
  var move;
  var next = session.subscribe(opts, function (err) { move.answered(err); });
  move = new Move(this, next, 'track', cb);
  return this;
};

/** A PUBLISH the peer re-sent on another session takes over this one (accept it first). */
Track.prototype.continueWith = function (next) {
  if (!(next instanceof Track) || next === this) throw new TypeError('Track.continueWith(): another Track is required');
  if (this._closed) throw new Error('Track.continueWith(): closed');
  if (this._move) throw new Error('Track.continueWith(): already moving');
  if (!next._answered || next._closed) throw new Error('Track.continueWith(): accept() the new track first');
  var move = new Move(this, next, 'track', null);
  move.answered(null);
  return this;
};

/** Fetch the same range on another session (see Migration). */
Fetch.prototype.moveTo = function (session, o, cb) {
  if (typeof o === 'function') { cb = o; o = null; }
  checkMove(this, session, 'Fetch.moveTo()');
  var opts = Object.assign({}, this._options, o || {});
  opts.auth = portableAuth(opts.auth);
  var move;
  var next = session.fetch(opts, function (err) { move.answered(err); });
  move = new Move(this, next, 'fetch', cb);
  return this;
};

/** The same PUBLISH_NAMESPACE / SUBSCRIBE_NAMESPACE / SUBSCRIBE_TRACKS on another session. */
OutgoingRequest.prototype.moveTo = function (session, o, cb) {
  if (typeof o === 'function') { cb = o; o = null; }
  checkMove(this, session, this._what + ' moveTo()');
  var opts = Object.assign({}, this._options, { namespace: this.namespace }, o || {});
  opts.auth = portableAuth(opts.auth);
  var move;
  var next = session[this._kind](opts, function (err) { move.answered(err); });
  move = new Move(this, next, this._kind === 'subscribeTracks' ? 'tracks' : 'namespace', cb);
  return this;
};

/** PUBLISH the same track on another session (see Migration). cb(err) on its answer. */
TrackWriter.prototype.moveTo = function (session, o, cb) {
  if (typeof o === 'function') { cb = o; o = null; }
  checkMove(this, session, 'TrackWriter.moveTo()');
  if (!this._isPublish || !this._options) throw new Error('TrackWriter.moveTo(): only a PUBLISH of ours moves; a subscriber re-subscribes itself');
  var opts = Object.assign({}, this._options, o || {});
  opts.auth = portableAuth(opts.auth);
  var self = this;
  var next = session.publish(opts);
  var move = new Move(this, next, 'writer', cb);
  // Until the new one is accepted, objects go out on both (§ Graceful
  // Publisher Relay Switchover). Its 'ok' switches; its 'error' fails the move.
  this.write = function (obj) {
    var r = TrackWriter.prototype.write.call(self, obj);
    if (!move.switched && !move.failed) next.write(obj);
    return r;
  };
  return this;
};

/**
 * Move every request of ours to another session (each one's moveTo).
 * cb(errors): [] when all moved, else { request, error } for each that did not.
 */
MoqtSession.prototype.migrateTo = function (session, o, cb) {
  if (typeof o === 'function') { cb = o; o = null; }
  var self = this, list = [];
  Object.keys(this._streams).forEach(function (sid) {
    var st = self._streams[sid], r = st.request;
    if (st.use !== 'request-out' || !r || r._closed || r._move || typeof r.moveTo !== 'function') return;
    if (r instanceof Track && (r._incoming || !r._established)) return;
    if (r instanceof TrackWriter && !r._options) return;
    list.push(r);
  });
  var left = list.length, errors = [];
  if (!left) { if (cb) later(cb, errors); return this; }
  list.forEach(function (r) {
    try {
      r.moveTo(session, o || {}, function (err) {
        if (err) errors.push({ request: r, error: err });
        if (--left === 0 && cb) cb(errors);
      });
    } catch (e) {
      errors.push({ request: r, error: e });
      if (--left === 0 && cb) later(cb, errors);
    }
  });
  return this;
};
