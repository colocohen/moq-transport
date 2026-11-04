/*! moq-transport 0.0.1 — Media over QUIC Transport (draft-ietf-moq-transport-22) | Apache-2.0 | built by build-browser.js — do not edit */
var moqt = (function () {
"use strict";
// ── src/wire.js ──────────────────────────────────────────────────────
var __m1 = (function () {

/**
 * moqt/src/wire.js — MOQT wire format (draft-ietf-moq-transport-22).
 *
 * Pure functions only: bytes in, plain objects out, and back. No state,
 * no I/O, no timers. Everything above this layer (session, LOC, MSF)
 * speaks objects; only this file knows how they look on the wire.
 *
 * Shape of every function pair:
 *
 *   var bytes = buildX(obj);                 // → Uint8Array
 *   var res   = parseX(bytes, offset);       // → { value, bytesRead } | null
 *
 * parseX returns null when the buffer ends before the structure does
 * (stream data arrives in pieces, so "need more bytes" is normal, not an
 * error). A structure that is complete but wrong throws a MoqtWireError
 * whose .code is the session-termination code the draft asks for
 * (usually PROTOCOL_VIOLATION). The session decides what to do with it.
 *
 * Integers: every vi64 field decodes to a Number when it fits in 2^53-1
 * and to a BigInt above that. Builders accept either. In practice IDs,
 * aliases and timestamps stay Numbers; the BigInt path exists because
 * the draft allows the full 64-bit range and a peer may use it.
 *
 * Section references (§) point at draft-ietf-moq-transport-22.
 */


// ═══════════════════════════════════════════════════════════════════
//  Version
// ═══════════════════════════════════════════════════════════════════
//
// The version is negotiated outside MOQT: ALPN for native QUIC and
// WT-Available-Protocols for WebTransport (§ "Version and Extension
// Negotiation"). There is no version field in SETUP any more.

var VERSION = 22;
var ALPN = 'moqt-22';


// ═══════════════════════════════════════════════════════════════════
//  Code points
// ═══════════════════════════════════════════════════════════════════

// § Control Messages — message types.
var MSG = {
  SETUP:                0x2F00,
  GOAWAY:               0x10,
  SUBSCRIBE:            0x3,
  SUBSCRIBE_OK:         0x4,
  PUBLISH_STATE_NOTIFY: 0x22,
  PUBLISH:              0x1D,
  PUBLISH_DONE:         0xB,
  FETCH:                0x16,
  FETCH_OK:             0x18,
  TRACK_STATUS:         0xD,
  PUBLISH_NAMESPACE:    0x6,
  SUBSCRIBE_NAMESPACE:  0x50,
  SUBSCRIBE_TRACKS:     0x51,
  NAMESPACE:            0x8,
  NAMESPACE_DONE:       0xE,
  PUBLISH_SKIPPED:      0xF,
  REQUEST_UPDATE:       0x2,
  REQUEST_OK:           0x7,
  REQUEST_ERROR:        0x5,
};

var MSG_NAMES = {};
Object.keys(MSG).forEach(function (k) { MSG_NAMES[MSG[k]] = k; });

// Messages allowed to open a bidirectional request stream (§ Session
// initialization). Anything else first on a bidi stream is a violation.
var REQUEST_FIRST = {};
[MSG.SUBSCRIBE, MSG.PUBLISH, MSG.FETCH, MSG.TRACK_STATUS,
 MSG.PUBLISH_NAMESPACE, MSG.SUBSCRIBE_NAMESPACE, MSG.SUBSCRIBE_TRACKS]
  .forEach(function (t) { REQUEST_FIRST[t] = true; });

// § Unidirectional Streams — the first vi64 of every uni stream.
// SUBGROUP_HEADER is a pattern (0b0XX1XXXX), not a single value; see
// parseStreamType. The control stream starts with SETUP itself.
var STREAM_TYPE = {
  FETCH_HEADER: 0x05,
  SETUP:        0x2F00,
  PADDING:      0x132B3E28,
};

// § Padding — a datagram whose type is this value carries only padding.
var PADDING_DATAGRAM = 0x132B3E29;

// § Setup Options (IANA "Setup Options"). Odd = bytes, even = varint.
var SETUP_OPTION = {
  PATH:                      0x01,
  AUTHORIZATION_TOKEN:       0x03,
  MAX_AUTH_TOKEN_CACHE_SIZE: 0x04,
  AUTHORITY:                 0x05,
  MAX_FILTER_RANGES:         0x06,
  MOQT_IMPLEMENTATION:       0x07,
  MAX_REQUEST_UPDATES:       0x08,
};

// § Control Message Parameters.
var PARAM = {
  OBJECT_DELIVERY_TIMEOUT:   0x02,
  AUTHORIZATION_TOKEN:       0x03,
  RENDEZVOUS_TIMEOUT:        0x04,
  SUBGROUP_DELIVERY_TIMEOUT: 0x06,
  EXPIRES:                   0x08,
  LARGEST_OBJECT:            0x09,
  FILL_TIMEOUT:              0x0A,
  FORWARD:                   0x10,
  SUBSCRIBER_PRIORITY:       0x20,
  LOCATION_FILTER:           0x21,
  GROUP_ORDER:               0x22,
  FILL_PARAMETERS:           0x23,
  SUBGROUP_FILTER:           0x25,
  OBJECTID_FILTER:           0x26,
  PRIORITY_FILTER:           0x27,
  OBJECT_PROPERTY_FILTER:    0x28,
  TRACK_PROPERTY_FILTER:     0x29,
  NEW_GROUP_REQUEST:         0x32,
  TRACK_NAMESPACE_PREFIX:    0x34,
  INCLUDE_PROPERTIES:        0x35,
};

// How each parameter's value is laid out (§ Control Message Parameters).
// Unknown parameters cannot be skipped — there is no length — which is
// exactly why the draft makes them a PROTOCOL_VIOLATION.
var PARAM_CODEC = {};
PARAM_CODEC[PARAM.OBJECT_DELIVERY_TIMEOUT]   = 'varint';
PARAM_CODEC[PARAM.AUTHORIZATION_TOKEN]       = 'token';
PARAM_CODEC[PARAM.RENDEZVOUS_TIMEOUT]        = 'varint';
PARAM_CODEC[PARAM.SUBGROUP_DELIVERY_TIMEOUT] = 'varint';
PARAM_CODEC[PARAM.EXPIRES]                   = 'varint';
PARAM_CODEC[PARAM.LARGEST_OBJECT]            = 'location';
PARAM_CODEC[PARAM.FILL_TIMEOUT]              = 'varint';
PARAM_CODEC[PARAM.FORWARD]                   = 'uint8';
PARAM_CODEC[PARAM.SUBSCRIBER_PRIORITY]       = 'uint8';
PARAM_CODEC[PARAM.LOCATION_FILTER]           = 'locationFilter';
PARAM_CODEC[PARAM.GROUP_ORDER]               = 'uint8';
PARAM_CODEC[PARAM.FILL_PARAMETERS]           = 'fill';
PARAM_CODEC[PARAM.SUBGROUP_FILTER]           = 'rangeFilter';
PARAM_CODEC[PARAM.OBJECTID_FILTER]           = 'rangeFilter';
PARAM_CODEC[PARAM.PRIORITY_FILTER]           = 'rangeFilter';
PARAM_CODEC[PARAM.OBJECT_PROPERTY_FILTER]    = 'propertyFilter';
PARAM_CODEC[PARAM.TRACK_PROPERTY_FILTER]     = 'propertyFilter';
PARAM_CODEC[PARAM.NEW_GROUP_REQUEST]         = 'varint';
PARAM_CODEC[PARAM.TRACK_NAMESPACE_PREFIX]    = 'namespace';
PARAM_CODEC[PARAM.INCLUDE_PROPERTIES]        = 'uint8';

// § Control Message Parameters: a type may appear once per message,
// unless its definition allows more — AUTHORIZATION_TOKEN (several
// distinct tokens) and the Range Filters (one per SetID).
var PARAM_REPEATABLE = {};
[PARAM.AUTHORIZATION_TOKEN, PARAM.SUBGROUP_FILTER, PARAM.OBJECTID_FILTER, PARAM.PRIORITY_FILTER,
 PARAM.OBJECT_PROPERTY_FILTER, PARAM.TRACK_PROPERTY_FILTER].forEach(function (t) { PARAM_REPEATABLE[t] = true; });

// Which parameters each message may carry ("The parameters that can
// appear in X are …"). REQUEST_UPDATE and REQUEST_OK depend on the
// request; here they get the union, and the session checks the request's
// own list (PARAMS_FOR). One deliberate widening: SUBSCRIBE_TRACKS also
// takes the subscription parameters its text allows ("Any Parameter that
// can be specified on a Subscription … is valid in SUBSCRIBE_TRACKS") and
// that joining needs (LOCATION_FILTER, FILL_PARAMETERS), which its list
// leaves out.
var P = PARAM;
var OBJECT_FILTERS_LIST = [P.SUBGROUP_FILTER, P.OBJECTID_FILTER, P.PRIORITY_FILTER, P.OBJECT_PROPERTY_FILTER];
var SUBSCRIBE_PARAMS = [P.OBJECT_DELIVERY_TIMEOUT, P.AUTHORIZATION_TOKEN, P.RENDEZVOUS_TIMEOUT,
  P.SUBGROUP_DELIVERY_TIMEOUT, P.FORWARD, P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER, P.GROUP_ORDER,
  P.FILL_PARAMETERS, P.NEW_GROUP_REQUEST, P.INCLUDE_PROPERTIES].concat(OBJECT_FILTERS_LIST);

/** The parameters a request's REQUEST_UPDATE / REQUEST_OK may carry (§ REQUEST_UPDATE, § REQUEST_OK). */
var PARAMS_FOR = {
  update: {
    subscription: [P.OBJECT_DELIVERY_TIMEOUT, P.AUTHORIZATION_TOKEN, P.SUBGROUP_DELIVERY_TIMEOUT, P.FORWARD,
      P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER, P.FILL_PARAMETERS, P.NEW_GROUP_REQUEST].concat(OBJECT_FILTERS_LIST),
    fetch: [P.AUTHORIZATION_TOKEN, P.SUBSCRIBER_PRIORITY],
    publishNamespace: [P.AUTHORIZATION_TOKEN],
    subscribeNamespace: [P.AUTHORIZATION_TOKEN, P.TRACK_NAMESPACE_PREFIX],
    subscribeTracks: [P.AUTHORIZATION_TOKEN, P.FORWARD, P.TRACK_PROPERTY_FILTER, P.TRACK_NAMESPACE_PREFIX],
  },
  ok: {
    publish: [P.EXPIRES],
    update: [P.EXPIRES, P.LARGEST_OBJECT],
    // The text says TRACK_STATUS_OK carries what SUBSCRIBE_OK would; the
    // list says LARGEST_OBJECT only. We send that; we accept EXPIRES too.
    trackStatus: [P.LARGEST_OBJECT, P.EXPIRES],
    subscribeNamespace: [P.EXPIRES],
    subscribeTracks: [P.EXPIRES],
    publishNamespace: [P.EXPIRES],
  },
  fill: [P.FILL_TIMEOUT, P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER, P.GROUP_ORDER].concat(OBJECT_FILTERS_LIST),
};

var PARAMS_ALLOWED = {};
PARAMS_ALLOWED[MSG.SUBSCRIBE] = SUBSCRIBE_PARAMS;
PARAMS_ALLOWED[MSG.SUBSCRIBE_OK] = [P.EXPIRES, P.LARGEST_OBJECT];
PARAMS_ALLOWED[MSG.PUBLISH] = [P.OBJECT_DELIVERY_TIMEOUT, P.AUTHORIZATION_TOKEN, P.SUBGROUP_DELIVERY_TIMEOUT,
  P.EXPIRES, P.LARGEST_OBJECT, P.FORWARD, P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER, P.GROUP_ORDER];
PARAMS_ALLOWED[MSG.PUBLISH_STATE_NOTIFY] = [P.LARGEST_OBJECT, P.FORWARD, P.LOCATION_FILTER];
PARAMS_ALLOWED[MSG.FETCH] = [P.AUTHORIZATION_TOKEN, P.FILL_TIMEOUT, P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER,
  P.GROUP_ORDER, P.INCLUDE_PROPERTIES].concat(OBJECT_FILTERS_LIST);
PARAMS_ALLOWED[MSG.FETCH_OK] = [];
PARAMS_ALLOWED[MSG.TRACK_STATUS] = [P.AUTHORIZATION_TOKEN, P.INCLUDE_PROPERTIES];
PARAMS_ALLOWED[MSG.PUBLISH_NAMESPACE] = [P.AUTHORIZATION_TOKEN];
PARAMS_ALLOWED[MSG.SUBSCRIBE_NAMESPACE] = [P.AUTHORIZATION_TOKEN];
PARAMS_ALLOWED[MSG.SUBSCRIBE_TRACKS] = SUBSCRIBE_PARAMS.filter(function (t) { return t !== P.RENDEZVOUS_TIMEOUT; })
  .concat([P.TRACK_PROPERTY_FILTER]);
PARAMS_ALLOWED[MSG.REQUEST_UPDATE] = [];
PARAMS_ALLOWED[MSG.REQUEST_OK] = [];
Object.keys(PARAMS_FOR.update).forEach(function (k) { PARAMS_ALLOWED[MSG.REQUEST_UPDATE] = PARAMS_ALLOWED[MSG.REQUEST_UPDATE].concat(PARAMS_FOR.update[k]); });
Object.keys(PARAMS_FOR.ok).forEach(function (k) { PARAMS_ALLOWED[MSG.REQUEST_OK] = PARAMS_ALLOWED[MSG.REQUEST_OK].concat(PARAMS_FOR.ok[k]); });

/** The first parameter of `params` not in `allowed`, or null. */
function disallowedParam(params, allowed) {
  for (var i = 0; i < (params || []).length; i++) if (allowed.indexOf(params[i].type) < 0) return params[i].type;
  return null;
}

// Repeats, and parameters a message may not carry. `fail` makes the error
// (a PROTOCOL_VIOLATION when parsing, an input error when building).
function checkParamList(params, allowed, where, fail) {
  var seen = {};
  for (var i = 0; i < params.length; i++) {
    var t = params[i].type;
    if (seen[t] && !PARAM_REPEATABLE[t]) throw fail('parameter 0x' + Number(t).toString(16) + ' repeated in ' + where);
    seen[t] = true;
    if (allowed && allowed.indexOf(t) < 0) throw fail('parameter 0x' + Number(t).toString(16) + ' is not allowed in ' + where);
  }
}

// § each parameter's definition: values outside the allowed range close
// the session with PROTOCOL_VIOLATION.
function checkParamValue(type, v, fail) {
  if ((type === PARAM.FORWARD || type === PARAM.INCLUDE_PROPERTIES) && v !== 0 && v !== 1) {
    throw fail((type === PARAM.FORWARD ? 'FORWARD' : 'INCLUDE_PROPERTIES') + ' must be 0 or 1');
  }
  if (type === PARAM.GROUP_ORDER && v !== GROUP_ORDER.ASCENDING && v !== GROUP_ORDER.DESCENDING) {
    throw fail('GROUP_ORDER must be 1 or 2');
  }
}

// § Track Properties whose values are bounded.
function checkTrackProperties(props) {
  var all = allProperties(props);
  for (var i = 0; i < all.length; i++) {
    var p = all[i], v = p.value;
    if (p.type === PROPERTY.DEFAULT_PUBLISHER_PRIORITY && v > 255) throw violation('DEFAULT_PUBLISHER_PRIORITY above 255');
    if (p.type === PROPERTY.DEFAULT_PUBLISHER_GROUP_ORDER && v !== 1 && v !== 2) throw violation('DEFAULT_PUBLISHER_GROUP_ORDER must be 1 or 2');
    if (p.type === PROPERTY.DYNAMIC_GROUPS && v !== 0 && v !== 1) throw violation('DYNAMIC_GROUPS must be 0 or 1');
  }
}
var TRACK_PROPERTY_MESSAGES = {};
[MSG.SUBSCRIBE_OK, MSG.PUBLISH, MSG.FETCH_OK, MSG.REQUEST_OK].forEach(function (t) { TRACK_PROPERTY_MESSAGES[t] = true; });

// § LOCATION_FILTER Parameter — filter types.
var LOCATION_FILTER = {
  NONE:                 0x00,
  RELATIVE_START_GROUP: 0x01,  // StartGroup groups before the Next Group
  START:                0x02,  // StartGroup, StartObject
  START_END_GROUP:      0x03,  // + EndGroupDelta
  START_END_OBJECT:     0x04,  // + EndObject
  NEXT_OBJECT:          0x05,
};

// § GROUP_ORDER Parameter.
var GROUP_ORDER = { ASCENDING: 0x1, DESCENDING: 0x2 };

// § Token structure — Alias Type.
var TOKEN_ALIAS = { DELETE: 0x0, REGISTER: 0x1, USE_ALIAS: 0x2, USE_VALUE: 0x3 };

// § IANA "Properties" (Track and Object). The LOC entries are the
// provisional registrations listed in the same table; they share the
// type space, so they live here rather than only in loc.js.
var PROPERTY = {
  OBJECT_DELIVERY_TIMEOUT:       0x02,
  MAX_CACHE_DURATION:            0x04,
  SUBGROUP_DELIVERY_TIMEOUT:     0x06,
  TIMESCALE:                     0x08,  // LOC
  VIDEO_FRAME_MARKING:           0x09,  // LOC
  ENCRYPTED_LIST:                0x0A,  // secure-objects
  IMMUTABLE_PROPERTIES:          0x0B,
  AUDIO_LEVEL:                   0x0C,  // LOC
  VIDEO_CONFIG:                  0x0D,  // LOC
  DEFAULT_PUBLISHER_PRIORITY:    0x0E,
  AUDIO_CONFIG:                  0x0F,  // LOC
  TIMESTAMP:                     0x10,  // LOC
  DEFAULT_PUBLISHER_GROUP_ORDER: 0x22,
  DYNAMIC_GROUPS:                0x30,
  PADDING:                       0x32,  // secure-objects
  PRIOR_GROUP_ID_GAP:            0x3C,
  PRIOR_OBJECT_ID_GAP:           0x3E,
};

// § Object Status. Only NORMAL may carry a payload or properties.
var OBJECT_STATUS = { NORMAL: 0x0, END_OF_GROUP: 0x3, END_OF_TRACK: 0x4 };

// § Session Termination Error Codes.
var SESSION_ERROR = {
  NO_ERROR:                   0x0,
  INTERNAL_ERROR:             0x1,
  UNAUTHORIZED:               0x2,
  PROTOCOL_VIOLATION:         0x3,
  INVALID_REQUEST_ID:         0x4,
  DUPLICATE_TRACK_ALIAS:      0x5,
  KEY_VALUE_FORMATTING_ERROR: 0x6,
  INVALID_PATH:               0x8,
  MALFORMED_PATH:             0x9,
  GOAWAY_TIMEOUT:             0x10,
  CONTROL_MESSAGE_TIMEOUT:    0x11,
  DATA_STREAM_TIMEOUT:        0x12,
  AUTH_TOKEN_CACHE_OVERFLOW:  0x13,
  DUPLICATE_AUTH_TOKEN_ALIAS: 0x14,
  MALFORMED_AUTH_TOKEN:       0x16,
  UNKNOWN_AUTH_TOKEN_ALIAS:   0x17,
  EXPIRED_AUTH_TOKEN:         0x18,
  INVALID_AUTHORITY:          0x19,
  MALFORMED_AUTHORITY:        0x1A,
  TOO_MANY_REQUEST_UPDATES:   0x1B,
};

// § Request Error Codes (REQUEST_ERROR).
var REQUEST_ERROR = {
  INTERNAL_ERROR:        0x0,
  UNAUTHORIZED:          0x1,
  TIMEOUT:               0x2,
  NOT_SUPPORTED:         0x3,
  MALFORMED_AUTH_TOKEN:  0x4,
  EXPIRED_AUTH_TOKEN:    0x5,
  GOING_AWAY:            0x6,
  EXCESSIVE_LOAD:        0x9,
  DOES_NOT_EXIST:        0x10,
  INVALID_RANGE:         0x11,
  MALFORMED_TRACK:       0x12,
  UNINTERESTED:          0x20,
  PREFIX_OVERLAP:        0x30,
  NAMESPACE_TOO_LARGE:   0x31,
  UNSUPPORTED_EXTENSION: 0x33,
  REDIRECT:              0x34,
  CONFLICTING_FILTERS:   0x35,
  INVALID_FILTER:        0x36,
};

// § PUBLISH_DONE Codes.
var PUBLISH_DONE = {
  INTERNAL_ERROR:  0x0,
  UNAUTHORIZED:    0x1,
  TRACK_ENDED:     0x2,
  GOING_AWAY:      0x4,
  TOO_FAR_BEHIND:  0x5,
  EXPIRED:         0x6,
  UPDATE_FAILED:   0x8,
  EXCESSIVE_LOAD:  0x9,
  MALFORMED_TRACK: 0x12,
};

// § Stream Reset Error Codes (RESET_STREAM / STOP_SENDING on data streams).
var STREAM_RESET = {
  INTERNAL_ERROR:        0x0,
  CANCELLED:             0x1,
  DELIVERY_TIMEOUT:      0x2,
  SESSION_CLOSED:        0x3,
  GOING_AWAY:            0x4,
  TOO_FAR_BEHIND:        0x5,
  UNKNOWN_OBJECT_STATUS: 0x6,
  EXPIRED_AUTH_TOKEN:    0x7,
  EXCESSIVE_LOAD:        0x9,
  MALFORMED_TRACK:       0x12,
};

// § Object Datagram — Type Flags bits.
var DATAGRAM_FLAG = {
  PROPERTIES:       0x01,
  END_OF_GROUP:     0x02,
  ZERO_OBJECT_ID:   0x04,
  DEFAULT_PRIORITY: 0x08,
  STATUS:           0x20,
};
var DATAGRAM_KNOWN_BITS = 0x2F;   // bit 0x10 is reserved and must be 0

// § Subgroup Header — Type Flags bits. Bit 0x10 is always set; it is
// what tells a SUBGROUP_HEADER apart from the other uni stream types.
var SUBGROUP_FLAG = {
  PROPERTIES:       0x01,
  SUBGROUP_ID_MASK: 0x06,   // (flags & 0x06) >> 1 → mode 0..2
  END_OF_GROUP:     0x08,
  MARKER:           0x10,
  DEFAULT_PRIORITY: 0x20,
  FIRST_OBJECT:     0x40,
};

// SUBGROUP_ID_MODE values.
var SUBGROUP_ID_MODE = {
  ZERO:         0,  // Subgroup ID absent, equals 0
  FIRST_OBJECT: 1,  // absent, equals the first Object ID on the stream
  PRESENT:      2,  // carried in the header
};

// § Limits.
var LIMITS = {
  MAX_CONTROL_MESSAGE:  0xFFFF,  // Length is 16 bits
  MAX_KVP_VALUE:        0xFFFF,  // odd-type value length
  MAX_NAMESPACE_FIELDS: 32,
  MAX_FULL_TRACK_NAME:  4096,
  MAX_REASON_PHRASE:    1024,
  MAX_GOAWAY_URI:       8192,    // § GOAWAY: New Session URI
};


// ═══════════════════════════════════════════════════════════════════
//  Errors
// ═══════════════════════════════════════════════════════════════════
//
// .code is the SESSION_ERROR the receiver must close with. Builders
// throw the same error type for bad input so the caller gets one shape.

function MoqtWireError(message, code) {
  var err = new Error('moqt wire: ' + message);
  err.name = 'MoqtWireError';
  err.code = (code === undefined) ? SESSION_ERROR.PROTOCOL_VIOLATION : code;
  return err;
}

function violation(message) {
  return MoqtWireError(message, SESSION_ERROR.PROTOCOL_VIOLATION);
}

function kvFormatError(message) {
  return MoqtWireError(message, SESSION_ERROR.KEY_VALUE_FORMATTING_ERROR);
}

function inputError(message) {
  // Our own caller passed something that cannot be encoded. Not a peer
  // problem, so INTERNAL_ERROR rather than PROTOCOL_VIOLATION.
  return MoqtWireError(message, SESSION_ERROR.INTERNAL_ERROR);
}

// Thrown inside readers when an unbounded buffer runs out. Never escapes
// a parseX function — it turns into `return null`.
var NEED_MORE = { needMore: true };


// ═══════════════════════════════════════════════════════════════════
//  64-bit unsigned helpers
// ═══════════════════════════════════════════════════════════════════
//
// Values travel as Number while they are safe and as BigInt beyond.
// These helpers keep that rule in one place so no caller has to mix
// the two types by hand.

var MAX_SAFE = Number.MAX_SAFE_INTEGER;
var BIG_MAX_SAFE = BigInt(MAX_SAFE);
var BIG_U64_MAX = (BigInt(1) << BigInt(64)) - BigInt(1);

function normalize(big) {
  return big <= BIG_MAX_SAFE ? Number(big) : big;
}

function checkU64(v, what) {
  if (typeof v === 'number') {
    if (v >= 0 && v <= MAX_SAFE && Math.floor(v) === v) return v;
    throw inputError(what + ' must be an unsigned integer (got ' + v + ')');
  }
  if (typeof v === 'bigint') {
    if (v >= BigInt(0) && v <= BIG_U64_MAX) return normalize(v);
    throw inputError(what + ' is outside the 64-bit range');
  }
  throw inputError(what + ' must be a number or bigint (got ' + typeof v + ')');
}

function cmpU64(a, b) {
  if (typeof a === 'number' && typeof b === 'number') return a < b ? -1 : (a > b ? 1 : 0);
  var x = BigInt(a), y = BigInt(b);
  return x < y ? -1 : (x > y ? 1 : 0);
}

// a + b, or null when the sum leaves the 64-bit range.
function addU64(a, b) {
  if (typeof a === 'number' && typeof b === 'number' && a + b <= MAX_SAFE) return a + b;
  var s = BigInt(a) + BigInt(b);
  return s > BIG_U64_MAX ? null : normalize(s);
}

// a - b, caller guarantees a >= b.
function subU64(a, b) {
  if (typeof a === 'number' && typeof b === 'number') return a - b;
  return normalize(BigInt(a) - BigInt(b));
}


// ═══════════════════════════════════════════════════════════════════
//  Variable-length integers (§ Variable-Length Integers)
// ═══════════════════════════════════════════════════════════════════
//
// NOT the QUIC varint. MOQT counts the leading 1 bits of the first byte:
//
//   0xxxxxxx                       1 byte   7 bits
//   10xxxxxx +1                    2 bytes  14 bits
//   110xxxxx +2                    3 bytes  21 bits
//   ...
//   11111110 +7                    8 bytes  56 bits
//   11111111 +8                    9 bytes  64 bits
//
// Non-minimal encodings are legal on receive (0x8025 == 0x25 == 37), so
// the parser never rejects them. The builder always writes the shortest.

var BIG_2_56 = BigInt(1) << BigInt(56);

// Size of an already-validated value (Number ≤ 2^53-1, or BigInt above).
// Every safe Number fits in 8 bytes, so 9 is reached only via BigInt.
function sizeOf(v) {
  if (typeof v === 'number') {
    if (v < 0x80) return 1;
    if (v < 0x4000) return 2;
    if (v < 0x200000) return 3;
    if (v < 0x10000000) return 4;
    if (v < 34359738368) return 5;       // 2^35
    if (v < 4398046511104) return 6;     // 2^42
    if (v < 562949953421312) return 7;   // 2^49
    return 8;
  }
  return v < BIG_2_56 ? 8 : 9;
}

function varintSize(v) {
  return sizeOf(checkU64(v, 'varint'));
}

// Writes an already-validated value of known size at `off`.
// Sizes 1-4 fit 32-bit bit ops and cover nearly every real field.
function writeVarintAt(buf, off, v, len) {
  var i;
  switch (len) {
    case 1: buf[off] = v; return;
    case 2: buf[off] = 0x80 | (v >>> 8); buf[off + 1] = v & 0xFF; return;
    case 3: buf[off] = 0xC0 | (v >>> 16); buf[off + 1] = (v >>> 8) & 0xFF; buf[off + 2] = v & 0xFF; return;
    case 4: buf[off] = 0xE0 | (v >>> 24); buf[off + 1] = (v >>> 16) & 0xFF;
            buf[off + 2] = (v >>> 8) & 0xFF; buf[off + 3] = v & 0xFF; return;
  }
  if (len === 9) {
    buf[off] = 0xFF;
    var b9 = v;   // always a BigInt here
    for (i = 8; i >= 1; i--) { buf[off + i] = Number(b9 & BigInt(0xFF)); b9 >>= BigInt(8); }
    return;
  }
  if (typeof v === 'number') {
    var n = v;
    for (i = len - 1; i >= 0; i--) { buf[off + i] = n % 256; n = Math.floor(n / 256); }
  } else {
    var b = v;
    for (i = len - 1; i >= 0; i--) { buf[off + i] = Number(b & BigInt(0xFF)); b >>= BigInt(8); }
  }
  // Prefix: (len-1) ones then a zero, OR'd into the first byte.
  buf[off] |= (0xFF << (9 - len)) & 0xFF;
}

function buildVarint(v) {
  v = checkU64(v, 'varint');
  var len = sizeOf(v);
  var out = new Uint8Array(len);
  writeVarintAt(out, 0, v, len);
  return out;
}

function varintLengthFromFirstByte(b0) {
  if (b0 < 0x80) return 1;
  if (b0 < 0xC0) return 2;
  if (b0 < 0xE0) return 3;
  if (b0 < 0xF0) return 4;
  if (b0 < 0xF8) return 5;
  if (b0 < 0xFC) return 6;
  if (b0 < 0xFE) return 7;
  if (b0 < 0xFF) return 8;
  return 9;
}

// Raw decode; caller has checked that `len` bytes are available.
function readVarintAt(bytes, off, len) {
  if (len === 1) return bytes[off];
  if (len === 2) return ((bytes[off] & 0x3F) << 8) | bytes[off + 1];
  var i;
  if (len <= 7) {
    // At most 49 value bits — always exact in a double.
    var v = bytes[off] & (0xFF >> len);
    for (i = 1; i < len; i++) v = v * 256 + bytes[off + i];
    return v;
  }
  // 8 bytes: first byte is all prefix, 7 value bytes (56 bits).
  // 9 bytes: first byte is all prefix, 8 value bytes (64 bits).
  var big = BigInt(0);
  for (i = 1; i < len; i++) big = (big << BigInt(8)) | BigInt(bytes[off + i]);
  return normalize(big);
}

function parseVarint(bytes, offset) {
  offset = offset || 0;
  if (offset >= bytes.length) return null;
  var len = varintLengthFromFirstByte(bytes[offset]);
  if (offset + len > bytes.length) return null;
  return { value: readVarintAt(bytes, offset, len), bytesRead: len };
}


// ═══════════════════════════════════════════════════════════════════
//  Writer / Reader (internal)
// ═══════════════════════════════════════════════════════════════════
//
// Error labels (`what`) are always constant strings: they are only read
// when something throws, so building them per call would be pure waste.
//
// Writer writes straight into one growable buffer: no per-field
// allocations, no join at the end. Each buildX makes its own Writer
// sized for the common case, so nothing is shared between calls.
//
// Length-prefixed blocks whose size is unknown up front (properties,
// tokens, filters, FILL_PARAMETERS) use beginLength()/endLength(): one
// byte is reserved, the content is written, and if the length needs a
// longer varint the content is shifted right in place. Lengths here are
// almost always < 128, so the shift practically never happens, and the
// encoding stays minimal.
//
// Reader walks a [pos, end) window. In "bounded" mode (inside a control
// message whose Length we already have) running short means the peer
// lied about the length → PROTOCOL_VIOLATION. In unbounded mode (a stream
// still filling up) running short means "wait for more" → NEED_MORE.

// Typed arrays up to 64 bytes live on the V8 heap and cost ~40 ns;
// larger ones get an external backing store and cost 20-50x more. So
// the default capacity stays at 64 and only grows when content needs it.
var WRITER_INLINE = 64;

function Writer(capacity) {
  this.buf = new Uint8Array(capacity || WRITER_INLINE);
  this.pos = 0;
}

Writer.prototype.ensure = function (n) {
  var need = this.pos + n;
  if (need <= this.buf.length) return;
  var cap = this.buf.length * 2;
  while (cap < need) cap *= 2;
  var nb = new Uint8Array(cap);
  nb.set(this.buf);   // whole buffer: subarray() on a small one is costly, see finish()
  this.buf = nb;
};

Writer.prototype.varint = function (v, what) {
  v = checkU64(v, what || 'varint');
  var len = sizeOf(v);
  this.ensure(len);
  writeVarintAt(this.buf, this.pos, v, len);
  this.pos += len;
};

Writer.prototype.u8 = function (v, what) {
  if (typeof v !== 'number' || !(v >= 0 && v <= 255) || (v | 0) !== v) {
    throw inputError((what || 'uint8') + ' must be 0..255 (got ' + v + ')');
  }
  this.ensure(1);
  this.buf[this.pos++] = v;
};

Writer.prototype.bytes = function (b) {
  if (!b.length) return;
  this.ensure(b.length);
  this.buf.set(b, this.pos);
  this.pos += b.length;
};

// vi64 length + bytes.
Writer.prototype.lenBytes = function (b) {
  this.varint(b.length, 'length');
  this.bytes(b);
};

// vi64 length + value, where value is bytes or a string. A string is
// UTF-8 encoded straight into the buffer (encodeInto), so no temporary
// array is created. Returns the byte length written.
Writer.prototype.lenValue = function (v, what, max) {
  if (typeof v !== 'string') {
    var b = toBytes(v, what);
    if (max !== undefined && b.length > max) throw inputError(what + ' longer than ' + max + ' bytes');
    this.lenBytes(b);
    return b.length;
  }
  var at = this.beginLength();
  var start = this.pos;
  this.ensure(v.length * 3);               // UTF-8 worst case
  var buf = this.buf, i, c;
  // ASCII fast path — names, namespaces and URIs almost always are.
  for (i = 0; i < v.length; i++) {
    c = v.charCodeAt(i);
    if (c >= 0x80) break;
    buf[start + i] = c;
  }
  if (i === v.length) {
    this.pos = start + i;
  } else {
    this.pos = start + textEncoder.encodeInto(v, buf.subarray(start)).written;
  }
  var n = this.pos - start;
  this.endLength(at, max, what);
  return n;
};

Writer.prototype.beginLength = function () {
  this.ensure(1);
  return this.pos++;
};

Writer.prototype.endLength = function (at, max, what) {
  var len = this.pos - at - 1;
  if (max !== undefined && len > max) throw inputError((what || 'block') + ' longer than ' + max + ' bytes');
  var size = sizeOf(len);
  if (size > 1) {
    this.ensure(size - 1);
    this.buf.copyWithin(at + size, at + 1, this.pos);
    this.pos += size - 1;
  }
  writeVarintAt(this.buf, at, len, size);
};

// The result. A small (on-heap) buffer is trimmed with slice(): calling
// subarray() on it would force V8 to move its storage off-heap, which
// costs ~15x more than copying a few dozen bytes. A large buffer is
// already off-heap, so there a subarray view is the cheap option.
Writer.prototype.finish = function () {
  if (this.pos === this.buf.length) return this.buf;
  if (this.buf.length <= WRITER_INLINE) return this.buf.slice(0, this.pos);
  return this.buf.subarray(0, this.pos);
};


function Reader(bytes, start, end, bounded) {
  this.bytes = bytes;
  this.pos = start;
  this.end = end;
  this.bounded = bounded;
}

Reader.prototype.short = function (what) {
  if (this.bounded) return violation(what + ' runs past the end of its container');
  return NEED_MORE;
};

Reader.prototype.remaining = function () { return this.end - this.pos; };

Reader.prototype.varint = function (what) {
  if (this.pos >= this.end) throw this.short(what || 'varint');
  var len = varintLengthFromFirstByte(this.bytes[this.pos]);
  if (this.pos + len > this.end) throw this.short(what || 'varint');
  var v = readVarintAt(this.bytes, this.pos, len);
  this.pos += len;
  return v;
};

// A varint that is a length or a count: must fit a Number to be usable
// as an index. A 2^60-byte length is a violation, not a BigInt.
Reader.prototype.size = function (what) {
  var v = this.varint(what);
  if (typeof v !== 'number') throw violation(what + ' is absurdly large');
  return v;
};

Reader.prototype.u8 = function (what) {
  if (this.pos >= this.end) throw this.short(what || 'uint8');
  return this.bytes[this.pos++];
};

Reader.prototype.u16 = function (what) {
  if (this.pos + 2 > this.end) throw this.short(what || 'uint16');
  var v = (this.bytes[this.pos] << 8) | this.bytes[this.pos + 1];
  this.pos += 2;
  return v;
};

// Zero-copy view. Payloads stay views into the received buffer; a caller
// that keeps one past the next read of that buffer should copy it.
Reader.prototype.take = function (n, what) {
  if (this.pos + n > this.end) throw this.short(what || 'bytes');
  var v = this.bytes.subarray(this.pos, this.pos + n);
  this.pos += n;
  return v;
};

Reader.prototype.lenBytes = function (what, max) {
  var n = this.size(what);
  if (max !== undefined && n > max) throw violation(what + ' longer than ' + max + ' bytes');
  return this.take(n, what);
};

// Child reader over the next n bytes; always bounded. In an unbounded
// parent a short buffer still means "wait", so check before bounding.
Reader.prototype.sub = function (n, what) {
  if (this.pos + n > this.end) throw this.short(what);
  var r = new Reader(this.bytes, this.pos, this.pos + n, true);
  this.pos += n;
  return r;
};

// Length-prefixed child reader.
Reader.prototype.lenSub = function (what) {
  return this.sub(this.size(what), what);
};

// Run fn(reader) over bytes[offset..]. NEED_MORE → null.
function runParse(bytes, offset, fn) {
  offset = offset || 0;
  var r = new Reader(bytes, offset, bytes.length, false);
  try {
    var value = fn(r);
    return { value: value, bytesRead: r.pos - offset };
  } catch (e) {
    if (e === NEED_MORE) return null;
    throw e;
  }
}


// ═══════════════════════════════════════════════════════════════════
//  Text
// ═══════════════════════════════════════════════════════════════════
//
// Names, namespaces and property values are bytes on the wire. Builders
// accept a string as shorthand (UTF-8); parsers always hand back bytes,
// because the draft does not promise the bytes are text.
// (TextEncoder/TextDecoder are stateless here — one instance each is
// just to avoid constructing them per call.)

var textEncoder = new TextEncoder();
var textDecoder = new TextDecoder();

function toBytes(v, what) {
  if (v instanceof Uint8Array) return v;
  if (typeof v === 'string') return textEncoder.encode(v);
  if (ArrayBuffer.isView(v)) return new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
  if (v instanceof ArrayBuffer) return new Uint8Array(v);
  throw inputError((what || 'value') + ' must be bytes or a string');
}

function toText(bytes) {
  return textDecoder.decode(bytes);
}


// ═══════════════════════════════════════════════════════════════════
//  Common structures (§ Notational Conventions and Common Structures)
// ═══════════════════════════════════════════════════════════════════

// ── Location {Group, Object} ──

function writeLocation(w, loc, what) {
  if (!loc) throw inputError(what + ' is required');
  w.varint(loc.group, what);
  w.varint(loc.object, what);
}

function readLocation(r) {
  return { group: r.varint('Location.Group'), object: r.varint('Location.Object') };
}

// ── Reason Phrase ──

function writeReason(w, text) {
  w.lenValue(text || '', 'reason phrase', LIMITS.MAX_REASON_PHRASE);
}

function readReason(r) {
  return toText(r.lenBytes('Reason Phrase', LIMITS.MAX_REASON_PHRASE));
}

// ── Track Namespace, Full Track Name ──
//
// The 4096-byte cap covers namespace + name together, so both writers
// and readers report the namespace byte count to the name step. A Full
// Track Name (namespace + name) appears in SUBSCRIBE, FETCH,
// TRACK_STATUS, PUBLISH, PUBLISH_SKIPPED and Redirect — one helper pair.

function writeNamespace(w, ns, what) {
  if (!Array.isArray(ns)) throw inputError(what + ' must be an array');
  if (ns.length > LIMITS.MAX_NAMESPACE_FIELDS) throw inputError(what + ' has more than 32 fields');
  w.varint(ns.length);
  var total = 0;
  for (var i = 0; i < ns.length; i++) {
    var n = w.lenValue(ns[i], what);
    if (!n) throw inputError(what + ' field ' + i + ' is empty');
    total += n;
  }
  if (total > LIMITS.MAX_FULL_TRACK_NAME) throw inputError(what + ' longer than 4096 bytes');
  return total;
}

// Returns the fields; `sizeOut.n` receives the namespace byte count.
function readNamespace(r, sizeOut) {
  var count = r.size('Track Namespace field count');
  if (count > LIMITS.MAX_NAMESPACE_FIELDS) throw violation('Track Namespace has more than 32 fields');
  var fields = new Array(count);
  var total = 0;
  for (var i = 0; i < count; i++) {
    var b = r.lenBytes('Track Namespace field', LIMITS.MAX_FULL_TRACK_NAME);
    if (!b.length) throw violation('empty Track Namespace field');
    total += b.length;
    if (total > LIMITS.MAX_FULL_TRACK_NAME) throw violation('Track Namespace longer than 4096 bytes');
    fields[i] = b;
  }
  if (sizeOut) sizeOut.n = total;
  return fields;
}

function writeFullTrackName(w, ns, name, what) {
  var nsBytes = writeNamespace(w, ns, what);
  w.lenValue(name === undefined ? '' : name, what, LIMITS.MAX_FULL_TRACK_NAME - nsBytes);
}

// Reads namespace + name into target.namespace / target.trackName.
function readFullTrackName(r, target) {
  var size = { n: 0 };
  target.namespace = readNamespace(r, size);
  var b = r.lenBytes('Track Name', LIMITS.MAX_FULL_TRACK_NAME);
  if (size.n + b.length > LIMITS.MAX_FULL_TRACK_NAME) throw violation('Full Track Name longer than 4096 bytes');
  target.trackName = b;
}


// ═══════════════════════════════════════════════════════════════════
//  Key-Value-Pairs (§ Key-Value-Pair Structure)
// ═══════════════════════════════════════════════════════════════════
//
// Used for Setup Options, Track Properties and Object Properties.
//
//   { Delta Type (vi64), [Length (vi64) — odd types only], Value }
//
// Even type → Value is one varint.  Odd type → Value is Length bytes.
// Types are delta-encoded, so the list must go out in ascending order;
// the same type may repeat (delta 0) — whether that is allowed is the
// property's business, not the wire's.
//
// In JS: [{ type, value }], value = Number|BigInt (even) or Uint8Array (odd).

// Lists are usually already in order (the caller wrote them that way),
// so check first and only pay for a sort when needed. Stable: equal
// types keep their relative order.
function inTypeOrder(list) {
  for (var i = 1; i < list.length; i++) {
    if (cmpU64(list[i - 1].type, list[i].type) > 0) {
      return list
        .map(function (item, j) { return { item: item, j: j }; })
        .sort(function (a, b) { return cmpU64(a.item.type, b.item.type) || (a.j - b.j); })
        .map(function (x) { return x.item; });
    }
  }
  return list;
}

function isOddType(t) {
  return typeof t === 'number' ? (t % 2) === 1 : (t & BigInt(1)) === BigInt(1);
}

function writeKvps(w, list, what) {
  if (!list || !list.length) return;
  var sorted = inTypeOrder(list);
  var prev = 0;
  for (var i = 0; i < sorted.length; i++) {
    var type = checkU64(sorted[i].type, what);
    w.varint(subU64(type, prev));
    prev = type;
    if (isOddType(type)) {
      w.lenValue(sorted[i].value, what, LIMITS.MAX_KVP_VALUE);
    } else {
      w.varint(sorted[i].value, what);
    }
  }
}

// Reads KVPs until the reader's window ends. The window always comes
// from a known length (object properties length, message length, ...).
function readKvps(r) {
  var list = [];
  var prev = 0;
  while (r.remaining() > 0) {
    var type = addU64(prev, r.varint('Key-Value-Pair delta type'));
    if (type === null) throw violation('Key-Value-Pair type exceeds 2^64-1');
    prev = type;
    var value;
    if (isOddType(type)) {
      value = r.lenBytes('Key-Value-Pair value', LIMITS.MAX_KVP_VALUE);
    } else {
      value = r.varint('Key-Value-Pair value');
    }
    list.push({ type: type, value: value });
  }
  return list;
}

function buildKeyValuePairs(list) {
  var w = new Writer();
  writeKvps(w, list, 'property');
  return w.finish();
}

// Parses exactly `length` bytes of KVPs starting at offset.
// ── Immutable Properties (§ Immutable Properties) and property lookup ──
//
// Property 0xB holds Key-Value-Pairs that relays may not touch. Its bytes
// are kept exactly as received (never re-encoded); what is inside is
// read on demand. Every lookup searches the mutable list, then the
// Immutable Properties ("processors MUST search both").

/** The bytes of an Immutable Properties value. */
function buildImmutable(props) {
  for (var i = 0; i < (props || []).length; i++) {
    if (props[i].type === PROPERTY.IMMUTABLE_PROPERTIES) throw inputError('Immutable Properties inside Immutable Properties');
  }
  return buildKeyValuePairs(props);
}

/** The properties inside an Immutable Properties value; throws MoqtWireError when they cannot be parsed. */
function parseImmutable(bytes) {
  return readKvps(new Reader(toBytes(bytes), 0, bytes.length, true));
}

var expanded = typeof WeakMap === 'function' ? new WeakMap() : null;

/**
 * A property list with the contents of its Immutable Properties after the
 * mutable ones (0xB itself left in). Contents that cannot be parsed are
 * left out here — that is a malformed track, for the validator to say.
 */
function allProperties(props) {
  if (!props || !props.length) return props || [];
  if (expanded && expanded.has(props)) return expanded.get(props);
  var out = props;
  for (var i = 0; i < props.length; i++) {
    if (props[i].type !== PROPERTY.IMMUTABLE_PROPERTIES || !(props[i].value instanceof Uint8Array)) continue;
    try { out = out.concat(parseImmutable(props[i].value)); } catch (e) { /* malformed: the validator reports it */ }
  }
  if (expanded) expanded.set(props, out);
  return out;
}

// Properties that may appear once per object (§ Immutable Properties,
// § Prior Group ID Gap, § Prior Object ID Gap).
var ONCE_PER_OBJECT = [PROPERTY.IMMUTABLE_PROPERTIES, PROPERTY.PRIOR_GROUP_ID_GAP, PROPERTY.PRIOR_OBJECT_ID_GAP];

/**
 * What makes a property list malformed (§ Immutable Properties, § Prior
 * Group/Object ID Gap): the reason, or null. Senders refuse to send it;
 * receivers treat the track as malformed.
 */
function propertyListProblem(props) {
  var seen = {}, i;
  for (i = 0; i < (props || []).length; i++) {
    var t = Number(props[i].type);
    if (ONCE_PER_OBJECT.indexOf(t) >= 0) {
      if (seen[t]) return 'property 0x' + t.toString(16) + ' more than once';
      seen[t] = true;
    }
    if (t === PROPERTY.IMMUTABLE_PROPERTIES) {
      var inner;
      try { inner = parseImmutable(props[i].value); } catch (e) { return 'Immutable Properties that cannot be parsed'; }
      for (var j = 0; j < inner.length; j++) {
        var it = Number(inner[j].type);
        if (it === PROPERTY.IMMUTABLE_PROPERTIES) return 'Immutable Properties inside Immutable Properties';
        if (ONCE_PER_OBJECT.indexOf(it) >= 0) {
          if (seen[it]) return 'property 0x' + it.toString(16) + ' more than once';
          seen[it] = true;
        }
      }
    }
  }
  return null;
}

/** The first value of `type`, mutable list first, then Immutable Properties; undefined when absent. */
function getProperty(props, type) {
  var all = allProperties(props);
  for (var i = 0; i < all.length; i++) if (cmpU64(all[i].type, type) === 0) return all[i].value;
  return undefined;
}

/** Every value of `type`, from both places. */
function getProperties(props, type) {
  var all = allProperties(props), out = [];
  for (var i = 0; i < all.length; i++) if (cmpU64(all[i].type, type) === 0) out.push(all[i].value);
  return out;
}

function parseKeyValuePairs(bytes, offset, length) {
  offset = offset || 0;
  if (length === undefined) length = bytes.length - offset;
  if (offset + length > bytes.length) return null;
  return { value: readKvps(new Reader(bytes, offset, offset + length, true)), bytesRead: length };
}


// ═══════════════════════════════════════════════════════════════════
//  Objects — rules shared by subgroup streams and datagrams
// ═══════════════════════════════════════════════════════════════════
//
// § Object Properties: { Properties Length (vi64), KVPs }.
// § Object Status: only Normal objects may carry a payload or properties.

function writeObjectProperties(w, props) {
  var at = w.beginLength();
  writeKvps(w, props, 'object property');
  w.endLength(at);
}

function readObjectProperties(r) {
  return readKvps(r.lenSub('Object Properties'));
}

// `fail` is inputError on build, violation on parse.
// § Object Status: 0x0, 0x3, 0x4 only ("Any other value SHOULD be treated
// as a protocol error"); only Normal carries a payload or properties.
function checkObjectRules(status, payloadLength, propCount, fail) {
  if (status === OBJECT_STATUS.NORMAL) return;
  if (status !== OBJECT_STATUS.END_OF_GROUP && status !== OBJECT_STATUS.END_OF_TRACK) {
    throw fail('unknown Object Status 0x' + Number(status).toString(16));
  }
  if (payloadLength) throw fail('only Normal objects may carry a payload');
  if (propCount) throw fail('only Normal objects may carry properties');
}


// ═══════════════════════════════════════════════════════════════════
//  Token (§ Authorization Token)
// ═══════════════════════════════════════════════════════════════════
//
//   { Alias Type, [Token Alias], [Token Type], [Token Value — rest] }
//
//   DELETE / USE_ALIAS → alias only
//   REGISTER           → alias, type, value
//   USE_VALUE          → type, value
//
// Always inside a known length (a parameter or a setup option), so the
// value is "whatever is left". A malformed token is a
// KEY_VALUE_FORMATTING_ERROR, not a plain violation.

function writeToken(w, tok) {
  if (!tok || typeof tok !== 'object') throw inputError('token must be an object');
  var at = tok.aliasType;
  w.varint(at, 'token aliasType');
  if (at === TOKEN_ALIAS.DELETE || at === TOKEN_ALIAS.USE_ALIAS) {
    w.varint(tok.alias, 'token alias');
    return;
  }
  if (at === TOKEN_ALIAS.REGISTER) w.varint(tok.alias, 'token alias');
  else if (at !== TOKEN_ALIAS.USE_VALUE) throw inputError('unknown token aliasType ' + at);
  w.varint(tok.tokenType || 0, 'token type');
  w.bytes(toBytes(tok.value || EMPTY, 'token value'));
}

function readToken(r) {
  try {
    var at = r.varint('Token Alias Type');
    var tok = { aliasType: at };
    if (at === TOKEN_ALIAS.DELETE || at === TOKEN_ALIAS.USE_ALIAS) {
      tok.alias = r.varint('Token Alias');
      if (r.remaining()) throw kvFormatError('trailing bytes after token alias');
      return tok;
    }
    if (at === TOKEN_ALIAS.REGISTER) tok.alias = r.varint('Token Alias');
    else if (at !== TOKEN_ALIAS.USE_VALUE) throw kvFormatError('unknown token Alias Type ' + at);
    tok.tokenType = r.varint('Token Type');
    tok.value = r.take(r.remaining(), 'Token Value');
    return tok;
  } catch (e) {
    if (e && e.name === 'MoqtWireError' && e.code === SESSION_ERROR.PROTOCOL_VIOLATION) {
      throw kvFormatError('malformed token: ' + e.message);
    }
    throw e;
  }
}

var EMPTY = new Uint8Array(0);

function buildToken(tok) {
  var w = new Writer();
  writeToken(w, tok);
  return w.finish();
}

function parseToken(bytes, offset, length) {
  offset = offset || 0;
  if (length === undefined) length = bytes.length - offset;
  return { value: readToken(new Reader(bytes, offset, offset + length, true)), bytesRead: length };
}


// ═══════════════════════════════════════════════════════════════════
//  Range filters (§ Range Filter Structure)
// ═══════════════════════════════════════════════════════════════════
//
//   { Length, [SetID (8)], [Property Type — property filters only], [Range ...] }
//
// Length 0 means "no filter" (removes it in REQUEST_UPDATE) → value null.
// Ranges are delta-encoded on the wire; in JS they are absolute and
// inclusive: [{ start, end }]. The last range may omit `end` (open-ended).
//
//   ranges 3-5, 10-15  ⇄  Start=3 End=2 Start=5 End=5

function writeRangeFilter(w, f, withPropertyType) {
  if (f === null) { w.varint(0); return; }
  var at = w.beginLength();
  w.u8(f.setId || 0, 'setId');
  if (withPropertyType) {
    var pt = checkU64(f.propertyType, 'propertyType');
    if (isOddType(pt)) throw inputError('property filters only work on even (integer) property types');
    w.varint(pt);
  }
  var ranges = f.ranges || [];
  var prevEnd = 0;
  for (var i = 0; i < ranges.length; i++) {
    var start = checkU64(ranges[i].start, 'range start');
    if (cmpU64(start, prevEnd) < 0) throw inputError('ranges must be ascending and non-overlapping');
    w.varint(subU64(start, prevEnd));
    if (ranges[i].end === undefined || ranges[i].end === null) {
      if (i !== ranges.length - 1) throw inputError('only the last range may be open-ended');
      break;
    }
    var end = checkU64(ranges[i].end, 'range end');
    if (cmpU64(end, start) < 0) throw inputError('range end before start');
    w.varint(subU64(end, start));
    prevEnd = end;
  }
  w.endLength(at);
}

function readRangeFilter(r, withPropertyType) {
  var len = r.size('range filter length');
  if (len === 0) return null;
  var s = r.sub(len, 'range filter');
  // A value the draft answers with REQUEST_ERROR INVALID_FILTER (not a
  // session error) is marked `invalid` here and refused by the session.
  var f = { setId: s.u8('SetID') };
  if (withPropertyType) {
    f.propertyType = s.varint('Property Type');
    if (isOddType(f.propertyType)) f.invalid = 'property filters need an even (integer) property type';
  }
  f.ranges = [];
  var prevEnd = 0;
  while (s.remaining() > 0) {
    var start = addU64(prevEnd, s.varint('Range Start'));
    if (start === null) { f.invalid = 'range start exceeds 2^64-1'; break; }
    if (s.remaining() === 0) { f.ranges.push({ start: start }); break; }
    var end = addU64(start, s.varint('Range End'));
    if (end === null) { f.invalid = 'range end exceeds 2^64-1'; break; }
    f.ranges.push({ start: start, end: end });
    prevEnd = end;
  }
  return f;
}


// ═══════════════════════════════════════════════════════════════════
//  Message Parameters (§ Control Message Parameters)
// ═══════════════════════════════════════════════════════════════════
//
//   Number of Parameters (vi64), then { Type Delta (vi64), Value } ...
//
// In JS: [{ type, value }], value shape depends on the parameter:
//
//   varint          Number|BigInt
//   uint8           Number
//   location        { group, object }
//   token           { aliasType, alias?, tokenType?, value? }
//   locationFilter  { filterType, startGroup?, startObject?, endGroupDelta?, endObject? }
//   rangeFilter     { setId, ranges } | null
//   propertyFilter  { setId, propertyType, ranges } | null
//   namespace       [bytes, ...]
//   fill            [{ type, value }, ...]   (nested parameters)
//
// FILL_PARAMETERS: the draft says its bytes are "encoded as if they were
// Parameters for a separate message". We read that as the full block,
// count included (Number of Parameters + Parameters) — moq-dev/moq does
// the same.
//
// LOCATION_FILTER: draft-22 switched to an explicit Location Filter Type
// with no length prefix (changelog "Since draft-21"). moq-dev/moq still
// sends the draft-20 length-inferred form under moqt-22; we follow the
// draft.
//
// The wire layer keeps parameters as a list, not a map, because range
// filters legitimately repeat. Which parameters a message may carry and
// which may repeat is checked by the session, which knows the context.

var LOCATION_FILTER_FIELDS = [
  [],
  ['startGroup'],
  ['startGroup', 'startObject'],
  ['startGroup', 'startObject', 'endGroupDelta'],
  ['startGroup', 'startObject', 'endGroupDelta', 'endObject'],
  [],
];

// § Location Filter: "If StartGroup + EndGroupDelta exceeds 2^64 - 1, the
// endpoint MUST close the session with a PROTOCOL_VIOLATION."
function endGroupOverflows(f) {
  if (f.endGroupDelta === undefined || f.startGroup === undefined) return false;
  if (typeof f.startGroup === 'number' && typeof f.endGroupDelta === 'number' && f.startGroup + f.endGroupDelta <= MAX_SAFE) return false;
  return BigInt(f.startGroup) + BigInt(f.endGroupDelta) > BIG_U64_MAX;
}

function writeParamValue(w, type, value) {
  var i, at;
  switch (PARAM_CODEC[type]) {
    case 'varint':   w.varint(value, 'parameter value'); return;
    case 'uint8':    w.u8(value, 'parameter value'); return;
    case 'location': writeLocation(w, value, 'parameter location'); return;
    case 'token':
      at = w.beginLength(); writeToken(w, value); w.endLength(at); return;
    case 'locationFilter': {
      var fields = value ? LOCATION_FILTER_FIELDS[value.filterType] : null;
      if (!fields) throw inputError('unknown location filter type ' + (value && value.filterType));
      if (endGroupOverflows(value)) throw inputError('locationFilter: startGroup + endGroupDelta exceeds 2^64 - 1');
      w.varint(value.filterType);
      for (i = 0; i < fields.length; i++) w.varint(value[fields[i]], 'locationFilter.' + fields[i]);
      return;
    }
    case 'rangeFilter':    writeRangeFilter(w, value, false); return;
    case 'propertyFilter': writeRangeFilter(w, value, true); return;
    case 'namespace':      writeNamespace(w, value, 'parameter namespace'); return;
    case 'fill':
      checkParamList(value, PARAMS_FOR.fill, 'FILL_PARAMETERS', inputError);
      at = w.beginLength(); writeParams(w, value); w.endLength(at); return;
  }
  throw inputError('unknown parameter type 0x' + Number(type).toString(16));
}

function readParamValue(r, type) {
  var i;
  switch (typeof type === 'number' ? PARAM_CODEC[type] : undefined) {
    case 'varint':   return r.varint('parameter value');
    case 'uint8':    return r.u8('parameter value');
    case 'location': return readLocation(r);
    case 'token':    return readToken(r.lenSub('token'));
    case 'locationFilter': {
      var ft = r.varint('Location Filter Type');
      var fields = LOCATION_FILTER_FIELDS[ft];
      if (!fields) throw violation('unknown Location Filter Type ' + ft);
      var v = { filterType: ft };
      for (i = 0; i < fields.length; i++) v[fields[i]] = r.varint('Location Filter field');
      if (endGroupOverflows(v)) throw violation('StartGroup + EndGroupDelta exceeds 2^64 - 1');
      return v;
    }
    case 'rangeFilter':    return readRangeFilter(r, false);
    case 'propertyFilter': return readRangeFilter(r, true);
    case 'namespace':      return readNamespace(r, null);
    case 'fill': {
      var s = r.lenSub('FILL_PARAMETERS');
      var inner = readParams(s);
      if (s.remaining()) throw violation('trailing bytes in FILL_PARAMETERS');
      checkParamList(inner, PARAMS_FOR.fill, 'FILL_PARAMETERS', violation);
      return inner;
    }
  }
  throw violation('unknown Message Parameter type 0x' + Number(type).toString(16));
}

function writeParams(w, list) {
  list = list || [];
  var sorted = inTypeOrder(list);
  w.varint(sorted.length);
  var prev = 0;
  for (var i = 0; i < sorted.length; i++) {
    var type = sorted[i].type;
    if (typeof type !== 'number' || !PARAM_CODEC[type]) {
      throw inputError('unknown parameter type 0x' + Number(type).toString(16));
    }
    w.varint(type - prev);
    prev = type;
    checkParamValue(type, sorted[i].value, inputError);
    writeParamValue(w, type, sorted[i].value);
  }
}

function readParams(r) {
  var count = r.size('Number of Parameters');
  var list = [];
  var prev = 0;
  for (var i = 0; i < count; i++) {
    var type = addU64(prev, r.varint('Parameter Type Delta'));
    if (type === null) throw violation('parameter type exceeds 2^64-1');
    prev = type;
    var v = readParamValue(r, type);
    checkParamValue(type, v, violation);
    list.push({ type: type, value: v });
  }
  return list;
}

// Convenience: first value of a parameter type, or `fallback`.
function getParam(params, type, fallback) {
  if (params) {
    for (var i = 0; i < params.length; i++) if (params[i].type === type) return params[i].value;
  }
  return fallback;
}


// ═══════════════════════════════════════════════════════════════════
//  Control messages (§ Control Messages)
// ═══════════════════════════════════════════════════════════════════
//
//   { Message Type (vi64), Message Length (16), Message Body }
//
// One codec per message type. Field names in JS:
//
//   requestId, namespace, trackName, trackAlias, params, properties,
//   options (SETUP), statusCode, streamCount, reason, errorCode,
//   retryInterval, redirect, uri, timeout, endOfTrack, endLocation
//
// `properties` (Track Properties) is always the tail of the body: its
// length is "whatever is left", which is why it is last in every layout.

var BODY = {};

// SUBSCRIBE, FETCH, TRACK_STATUS share one layout.
var REQUEST_BODY = {
  write: function (w, m) {
    w.varint(m.requestId, 'requestId');
    writeFullTrackName(w, m.namespace, m.trackName, 'request');
    writeParams(w, m.params);
  },
  read: function (r, m) {
    m.requestId = r.varint('Request ID');
    readFullTrackName(r, m);
    m.params = readParams(r);
  },
};

// PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, SUBSCRIBE_TRACKS share one layout.
var PREFIX_BODY = {
  write: function (w, m) {
    w.varint(m.requestId, 'requestId');
    writeNamespace(w, m.namespace, 'namespace prefix');
    writeParams(w, m.params);
  },
  read: function (r, m) {
    m.requestId = r.varint('Request ID');
    m.namespace = readNamespace(r, null);
    m.params = readParams(r);
  },
};

// NAMESPACE, NAMESPACE_DONE: a namespace suffix only.
var SUFFIX_BODY = {
  write: function (w, m) { writeNamespace(w, m.namespace, 'namespace suffix'); },
  read:  function (r, m) { m.namespace = readNamespace(r, null); },
};

// SETUP: Setup Options as KVPs spanning the whole body. Unknown options
// are kept (the session must ignore them); duplicates are allowed.
// § SETUP: senders do not repeat an option unless its definition allows
// it (AUTHORIZATION_TOKEN: "one or more tokens"); receivers tolerate
// repeats, of unknown options at least — so parsing does not check.
BODY[MSG.SETUP] = {
  write: function (w, m) {
    var seen = {};
    (m.options || []).forEach(function (o) {
      if (seen[o.type] && o.type !== SETUP_OPTION.AUTHORIZATION_TOKEN) throw inputError('setup option 0x' + Number(o.type).toString(16) + ' repeated');
      seen[o.type] = true;
    });
    writeKvps(w, m.options, 'setup option');
  },
  read:  function (r, m) { m.options = readKvps(r); },
};

BODY[MSG.GOAWAY] = {
  write: function (w, m) { w.lenValue(m.uri || '', 'New Session URI', LIMITS.MAX_GOAWAY_URI); w.varint(m.timeout || 0, 'timeout'); },
  read:  function (r, m) { m.uri = toText(r.lenBytes('New Session URI', LIMITS.MAX_GOAWAY_URI)); m.timeout = r.varint('Timeout'); },
};

BODY[MSG.SUBSCRIBE]    = REQUEST_BODY;
BODY[MSG.FETCH]        = REQUEST_BODY;
BODY[MSG.TRACK_STATUS] = REQUEST_BODY;

BODY[MSG.SUBSCRIBE_OK] = {
  write: function (w, m) {
    w.varint(m.trackAlias, 'trackAlias');
    writeParams(w, m.params);
    writeKvps(w, m.properties, 'track property');
  },
  read: function (r, m) {
    m.trackAlias = r.varint('Track Alias');
    m.params = readParams(r);
    m.properties = readKvps(r);
  },
};

BODY[MSG.PUBLISH] = {
  write: function (w, m) {
    w.varint(m.requestId, 'requestId');
    writeFullTrackName(w, m.namespace, m.trackName, 'publish');
    w.varint(m.trackAlias, 'trackAlias');
    writeParams(w, m.params);
    writeKvps(w, m.properties, 'track property');
  },
  read: function (r, m) {
    m.requestId = r.varint('Request ID');
    readFullTrackName(r, m);
    m.trackAlias = r.varint('Track Alias');
    m.params = readParams(r);
    m.properties = readKvps(r);
  },
};

BODY[MSG.PUBLISH_DONE] = {
  write: function (w, m) {
    w.varint(m.statusCode, 'statusCode');
    w.varint(m.streamCount || 0, 'streamCount');
    writeReason(w, m.reason);
  },
  read: function (r, m) {
    m.statusCode = r.varint('Status Code');
    m.streamCount = r.varint('Stream Count');
    m.reason = readReason(r);
  },
};

BODY[MSG.PUBLISH_STATE_NOTIFY] = {
  write: function (w, m) { writeParams(w, m.params); },
  read:  function (r, m) { m.params = readParams(r); },
};

BODY[MSG.FETCH_OK] = {
  write: function (w, m) {
    w.u8(m.endOfTrack ? 1 : 0);
    writeLocation(w, m.endLocation, 'endLocation');
    writeParams(w, m.params);
    writeKvps(w, m.properties, 'track property');
  },
  read: function (r, m) {
    var eot = r.u8('End Of Track');
    if (eot > 1) throw violation('End Of Track must be 0 or 1');
    m.endOfTrack = eot === 1;
    m.endLocation = readLocation(r);
    m.params = readParams(r);
    m.properties = readKvps(r);
  },
};

BODY[MSG.PUBLISH_NAMESPACE]   = PREFIX_BODY;
BODY[MSG.SUBSCRIBE_NAMESPACE] = PREFIX_BODY;
BODY[MSG.SUBSCRIBE_TRACKS]    = PREFIX_BODY;
BODY[MSG.NAMESPACE]           = SUFFIX_BODY;
BODY[MSG.NAMESPACE_DONE]      = SUFFIX_BODY;

BODY[MSG.PUBLISH_SKIPPED] = {
  write: function (w, m) { writeFullTrackName(w, m.namespace, m.trackName, 'skipped'); },
  read:  function (r, m) { readFullTrackName(r, m); },
};

BODY[MSG.REQUEST_UPDATE] = {
  write: function (w, m) { w.varint(m.requestId, 'requestId'); writeParams(w, m.params); },
  read:  function (r, m) { m.requestId = r.varint('Request ID'); m.params = readParams(r); },
};

BODY[MSG.REQUEST_OK] = {
  write: function (w, m) { writeParams(w, m.params); writeKvps(w, m.properties, 'track property'); },
  read:  function (r, m) { m.params = readParams(r); m.properties = readKvps(r); },
};

// REQUEST_ERROR carries a Redirect only when the code is REDIRECT.
BODY[MSG.REQUEST_ERROR] = {
  write: function (w, m) {
    w.varint(m.errorCode, 'errorCode');
    w.varint(m.retryInterval || 0, 'retryInterval');
    writeReason(w, m.reason);
    if (m.errorCode === REQUEST_ERROR.REDIRECT) {
      var rd = m.redirect || {};
      w.lenValue(rd.uri || '', 'redirect uri');
      writeFullTrackName(w, rd.namespace || [], rd.trackName, 'redirect');
    }
  },
  read: function (r, m) {
    m.errorCode = r.varint('Error Code');
    m.retryInterval = r.varint('Retry Interval');
    m.reason = readReason(r);
    if (m.errorCode === REQUEST_ERROR.REDIRECT) {
      m.redirect = { uri: toText(r.lenBytes('Connect URI')) };
      readFullTrackName(r, m.redirect);
    }
  },
};

/**
 * Serialize one control message.
 *
 *   buildMessage({ type: MSG.SUBSCRIBE, requestId: 0,
 *                  namespace: ['live', 'room1'], trackName: 'video',
 *                  params: [{ type: PARAM.FORWARD, value: 1 }] })
 *
 * Message Length is a fixed 16-bit field, so it is reserved up front and
 * filled in after the body is written — the body is never copied.
 */
function buildMessage(m) {
  if (!m || typeof m.type !== 'number') throw inputError('message.type is required');
  var codec = BODY[m.type];
  if (!codec) throw inputError('unknown message type 0x' + m.type.toString(16));
  if (m.params) checkParamList(m.params, PARAMS_ALLOWED[m.type], MSG_NAMES[m.type], inputError);
  var w = new Writer();
  w.varint(m.type);
  var lenAt = w.pos;
  w.ensure(2);
  w.pos += 2;
  codec.write(w, m);
  var len = w.pos - lenAt - 2;
  if (len > LIMITS.MAX_CONTROL_MESSAGE) throw inputError('control message body over 65535 bytes');
  w.buf[lenAt] = len >>> 8;
  w.buf[lenAt + 1] = len & 0xFF;
  return w.finish();
}

/**
 * Parse one control message from a control or request stream buffer.
 * Returns null until the whole message (header + Length bytes) is in.
 * The result's `bytesRead` is how much to drop from the stream buffer.
 */
function parseMessage(bytes, offset) {
  offset = offset || 0;
  var head = runParse(bytes, offset, function (r) {
    return { type: r.varint('Message Type'), length: r.u16('Message Length'), at: r.pos };
  });
  if (!head) return null;
  var h = head.value;
  if (h.at + h.length > bytes.length) return null;   // body not complete yet
  var codec = typeof h.type === 'number' ? BODY[h.type] : undefined;
  if (!codec) throw violation('unknown control message type 0x' + Number(h.type).toString(16));
  var r = new Reader(bytes, h.at, h.at + h.length, true);
  var m = { type: h.type };
  codec.read(r, m);
  if (r.remaining() !== 0) throw violation(MSG_NAMES[h.type] + ' body shorter than its Length');
  if (m.params) checkParamList(m.params, PARAMS_ALLOWED[h.type], MSG_NAMES[h.type], violation);
  if (TRACK_PROPERTY_MESSAGES[h.type]) checkTrackProperties(m.properties);
  return { value: m, bytesRead: head.bytesRead + h.length };
}


// ═══════════════════════════════════════════════════════════════════
//  Unidirectional stream type (§ Unidirectional Streams)
// ═══════════════════════════════════════════════════════════════════
//
// Peeks the first vi64 of a uni stream and says what it is. Does not
// consume: SUBGROUP_HEADER's type IS its flags, and SETUP's type IS the
// first control message, so the caller re-parses from the same offset.
//
//   kind: 'subgroup' | 'fetch' | 'control' | 'padding'

function parseStreamType(bytes, offset) {
  var res = parseVarint(bytes, offset);
  if (!res) return null;
  var t = res.value;
  var kind = classifyStreamType(t);
  if (!kind) throw violation('unknown unidirectional stream type 0x' + Number(t).toString(16));
  return { value: { type: t, kind: kind }, bytesRead: res.bytesRead };
}

function classifyStreamType(t) {
  if (t === STREAM_TYPE.FETCH_HEADER) return 'fetch';
  if (t === STREAM_TYPE.SETUP) return 'control';
  if (t === STREAM_TYPE.PADDING) return 'padding';
  if (typeof t === 'number' && t < 0x80 && (t & SUBGROUP_FLAG.MARKER)) return 'subgroup';
  return null;
}


// ═══════════════════════════════════════════════════════════════════
//  Subgroup streams (§ Subgroup Header, § Subgroup Object Fields)
// ═══════════════════════════════════════════════════════════════════
//
// Header in JS:
//   { trackAlias, groupId,
//     subgroupId,          // null when mode is FIRST_OBJECT until the
//                          //   caller learns the first Object ID
//     subgroupIdMode,      // SUBGROUP_ID_MODE.*
//     publisherPriority,   // undefined → DEFAULT_PRIORITY flag
//     endOfGroup, firstObject, hasProperties }
//
// hasProperties is per stream: when set, EVERY object carries a
// properties length (0 when it has none). When clear, none may.

function buildSubgroupHeader(h) {
  var mode = h.subgroupIdMode;
  if (mode === undefined) mode = (h.subgroupId === 0 || h.subgroupId === undefined) ? SUBGROUP_ID_MODE.ZERO : SUBGROUP_ID_MODE.PRESENT;
  if (mode !== 0 && mode !== 1 && mode !== 2) throw inputError('invalid subgroupIdMode ' + mode);

  var flags = SUBGROUP_FLAG.MARKER | (mode << 1);
  if (h.hasProperties) flags |= SUBGROUP_FLAG.PROPERTIES;
  if (h.endOfGroup)    flags |= SUBGROUP_FLAG.END_OF_GROUP;
  if (h.firstObject)   flags |= SUBGROUP_FLAG.FIRST_OBJECT;
  var hasPriority = h.publisherPriority !== undefined && h.publisherPriority !== null;
  if (!hasPriority) flags |= SUBGROUP_FLAG.DEFAULT_PRIORITY;

  var w = new Writer(32);
  w.varint(flags);
  w.varint(h.trackAlias, 'trackAlias');
  w.varint(h.groupId, 'groupId');
  if (mode === SUBGROUP_ID_MODE.PRESENT) w.varint(h.subgroupId, 'subgroupId');
  if (hasPriority) w.u8(h.publisherPriority, 'publisherPriority');
  return w.finish();
}

function parseSubgroupHeader(bytes, offset) {
  return runParse(bytes, offset, function (r) {
    var flags = r.varint('Subgroup Type Flags');
    if (typeof flags !== 'number' || flags >= 0x80) throw violation('SUBGROUP_HEADER flags must be below 128');
    if (!(flags & SUBGROUP_FLAG.MARKER)) throw violation('SUBGROUP_HEADER flags without bit 0x10');
    var mode = (flags & SUBGROUP_FLAG.SUBGROUP_ID_MASK) >> 1;
    if (mode === 3) throw violation('reserved SUBGROUP_ID_MODE 0b11');

    var h = {
      flags: flags,
      trackAlias: r.varint('Track Alias'),
      groupId: r.varint('Group ID'),
      subgroupIdMode: mode,
      subgroupId: mode === SUBGROUP_ID_MODE.ZERO ? 0 : null,
      publisherPriority: undefined,
      endOfGroup:    !!(flags & SUBGROUP_FLAG.END_OF_GROUP),
      firstObject:   !!(flags & SUBGROUP_FLAG.FIRST_OBJECT),
      hasProperties: !!(flags & SUBGROUP_FLAG.PROPERTIES),
    };
    if (mode === SUBGROUP_ID_MODE.PRESENT) h.subgroupId = r.varint('Subgroup ID');
    if (!(flags & SUBGROUP_FLAG.DEFAULT_PRIORITY)) h.publisherPriority = r.u8('Publisher Priority');
    return h;
  });
}

/**
 * Object fields on a subgroup stream, WITHOUT the payload.
 *
 *   obj:          { objectId, properties?, status?, payload? }
 *   prevObjectId: Object ID of the previous object on THIS stream, or
 *                 null/undefined for the first one.
 *
 * Returns only the bytes that precede the payload (ID delta, properties,
 * payload length / status). The caller writes these and then the payload
 * as-is, so a 60 KB keyframe is never copied just to prepend a few bytes:
 *
 *   stream.write(buildSubgroupObjectHeader(h, prev, obj));
 *   if (obj.payload && obj.payload.length) stream.write(obj.payload);
 *
 * Object ID Delta: first object → the ID itself; later → id - prev - 1.
 * Payload length 0 → an Object Status follows (Normal with an empty
 * payload is legal: status 0).
 */
function buildSubgroupObjectHeader(header, prevObjectId, obj) {
  var id = checkU64(obj.objectId, 'objectId');
  // obj.payloadLength without obj.payload: the payload follows separately
  // (an object sent in parts).
  var payloadLength = obj.payload ? toBytes(obj.payload, 'payload').length : (obj.payloadLength || 0);
  var status = obj.status === undefined ? OBJECT_STATUS.NORMAL : obj.status;
  var props = obj.properties;
  var propCount = props ? props.length : 0;
  checkObjectRules(status, payloadLength, propCount, inputError);
  if (propCount && !header.hasProperties) {
    throw inputError('object has properties but the subgroup header lacks the PROPERTIES flag');
  }

  var w = new Writer(propCount ? WRITER_INLINE : 16);
  if (prevObjectId === undefined || prevObjectId === null) {
    w.varint(id);
  } else {
    if (cmpU64(id, prevObjectId) <= 0) throw inputError('objectId must increase along a subgroup stream');
    w.varint(subU64(subU64(id, prevObjectId), 1));
  }
  if (header.hasProperties) writeObjectProperties(w, props);
  w.varint(payloadLength);
  if (payloadLength === 0) w.varint(status, 'status');
  return w.finish();
}

// Everything before the payload: { objectId, properties, status,
// payloadLength }. The mirror of buildSubgroupObjectHeader. A receiver
// uses it to learn how many payload bytes follow, then collects them
// without re-parsing the header on every incoming chunk.
function readSubgroupObjectHeader(r, header, prevObjectId) {
  var delta = r.varint('Object ID Delta');
  var id = delta;
  if (prevObjectId !== undefined && prevObjectId !== null) {
    id = addU64(prevObjectId, delta);
    if (id !== null) id = addU64(id, 1);
    if (id === null) throw violation('Object ID exceeds 2^64-1');
  }
  var o = { objectId: id, properties: NO_PROPS, status: OBJECT_STATUS.NORMAL, payloadLength: 0 };
  if (header.hasProperties) o.properties = readObjectProperties(r);
  o.payloadLength = r.size('Object Payload Length');
  if (o.payloadLength === 0) {
    o.status = r.varint('Object Status');
    checkObjectRules(o.status, 0, o.properties.length, violation);
  }
  return o;
}

function parseSubgroupObjectHeader(bytes, offset, header, prevObjectId) {
  return runParse(bytes, offset, function (r) {
    return readSubgroupObjectHeader(r, header, prevObjectId);
  });
}

// Header + payload in one go, when the whole object is in one buffer.
function parseSubgroupObject(bytes, offset, header, prevObjectId) {
  return runParse(bytes, offset, function (r) {
    var o = readSubgroupObjectHeader(r, header, prevObjectId);
    o.payload = o.payloadLength ? r.take(o.payloadLength, 'Object Payload') : EMPTY;
    delete o.payloadLength;
    return o;
  });
}

// Shared empty list for objects without properties. Frozen so a caller
// that pushes into it gets an error instead of corrupting every object.
var NO_PROPS = Object.freeze([]);


// ═══════════════════════════════════════════════════════════════════
//  Datagrams (§ Object Datagram)
// ═══════════════════════════════════════════════════════════════════
//
//   { Type Flags, Track Alias, Group ID, [Object ID], [Priority (8)],
//     [Properties {Length, KVPs}], [Object Status], [Payload — rest] }
//
// In JS: { trackAlias, groupId, objectId, publisherPriority?,
//          properties, endOfGroup, status?, payload }
//
// `status` present → the STATUS form (no payload). Absent → payload form.
// A datagram must leave as one buffer, so here the payload IS copied —
// datagrams are small by nature, so the copy is cheap.
// parseDatagram never returns null (a datagram is always complete); it
// returns { padding: true } for a padding datagram.

function buildDatagram(d) {
  var objectId = checkU64(d.objectId === undefined ? 0 : d.objectId, 'objectId');
  var props = d.properties;
  var propCount = props ? props.length : 0;
  var hasStatus = d.status !== undefined && d.status !== null;
  var hasPriority = d.publisherPriority !== undefined && d.publisherPriority !== null;
  var payload = (!hasStatus && d.payload) ? toBytes(d.payload, 'payload') : EMPTY;

  if (hasStatus && d.endOfGroup) throw inputError('a datagram cannot carry both STATUS and END_OF_GROUP');
  if (hasStatus && d.payload && d.payload.length) throw inputError('a status datagram has no payload');
  checkObjectRules(hasStatus ? d.status : OBJECT_STATUS.NORMAL, 0, propCount, inputError);

  var flags = 0;
  if (propCount) flags |= DATAGRAM_FLAG.PROPERTIES;
  if (d.endOfGroup) flags |= DATAGRAM_FLAG.END_OF_GROUP;
  if (objectId === 0) flags |= DATAGRAM_FLAG.ZERO_OBJECT_ID;
  if (!hasPriority) flags |= DATAGRAM_FLAG.DEFAULT_PRIORITY;
  if (hasStatus) flags |= DATAGRAM_FLAG.STATUS;

  // Header is at most ~40 bytes without properties: size once, no growth.
  var w = new Writer(48 + payload.length + (propCount ? 64 : 0));
  w.varint(flags);
  w.varint(d.trackAlias, 'trackAlias');
  w.varint(d.groupId, 'groupId');
  if (objectId !== 0) w.varint(objectId);
  if (hasPriority) w.u8(d.publisherPriority, 'publisherPriority');
  if (propCount) writeObjectProperties(w, props);
  if (hasStatus) w.varint(d.status, 'status');
  else w.bytes(payload);
  return w.finish();
}

function parseDatagram(bytes, offset) {
  offset = offset || 0;
  var r = new Reader(bytes, offset, bytes.length, true);
  var flags = r.varint('Datagram Type Flags');
  if (flags === PADDING_DATAGRAM) return { value: { padding: true }, bytesRead: bytes.length - offset };
  // Check the range first: bitwise ops truncate to 32 bits.
  if (typeof flags !== 'number' || flags >= 0x80 || (flags & ~DATAGRAM_KNOWN_BITS)) {
    throw violation('invalid OBJECT_DATAGRAM flags 0x' + Number(flags).toString(16));
  }
  if ((flags & DATAGRAM_FLAG.STATUS) && (flags & DATAGRAM_FLAG.END_OF_GROUP)) {
    throw violation('OBJECT_DATAGRAM with both STATUS and END_OF_GROUP');
  }
  var d = {
    trackAlias: r.varint('Track Alias'),
    groupId: r.varint('Group ID'),
    objectId: 0,
    publisherPriority: undefined,
    properties: NO_PROPS,
    endOfGroup: !!(flags & DATAGRAM_FLAG.END_OF_GROUP),
    status: undefined,
    payload: EMPTY,
  };
  if (!(flags & DATAGRAM_FLAG.ZERO_OBJECT_ID)) d.objectId = r.varint('Object ID');
  if (!(flags & DATAGRAM_FLAG.DEFAULT_PRIORITY)) d.publisherPriority = r.u8('Publisher Priority');
  if (flags & DATAGRAM_FLAG.PROPERTIES) {
    d.properties = readObjectProperties(r);
    if (!d.properties.length) throw violation('OBJECT_DATAGRAM PROPERTIES flag with zero length');
  }
  if (flags & DATAGRAM_FLAG.STATUS) {
    d.status = r.varint('Object Status');
    checkObjectRules(d.status, r.remaining(), d.properties.length, violation);
    if (r.remaining()) throw violation('payload after Object Status in a datagram');
  } else {
    d.payload = r.take(r.remaining(), 'Object Payload');
  }
  return { value: d, bytesRead: r.pos - offset };
}


// ═══════════════════════════════════════════════════════════════════
//  Range Filters (§ Range Filters, § Combining Filters)
// ═══════════════════════════════════════════════════════════════════
//
// A filter: { type: PARAM.*_FILTER, setId, propertyType?, ranges:
// [{start, end?}] } — an object matches it when its value is in any
// Range. Filters with the same SetID are AND'd, SetIDs are OR'd. Object
// filters: SUBGROUP (no match for a datagram, which has no Subgroup ID),
// OBJECTID, PRIORITY, OBJECT_PROPERTY (an integer property; absent = no
// match). TRACK_PROPERTY selects tracks (SUBSCRIBE_TRACKS).
//
// All of this is pure; the session decides where each applies.

var OBJECT_FILTER_TYPES = [PARAM.SUBGROUP_FILTER, PARAM.OBJECTID_FILTER, PARAM.PRIORITY_FILTER, PARAM.OBJECT_PROPERTY_FILTER];
var FILTER_TYPES = OBJECT_FILTER_TYPES.concat([PARAM.TRACK_PROPERTY_FILTER]);

function isFilterType(t) { return FILTER_TYPES.indexOf(t) >= 0; }

/** The Range Filters in a parameter list, in order (zero-length ones — removals — left out). */
function rangeFiltersOf(params) {
  var out = [];
  for (var i = 0; i < (params || []).length; i++) {
    var p = params[i];
    if (!isFilterType(p.type) || p.value === null) continue;
    var f = { type: p.type, setId: p.value.setId, ranges: p.value.ranges };
    if (p.value.propertyType !== undefined) f.propertyType = p.value.propertyType;
    if (p.value.invalid) f.invalid = p.value.invalid;
    out.push(f);
  }
  return out;
}

/**
 * Why a set of filters must be refused with INVALID_FILTER, or null.
 *   maxRanges   what we announced in MAX_FILTER_RANGES (0 = none allowed)
 *   allowed     the filter types this request may carry
 */
function checkRangeFilters(filters, maxRanges, allowed) {
  var total = 0, seen = {};
  for (var i = 0; i < filters.length; i++) {
    var f = filters[i];
    if (f.invalid) return f.invalid;
    if (allowed && allowed.indexOf(f.type) < 0) return 'filter type 0x' + f.type.toString(16) + ' is not allowed here';
    var k = f.type + '/' + f.setId + '/' + (f.propertyType === undefined ? '' : String(f.propertyType));
    if (seen[k]) return 'the same filter (type, SetID, property type) appears twice';
    seen[k] = true;
    total += f.ranges.length;
    if (f.type === PARAM.PRIORITY_FILTER) {
      for (var j = 0; j < f.ranges.length; j++) {
        var r = f.ranges[j];
        if (r.start > 255 || (r.end !== undefined && r.end > 255)) return 'Publisher Priority is 8 bits';
      }
    }
  }
  if (total > (maxRanges || 0)) {
    return maxRanges ? total + ' ranges exceed MAX_FILTER_RANGES ' + maxRanges : 'range filters are not allowed (MAX_FILTER_RANGES is 0)';
  }
  return null;
}

/**
 * REQUEST_UPDATE (§ Range Filters): a filter type present in the update
 * replaces every filter of that type (zero length = remove them); a type
 * not mentioned stays as it was.
 */
function updateRangeFilters(current, updateParams) {
  var touched = {};
  for (var i = 0; i < (updateParams || []).length; i++) if (isFilterType(updateParams[i].type)) touched[updateParams[i].type] = true;
  var kept = (current || []).filter(function (f) { return !touched[f.type]; });
  return kept.concat(rangeFiltersOf(updateParams));
}

function inRanges(ranges, v) {
  for (var i = 0; i < ranges.length; i++) {
    var r = ranges[i];
    if (cmpU64(v, r.start) >= 0 && (r.end === undefined || cmpU64(v, r.end) <= 0)) return true;
  }
  return false;
}

function propertyValue(props, type) {
  return getProperty(props, type);
}

function setsPass(filters, matchOne) {
  if (!filters || !filters.length) return true;
  var sets = {};
  for (var i = 0; i < filters.length; i++) {
    var id = filters[i].setId;
    if (sets[id] === false) continue;
    sets[id] = matchOne(filters[i]);
  }
  for (var k in sets) if (sets[k]) return true;
  return false;
}

/**
 * Does an object pass the object Range Filters?
 *   obj: { subgroupId (null = datagram), objectId, priority | publisherPriority, properties }
 *   defaultPriority: the track's, for an object that does not carry its own
 */
function rangeFiltersPass(filters, obj, defaultPriority) {
  return setsPass(filters && filters.filter(function (f) { return f.type !== PARAM.TRACK_PROPERTY_FILTER; }), function (f) {
    var v;
    switch (f.type) {
      case PARAM.SUBGROUP_FILTER:
        if (obj.subgroupId === null || obj.subgroupId === undefined) return false;
        v = obj.subgroupId; break;
      case PARAM.OBJECTID_FILTER: v = obj.objectId; break;
      case PARAM.PRIORITY_FILTER:
        v = obj.priority !== undefined ? obj.priority : (obj.publisherPriority !== undefined ? obj.publisherPriority : defaultPriority);
        break;
      case PARAM.OBJECT_PROPERTY_FILTER:
        v = propertyValue(obj.properties, f.propertyType);
        if (v === undefined || typeof v === 'object') return false;
        break;
      default: return true;
    }
    return inRanges(f.ranges, v);
  });
}

/** Does a track (its Track Properties) pass the TRACK_PROPERTY filters? */
function trackFiltersPass(filters, trackProperties) {
  return setsPass(filters && filters.filter(function (f) { return f.type === PARAM.TRACK_PROPERTY_FILTER; }), function (f) {
    var v = propertyValue(trackProperties, f.propertyType);
    return v !== undefined && typeof v !== 'object' && inRanges(f.ranges, v);
  });
}

var OBJECT_RANGE_FILTERS = OBJECT_FILTER_TYPES.slice();


// ═══════════════════════════════════════════════════════════════════
//  Names as text (§ Representing Namespace and Track Names)
// ═══════════════════════════════════════════════════════════════════
//
// The RECOMMENDED rendering: namespace elements joined by '-', the track
// name after '--'; bytes a-z A-Z 0-9 _ verbatim, every other byte '.'
// plus two lowercase hex digits. Bijective, so rendered names compare
// without decoding; a parser MUST reject anything not rendered exactly
// this way.

function renderElement(el) {
  var b = typeof el === 'string' ? textEncoder.encode(el) : el;
  var out = '';
  for (var i = 0; i < b.length; i++) {
    var c = b[i];
    if ((c >= 0x61 && c <= 0x7a) || (c >= 0x41 && c <= 0x5a) || (c >= 0x30 && c <= 0x39) || c === 0x5f) out += String.fromCharCode(c);
    else out += '.' + (c < 16 ? '0' : '') + c.toString(16);
  }
  return out;
}

function parseElement(s) {
  var out = [];
  for (var i = 0; i < s.length; i++) {
    var ch = s.charCodeAt(i);
    if (ch === 0x2e) {
      var hex = s.substr(i + 1, 2);
      if (!/^[0-9a-f]{2}$/.test(hex)) throw inputError('rendered name: "." must be followed by two lowercase hex digits');
      var v = parseInt(hex, 16);
      if ((v >= 0x61 && v <= 0x7a) || (v >= 0x41 && v <= 0x5a) || (v >= 0x30 && v <= 0x39) || v === 0x5f) {
        throw inputError('rendered name: .' + hex + ' encodes a byte that must appear literally');
      }
      out.push(v);
      i += 2;
    } else if ((ch >= 0x61 && ch <= 0x7a) || (ch >= 0x41 && ch <= 0x5a) || (ch >= 0x30 && ch <= 0x39) || ch === 0x5f) {
      out.push(ch);
    } else {
      throw inputError('rendered name: character ' + JSON.stringify(s[i]) + ' must be escaped');
    }
  }
  return new Uint8Array(out);
}

/** ['live', 'room 1'] → 'live-room.201' */
function renderNamespace(namespace) {
  return namespace.map(renderElement).join('-');
}

/** (['live', 'room1'], 'video') → 'live-room1--video' */
function renderTrackName(namespace, name) {
  return renderNamespace(namespace) + '--' + renderElement(name);
}

/** The inverse: 'live-room1--video' → { namespace: [bytes...], name: bytes }; name null without '--'. Throws on any deviation. */
function parseRenderedName(s) {
  var cut = s.indexOf('--');
  var nsPart = cut < 0 ? s : s.slice(0, cut);
  var namePart = cut < 0 ? null : s.slice(cut + 2);
  if (namePart !== null && namePart.indexOf('-') >= 0) throw inputError('rendered name: "-" in the track name');
  // An empty namespace (zero fields, a prefix that matches everything)
  // renders as nothing; fields are never empty.
  return { namespace: nsPart === '' ? [] : nsPart.split('-').map(parseElement), name: namePart === null ? null : parseElement(namePart) };
}


// ── Namespace prefixes (§ Namespace Prefix Matching) ──
//
// Fields are compared as bytes, one by one; a string field is its UTF-8.
// A prefix of zero fields matches every namespace.

function sameField(a, b) {
  if (typeof a === 'string' && typeof b === 'string') return a === b;
  var x = toBytes(a), y = toBytes(b);
  if (x.length !== y.length) return false;
  for (var i = 0; i < x.length; i++) if (x[i] !== y[i]) return false;
  return true;
}

/** Does `namespace` start with every field of `prefix`? */
function namespaceHasPrefix(namespace, prefix) {
  if (prefix.length > namespace.length) return false;
  for (var i = 0; i < prefix.length; i++) if (!sameField(namespace[i], prefix[i])) return false;
  return true;
}

/** Two prefixes overlap when one is a prefix of the other (PREFIX_OVERLAP). */
function namespacesOverlap(a, b) {
  return namespaceHasPrefix(a, b) || namespaceHasPrefix(b, a);
}

/** One string per distinct namespace (or Full Track Name), for maps and sets. */
function namespaceKey(namespace, name) {
  return renderNamespace(namespace) + (name === undefined ? '' : '--' + renderElement(name));
}

// § Session-Level Tracks and Namespaces: a namespace whose first field is
// ".session" belongs to the MOQT implementation, never to the application.
var SESSION_NAMESPACE = '.session';
function isSessionNamespace(namespace) {
  return namespace.length > 0 && sameField(namespace[0], SESSION_NAMESPACE);
}

// § Reserved Namespaces: a first field of exactly "." "MUST NOT be used for
// any purpose"; requests referencing it are refused with DOES_NOT_EXIST.
// (Other fields starting with "." are reserved for future definitions and
// reach the application.)
function isDotNamespace(namespace) {
  return namespace.length > 0 && sameField(namespace[0], '.');
}

// ═══════════════════════════════════════════════════════════════════
//  Fetch streams (§ Fetch Streams)
// ═══════════════════════════════════════════════════════════════════
//
// A fetch stream — a FETCH response or a subscription's fill — is
//   FETCH_HEADER { Type 0x5, Request ID }
// followed by objects, each
//   { Serialization Flags, [Group ID Delta], [Subgroup ID],
//     [Object ID Delta], [Publisher Priority (8)], [Properties],
//     Object Payload Length, [Payload] }
// or an End of Range marker (Flags 0x8C / 0x10C / 0x20C, Group ID,
// Object ID): every Location after the prior object up to that one,
// inclusive, does not exist / is unknown / timed out.
//
// Fields left out are inherited from the prior object, so both sides
// carry a `prior` — null before the first object:
//   { groupId, subgroupId, objectId, priority }
// subgroupId and priority are those of the last real object (an End of
// Range does not change them); subgroupId is null after a datagram object.
//
// Group IDs step in the request's group order: ascending, a Group ID
// Delta d means prior + d + 1; descending, prior − (d + 1).
//
// End of Range Group ID / Object ID are absolute here. The draft says
// only that "the Group ID and Object ID fields are present"; read as
// deltas, the +1 rule could never name a Location in the prior object's
// own group — the most common range to mark. (moq-dev/moq parses the
// marker but does not act on it.)
//
// In JS an object is
//   { groupId, subgroupId (null = datagram), objectId, publisherPriority,
//     properties, payload }
// and a marker is { range: FETCH_RANGE.*, groupId, objectId }.

var FETCH_RANGE = { NONEXISTENT: 0x8C, UNKNOWN: 0x10C, TIMED_OUT: 0x20C };

var FETCH_FLAG = {
  SUBGROUP_MASK: 0x03,   // 0: zero, 1: prior, 2: prior + 1, 3: present
  OBJECT_ID:     0x04,
  GROUP_ID:      0x08,
  PRIORITY:      0x10,
  PROPERTIES:    0x20,
  DATAGRAM:      0x40,
};

function buildFetchHeader(requestId) {
  var w = new Writer(16);
  w.varint(STREAM_TYPE.FETCH_HEADER);
  w.varint(requestId, 'requestId');
  return w.finish();
}

function parseFetchHeader(bytes, offset) {
  return runParse(bytes, offset, function (r) {
    var t = r.varint('Stream Type');
    if (t !== STREAM_TYPE.FETCH_HEADER) throw violation('not a FETCH_HEADER stream');
    return { requestId: r.varint('Request ID') };
  });
}

/**
 * Bytes of one fetch-stream entry up to (not including) the payload.
 * @param prior       prior state (null before the first entry)
 * @param o           an object or an End of Range marker
 * @param descending  the stream's group order
 */
function buildFetchObjectHeader(prior, o, descending) {
  var w = new Writer(32);
  var g = checkU64(o.groupId, 'groupId');
  var id = checkU64(o.objectId, 'objectId');

  if (o.range !== undefined) {
    if (o.range !== FETCH_RANGE.NONEXISTENT && o.range !== FETCH_RANGE.UNKNOWN && o.range !== FETCH_RANGE.TIMED_OUT) {
      throw inputError('unknown End of Range kind ' + o.range);
    }
    if (prior) checkFetchOrder(prior, g, id, descending, inputError);
    w.varint(o.range);
    w.varint(g);
    w.varint(id);
    return w.finish();
  }

  var datagram = o.subgroupId === null || o.subgroupId === undefined;
  var sg = datagram ? null : checkU64(o.subgroupId, 'subgroupId');
  var props = o.properties;
  var hasProps = !!(props && props.length);
  var prio = o.publisherPriority === undefined ? 128 : o.publisherPriority;
  var flags = 0;

  var groupDelta = null, objectDelta = null;
  if (!prior) {
    groupDelta = g; objectDelta = id;
  } else {
    checkFetchOrder(prior, g, id, descending, inputError);
    if (cmpU64(g, prior.groupId) !== 0) {
      groupDelta = descending ? subU64(subU64(prior.groupId, g), 1) : subU64(subU64(g, prior.groupId), 1);
      objectDelta = id;                                   // absolute in a new group
    } else if (cmpU64(id, addU64(prior.objectId, 1)) !== 0) {
      objectDelta = subU64(id, prior.objectId);
    }
  }
  if (groupDelta !== null) flags |= FETCH_FLAG.GROUP_ID;
  if (objectDelta !== null) flags |= FETCH_FLAG.OBJECT_ID;

  var sgField = null;
  if (datagram) flags |= FETCH_FLAG.DATAGRAM;
  else if (cmpU64(sg, 0) === 0) flags |= 0x00;
  else if (prior && prior.subgroupId !== null && prior.subgroupId !== undefined && cmpU64(sg, prior.subgroupId) === 0) flags |= 0x01;
  else if (prior && prior.subgroupId !== null && prior.subgroupId !== undefined && cmpU64(sg, addU64(prior.subgroupId, 1)) === 0) flags |= 0x02;
  else { flags |= 0x03; sgField = sg; }

  if (!prior || prior.priority === undefined || prior.priority !== prio) flags |= FETCH_FLAG.PRIORITY;
  if (hasProps) flags |= FETCH_FLAG.PROPERTIES;

  var payloadLength = o.payload ? o.payload.length : (o.payloadLength || 0);
  w.varint(flags);
  if (groupDelta !== null) w.varint(groupDelta);
  if (sgField !== null) w.varint(sgField);
  if (objectDelta !== null) w.varint(objectDelta);
  if (flags & FETCH_FLAG.PRIORITY) w.u8(prio, 'publisherPriority');
  if (hasProps) writeObjectProperties(w, props);
  w.varint(payloadLength);
  return w.finish();
}

// Fetch streams are in group order, then Object ID order.
function checkFetchOrder(prior, g, id, descending, fail) {
  var c = cmpU64(g, prior.groupId);
  if (c === 0) {
    if (cmpU64(id, prior.objectId) <= 0) throw fail('fetch stream: Object IDs must increase within a group');
  } else if (descending ? c > 0 : c < 0) {
    throw fail('fetch stream: groups out of ' + (descending ? 'descending' : 'ascending') + ' order');
  }
}

/** Prior state after `o` (an object or a marker). */
function nextFetchPrior(prior, o) {
  if (o.range !== undefined) {
    return { groupId: o.groupId, objectId: o.objectId,
             subgroupId: prior ? prior.subgroupId : undefined,
             priority: prior ? prior.priority : undefined };
  }
  return { groupId: o.groupId, objectId: o.objectId,
           subgroupId: o.subgroupId === undefined ? null : o.subgroupId,
           priority: o.publisherPriority === undefined ? 128 : o.publisherPriority };
}

function readFetchObjectHeader(r, prior, descending) {
  var flags = r.varint('Serialization Flags');
  if (typeof flags !== 'number') throw violation('invalid Serialization Flags');
  if (flags >= 0x80) {
    if (flags !== FETCH_RANGE.NONEXISTENT && flags !== FETCH_RANGE.UNKNOWN && flags !== FETCH_RANGE.TIMED_OUT) {
      throw violation('invalid Serialization Flags 0x' + flags.toString(16));
    }
    var m = { range: flags, groupId: r.varint('End of Range Group ID'), objectId: r.varint('End of Range Object ID') };
    if (prior) checkFetchOrder(prior, m.groupId, m.objectId, descending, violation);
    return m;
  }
  var refsPrior = !(flags & FETCH_FLAG.GROUP_ID) || !(flags & FETCH_FLAG.OBJECT_ID) || !(flags & FETCH_FLAG.PRIORITY) ||
                  (!(flags & FETCH_FLAG.DATAGRAM) && ((flags & 3) === 1 || (flags & 3) === 2));
  if (!prior && refsPrior) throw violation('first fetch object refers to a prior object');

  var o = { groupId: null, subgroupId: null, objectId: null, publisherPriority: undefined,
            properties: NO_PROPS, payloadLength: 0 };
  if (flags & FETCH_FLAG.GROUP_ID) {
    var gd = r.varint('Group ID Delta');
    if (!prior) o.groupId = gd;
    else {
      var step = addU64(gd, 1);
      o.groupId = descending ? (cmpU64(prior.groupId, step) < 0 ? null : subU64(prior.groupId, step)) : addU64(prior.groupId, step);
      if (o.groupId === null) throw violation('fetch Group ID out of range');
    }
  } else {
    o.groupId = prior.groupId;
  }
  if (!(flags & FETCH_FLAG.DATAGRAM)) {
    var mode = flags & 3;
    if (mode === 0) o.subgroupId = 0;
    else if (mode === 3) o.subgroupId = r.varint('Subgroup ID');
    else {
      if (prior.subgroupId === null || prior.subgroupId === undefined) throw violation('fetch object refers to a prior Subgroup ID that does not exist');
      o.subgroupId = mode === 1 ? prior.subgroupId : addU64(prior.subgroupId, 1);
    }
  }
  if (flags & FETCH_FLAG.OBJECT_ID) {
    var od = r.varint('Object ID Delta');
    o.objectId = (flags & FETCH_FLAG.GROUP_ID) ? od : addU64(prior.objectId, od);
  } else {
    o.objectId = addU64(prior.objectId, 1);
  }
  if (o.objectId === null) throw violation('Object ID exceeds 2^64-1');
  if (flags & FETCH_FLAG.PRIORITY) o.publisherPriority = r.u8('Publisher Priority');
  else {
    if (prior.priority === undefined) throw violation('fetch object refers to a prior Priority that does not exist');
    o.publisherPriority = prior.priority;
  }
  if (flags & FETCH_FLAG.PROPERTIES) o.properties = readObjectProperties(r);
  o.payloadLength = r.size('Object Payload Length');
  if (prior) checkFetchOrder(prior, o.groupId, o.objectId, descending, violation);
  return o;
}

/**
 * The mirror of buildFetchObjectHeader: an object (with payloadLength —
 * the payload bytes follow) or an End of Range marker. null when more
 * bytes are needed.
 */
function parseFetchObjectHeader(bytes, offset, prior, descending) {
  return runParse(bytes, offset, function (r) { return readFetchObjectHeader(r, prior, descending); });
}

/**
 * The absolute range a Location Filter selects, given the track's
 * Largest Object ({ group, object }, or null if nothing was published).
 *   forFetch  — fetch rules (a fill uses them): an open end stops at
 *               Largest Object, and nothing beyond it is selected.
 * Returns { start: {group, object}, end: {group, object} | null } —
 * end null = open-ended (object null = to the end of that group) — or
 * null when the filter selects nothing.
 */
function resolveLocationFilter(filter, largest, forFetch) {
  var ft = filter ? filter.filterType : LOCATION_FILTER.NONE;
  var next = largest ? { group: largest.group, object: largest.object + 1 } : { group: 0, object: 0 };
  var start, end = null;
  switch (ft) {
    case LOCATION_FILTER.NONE:        start = { group: 0, object: 0 }; break;
    case LOCATION_FILTER.NEXT_OBJECT: start = next; break;
    case LOCATION_FILTER.RELATIVE_START_GROUP: {
      var base = largest ? largest.group + 1 : 0;
      start = { group: Math.max(0, base - filter.startGroup), object: 0 };
      break;
    }
    case LOCATION_FILTER.START:
      start = { group: filter.startGroup, object: filter.startObject }; break;
    case LOCATION_FILTER.START_END_GROUP:
      start = { group: filter.startGroup, object: filter.startObject };
      end = { group: filter.startGroup + filter.endGroupDelta, object: null }; break;
    case LOCATION_FILTER.START_END_OBJECT:
      start = { group: filter.startGroup, object: filter.startObject };
      end = { group: filter.startGroup + filter.endGroupDelta, object: filter.endObject }; break;
    default: throw inputError('unknown location filter type ' + ft);
  }
  if (forFetch) {
    if (!largest) return null;
    if (!end || end.group > largest.group || (end.group === largest.group && (end.object === null || end.object > largest.object))) {
      end = { group: largest.group, object: largest.object };
    }
    if (start.group > end.group || (start.group === end.group && start.object > end.object)) return null;
  }
  return { start: start, end: end };
}

/** Does Location {group, object} fall in a resolved range? */
function inLocationRange(range, group, object) {
  if (group < range.start.group || (group === range.start.group && object < range.start.object)) return false;
  if (!range.end) return true;
  if (group > range.end.group) return false;
  return !(group === range.end.group && range.end.object !== null && object > range.end.object);
}


// ═══════════════════════════════════════════════════════════════════
//  MOQT URIs (§ MOQT URI Scheme)
// ═══════════════════════════════════════════════════════════════════
//
//   moqt-URI = "moqt" "://" authority path-abempty [ "?" query ] [ "#" fragment ]
//
// The syntax of RFC 3986 for authority, path and query (the same as an
// https URI's); the host may not be empty; no port = 443. A fragment is
// local: "type:value", type of a-z, 0-9 and "-". userinfo is refused:
// the URI becomes an https one, where RFC 9110 forbids it, and the
// authority travels in the AUTHORITY option.

var URI_UNRESERVED = 'A-Za-z0-9\\-._~', URI_SUB_DELIMS = "!$&'()*+,;=";
var URI_PCHAR = new RegExp('^(?:[' + URI_UNRESERVED + URI_SUB_DELIMS.replace(/[\\\]\-^]/g, '\\$&') + ':@]|%[0-9A-Fa-f]{2})*$');
var URI_QUERY = new RegExp('^(?:[' + URI_UNRESERVED + URI_SUB_DELIMS.replace(/[\\\]\-^]/g, '\\$&') + ':@/?]|%[0-9A-Fa-f]{2})*$');
var URI_REG_NAME = new RegExp('^(?:[' + URI_UNRESERVED + URI_SUB_DELIMS.replace(/[\\\]\-^]/g, '\\$&') + ']|%[0-9A-Fa-f]{2})+$');
var URI_IP_FUTURE = new RegExp('^v[0-9A-Fa-f]+\\.[' + URI_UNRESERVED + URI_SUB_DELIMS.replace(/[\\\]\-^]/g, '\\$&') + ':]+$');

// RFC 3986 IPv6address: up to 8 hex groups, one "::", an IPv4 tail.
function isIPv6(s) {
  var v4 = s.match(/^(.*:)(\d+\.\d+\.\d+\.\d+)$/);
  if (v4) {                                  // the IPv4 tail counts as two groups
    if (!isIPv4(v4[2])) return false;
    s = v4[1] + '0:0';
  }
  var halves = s.split('::');
  if (halves.length > 2) return false;
  function groups(h) { return h === '' ? [] : h.split(':'); }
  var a = groups(halves[0]), b = halves.length === 2 ? groups(halves[1]) : [];
  var all = a.concat(b);
  for (var i = 0; i < all.length; i++) if (!/^[0-9A-Fa-f]{1,4}$/.test(all[i])) return false;
  return halves.length === 2 ? all.length <= 7 : all.length === 8;
}
function isIPv4(s) {
  var p = s.split('.');
  if (p.length !== 4) return false;
  for (var i = 0; i < 4; i++) if (!/^(?:\d|[1-9]\d|1\d\d|2[0-4]\d|25[0-5])$/.test(p[i])) return false;
  return true;
}

/**
 * What is wrong with an authority (as the AUTHORITY option carries it),
 * or null. Gives { host, port } through `out` when given.
 */
function authorityProblem(a, out) {
  if (typeof a !== 'string') return 'not a string';
  if (a.indexOf('@') >= 0) return 'userinfo is not allowed';
  var host, port = '';
  if (a.charAt(0) === '[') {
    var close = a.indexOf(']');
    if (close < 0) return 'an IP literal without "]"';
    host = a.slice(1, close);
    var rest = a.slice(close + 1);
    if (rest && rest.charAt(0) !== ':') return 'something after the IP literal';
    port = rest.slice(1);
    if (!isIPv6(host) && !URI_IP_FUTURE.test(host)) return 'an invalid IP literal';
  } else {
    var colon = a.lastIndexOf(':');
    host = colon < 0 ? a : a.slice(0, colon);
    port = colon < 0 ? '' : a.slice(colon + 1);
    if (!host) return 'an empty host';
    if (!URI_REG_NAME.test(host)) return 'an invalid host';
  }
  var portNum = 443;
  if (port !== '') {
    if (!/^\d+$/.test(port)) return 'an invalid port';
    portNum = Number(port);
    if (portNum < 1 || portNum > 65535) return 'a port out of range';
  }
  if (out) { out.host = host; out.port = portNum; }
  return null;
}

/** What is wrong with a path (path-abempty [ "?" query ], as the PATH option carries it), or null. */
function pathProblem(p) {
  if (typeof p !== 'string') return 'not a string';
  var q = p.indexOf('?');
  var path = q < 0 ? p : p.slice(0, q), query = q < 0 ? null : p.slice(q + 1);
  if (path && path.charAt(0) !== '/') return 'the path does not start with "/"';
  var segs = path.split('/');
  for (var i = 1; i < segs.length; i++) if (!URI_PCHAR.test(segs[i])) return 'an invalid character in the path';
  if (query !== null && !URI_QUERY.test(query)) return 'an invalid character in the query';
  return null;
}

/**
 * Parse a moqt URI. Throws a TypeError saying what is wrong.
 * @returns {{ uri, host, port, authority, path, https, fragment }}
 *   authority  for the AUTHORITY option (as written)
 *   path       path and "?query", for the PATH option
 *   https      the URI for WebTransport (§ WebTransport), without fragment
 *   fragment   { type, value } or null — never sent
 */
function parseMoqtUri(uri) {
  if (typeof uri !== 'string') throw new TypeError('parseMoqtUri: a string is required');
  var m = /^([A-Za-z][A-Za-z0-9+\-.]*):\/\/([^/?#]*)([^?#]*)(\?[^#]*)?(#.*)?$/.exec(uri);
  if (!m) throw new TypeError('parseMoqtUri: not a URI with an authority: ' + uri);
  if (m[1].toLowerCase() !== 'moqt') throw new TypeError('parseMoqtUri: the scheme is "' + m[1] + '", not "moqt"');
  var hp = {};
  var bad = authorityProblem(m[2], hp);
  if (bad) throw new TypeError('parseMoqtUri: ' + bad + ': ' + uri);
  var path = m[3] + (m[4] || '');
  bad = pathProblem(path);
  if (bad) throw new TypeError('parseMoqtUri: ' + bad + ': ' + uri);
  var fragment = null;
  if (m[5] !== undefined) {
    var f = m[5].slice(1);
    var fm = /^([a-z0-9-]+):(.*)$/.exec(f);
    if (!fm) throw new TypeError('parseMoqtUri: a fragment must be "type:value" (type of a-z, 0-9, "-"): ' + uri);
    if (!URI_QUERY.test(fm[2])) throw new TypeError('parseMoqtUri: an invalid character in the fragment: ' + uri);
    fragment = { type: fm[1], value: fm[2] };
  }
  return { uri: uri, host: hp.host, port: hp.port, authority: m[2], path: path,
           https: 'https://' + m[2] + path, fragment: fragment };
}
var __e = {};
__e["VERSION"] = VERSION;
__e["ALPN"] = ALPN;
__e["MSG"] = MSG;
__e["MSG_NAMES"] = MSG_NAMES;
__e["REQUEST_FIRST"] = REQUEST_FIRST;
__e["STREAM_TYPE"] = STREAM_TYPE;
__e["PADDING_DATAGRAM"] = PADDING_DATAGRAM;
__e["SETUP_OPTION"] = SETUP_OPTION;
__e["PARAM"] = PARAM;
__e["PARAMS_FOR"] = PARAMS_FOR;
__e["disallowedParam"] = disallowedParam;
__e["checkTrackProperties"] = checkTrackProperties;
__e["LOCATION_FILTER"] = LOCATION_FILTER;
__e["GROUP_ORDER"] = GROUP_ORDER;
__e["TOKEN_ALIAS"] = TOKEN_ALIAS;
__e["PROPERTY"] = PROPERTY;
__e["OBJECT_STATUS"] = OBJECT_STATUS;
__e["SESSION_ERROR"] = SESSION_ERROR;
__e["REQUEST_ERROR"] = REQUEST_ERROR;
__e["PUBLISH_DONE"] = PUBLISH_DONE;
__e["STREAM_RESET"] = STREAM_RESET;
__e["DATAGRAM_FLAG"] = DATAGRAM_FLAG;
__e["SUBGROUP_FLAG"] = SUBGROUP_FLAG;
__e["SUBGROUP_ID_MODE"] = SUBGROUP_ID_MODE;
__e["LIMITS"] = LIMITS;
__e["MoqtWireError"] = MoqtWireError;
__e["varintSize"] = varintSize;
__e["buildVarint"] = buildVarint;
__e["parseVarint"] = parseVarint;
__e["toBytes"] = toBytes;
__e["toText"] = toText;
__e["buildKeyValuePairs"] = buildKeyValuePairs;
__e["buildImmutable"] = buildImmutable;
__e["parseImmutable"] = parseImmutable;
__e["allProperties"] = allProperties;
__e["propertyListProblem"] = propertyListProblem;
__e["getProperty"] = getProperty;
__e["getProperties"] = getProperties;
__e["parseKeyValuePairs"] = parseKeyValuePairs;
__e["buildToken"] = buildToken;
__e["parseToken"] = parseToken;
__e["getParam"] = getParam;
__e["buildMessage"] = buildMessage;
__e["parseMessage"] = parseMessage;
__e["parseStreamType"] = parseStreamType;
__e["buildSubgroupHeader"] = buildSubgroupHeader;
__e["parseSubgroupHeader"] = parseSubgroupHeader;
__e["buildSubgroupObjectHeader"] = buildSubgroupObjectHeader;
__e["parseSubgroupObjectHeader"] = parseSubgroupObjectHeader;
__e["parseSubgroupObject"] = parseSubgroupObject;
__e["buildDatagram"] = buildDatagram;
__e["parseDatagram"] = parseDatagram;
__e["rangeFiltersOf"] = rangeFiltersOf;
__e["checkRangeFilters"] = checkRangeFilters;
__e["updateRangeFilters"] = updateRangeFilters;
__e["rangeFiltersPass"] = rangeFiltersPass;
__e["trackFiltersPass"] = trackFiltersPass;
__e["OBJECT_RANGE_FILTERS"] = OBJECT_RANGE_FILTERS;
__e["renderNamespace"] = renderNamespace;
__e["renderTrackName"] = renderTrackName;
__e["parseRenderedName"] = parseRenderedName;
__e["namespaceHasPrefix"] = namespaceHasPrefix;
__e["namespacesOverlap"] = namespacesOverlap;
__e["namespaceKey"] = namespaceKey;
__e["SESSION_NAMESPACE"] = SESSION_NAMESPACE;
__e["isSessionNamespace"] = isSessionNamespace;
__e["isDotNamespace"] = isDotNamespace;
__e["FETCH_RANGE"] = FETCH_RANGE;
__e["buildFetchHeader"] = buildFetchHeader;
__e["parseFetchHeader"] = parseFetchHeader;
__e["buildFetchObjectHeader"] = buildFetchObjectHeader;
__e["nextFetchPrior"] = nextFetchPrior;
__e["parseFetchObjectHeader"] = parseFetchObjectHeader;
__e["resolveLocationFilter"] = resolveLocationFilter;
__e["inLocationRange"] = inLocationRange;
__e["authorityProblem"] = authorityProblem;
__e["pathProblem"] = pathProblem;
__e["parseMoqtUri"] = parseMoqtUri;
return __e;
})();

// ── src/events.js ────────────────────────────────────────────────────
var __m3 = (function () {

/**
 * events — Minimal Node-style EventEmitter, isomorphic.
 *
 * Mirrored from media-processing (src/core/events.js) on purpose: a
 * platform shim, duplicated rather than shared, so moqt has no
 * dependencies.
 *
 * Replaces `import { EventEmitter } from 'node:events'` everywhere in
 * the library so the same code runs in the browser bundle. The
 * platform's EventTarget uses addEventListener/Event objects — heavier
 * than the lightweight .on()/.emit() pattern the rest of the library
 * relies on.
 *
 * This is the entire surface we need: subscribe, unsubscribe, fire.
 * Errors thrown by listeners are caught and logged so a single
 * misbehaving subscriber can't break delivery to the others.
 *
 * NOTE — behavioral difference vs Node's EventEmitter:
 *   - Listener exceptions are caught + logged (not rethrown).
 *   - There is no special 'error' event semantics (Node throws on an
 *     unhandled 'error' emit; this does not). Callers that previously
 *     relied on that should call their error callback directly.
 */

function EventEmitter() {
  this._listeners = {};
}

EventEmitter.prototype.on = function (event, fn) {
  if (typeof fn !== 'function') {
    throw new TypeError('EventEmitter.on: listener must be a function');
  }
  if (!this._listeners[event]) this._listeners[event] = [];
  this._listeners[event].push(fn);
  return this;
};

EventEmitter.prototype.off = function (event, fn) {
  var arr = this._listeners[event];
  if (!arr) return this;
  var idx = arr.indexOf(fn);
  if (idx < 0) {
    // once() registers a wrapper, not the caller's function, and tags it
    // with _original so identity can be recovered here. That tag existed
    // and was documented as "preserve identity for off()" — but off()
    // only ever did indexOf(fn), so removing a once() listener before it
    // fired silently did nothing and the listener stayed armed. Node's
    // EventEmitter matches the wrapper by its original; so do we now.
    for (var i = 0; i < arr.length; i++) {
      if (arr[i]._original === fn) { idx = i; break; }
    }
  }
  if (idx >= 0) arr.splice(idx, 1);
  return this;
};

// Node aliases: Node's EventEmitter exposes addListener/removeListener
// as aliases for on/off. Some Node-side consumers (e.g. ffmpeg_process)
// call removeListener directly, so we mirror the full Node surface to
// stay a faithful drop-in.
EventEmitter.prototype.addListener = EventEmitter.prototype.on;
EventEmitter.prototype.removeListener = EventEmitter.prototype.off;

EventEmitter.prototype.once = function (event, fn) {
  var self = this;
  function wrapper() {
    self.off(event, wrapper);
    fn.apply(null, arguments);
  }
  // Preserve identity for off() by exposing the original.
  wrapper._original = fn;
  return this.on(event, wrapper);
};

EventEmitter.prototype.prependListener = function (event, fn) {
  if (typeof fn !== 'function') {
    throw new TypeError('EventEmitter.prependListener: listener must be a function');
  }
  if (!this._listeners[event]) this._listeners[event] = [];
  this._listeners[event].unshift(fn);
  return this;
};

EventEmitter.prototype.emit = function (event /* , ...args */) {
  var arr = this._listeners[event];
  if (!arr || arr.length === 0) return false;

  // Snapshot so listeners can safely off() during iteration.
  var snapshot = arr.slice();
  var args = Array.prototype.slice.call(arguments, 1);

  for (var i = 0; i < snapshot.length; i++) {
    try {
      snapshot[i].apply(null, args);
    } catch (err) {
      // A listener crashing must not prevent others from running.
      if (typeof console !== 'undefined' && console.error) {
        console.error('EventEmitter listener error for "' + event + '":', err);
      }
    }
  }
  return true;
};

EventEmitter.prototype.removeAllListeners = function (event) {
  if (event === undefined) {
    this._listeners = {};
  } else {
    delete this._listeners[event];
  }
  return this;
};

EventEmitter.prototype.listenerCount = function (event) {
  return this._listeners[event] ? this._listeners[event].length : 0;
};
var __e = {};
__e["default"] = EventEmitter;
return __e;
})();

// ── src/session.js ───────────────────────────────────────────────────
var __m2 = (function () {
var EventEmitter = __m3["default"];
var ALPN = __m1.ALPN;
var MSG = __m1.MSG;
var MSG_NAMES = __m1.MSG_NAMES;
var PARAM = __m1.PARAM;
var SETUP_OPTION = __m1.SETUP_OPTION;
var REQUEST_FIRST = __m1.REQUEST_FIRST;
var SESSION_ERROR = __m1.SESSION_ERROR;
var REQUEST_ERROR = __m1.REQUEST_ERROR;
var PUBLISH_DONE = __m1.PUBLISH_DONE;
var STREAM_RESET = __m1.STREAM_RESET;
var OBJECT_STATUS = __m1.OBJECT_STATUS;
var LOCATION_FILTER = __m1.LOCATION_FILTER;
var SUBGROUP_ID_MODE = __m1.SUBGROUP_ID_MODE;
var GROUP_ORDER = __m1.GROUP_ORDER;
var PROPERTY = __m1.PROPERTY;
var buildMessage = __m1.buildMessage;
var parseMessage = __m1.parseMessage;
var parseStreamType = __m1.parseStreamType;
var buildSubgroupHeader = __m1.buildSubgroupHeader;
var parseSubgroupHeader = __m1.parseSubgroupHeader;
var buildSubgroupObjectHeader = __m1.buildSubgroupObjectHeader;
var parseSubgroupObjectHeader = __m1.parseSubgroupObjectHeader;
var buildDatagram = __m1.buildDatagram;
var parseDatagram = __m1.parseDatagram;
var getParam = __m1.getParam;
var toText = __m1.toText;
var buildFetchHeader = __m1.buildFetchHeader;
var parseFetchHeader = __m1.parseFetchHeader;
var buildFetchObjectHeader = __m1.buildFetchObjectHeader;
var parseFetchObjectHeader = __m1.parseFetchObjectHeader;
var nextFetchPrior = __m1.nextFetchPrior;
var FETCH_RANGE = __m1.FETCH_RANGE;
var resolveLocationFilter = __m1.resolveLocationFilter;
var inLocationRange = __m1.inLocationRange;
var rangeFiltersOf = __m1.rangeFiltersOf;
var checkRangeFilters = __m1.checkRangeFilters;
var updateRangeFilters = __m1.updateRangeFilters;
var rangeFiltersPass = __m1.rangeFiltersPass;
var trackFiltersPass = __m1.trackFiltersPass;
var OBJECT_RANGE_FILTERS = __m1.OBJECT_RANGE_FILTERS;
var namespaceHasPrefix = __m1.namespaceHasPrefix;
var namespacesOverlap = __m1.namespacesOverlap;
var namespaceKey = __m1.namespaceKey;
var isSessionNamespace = __m1.isSessionNamespace;
var isDotNamespace = __m1.isDotNamespace;
var PARAMS_FOR = __m1.PARAMS_FOR;
var disallowedParam = __m1.disallowedParam;
var TOKEN_ALIAS = __m1.TOKEN_ALIAS;
var buildToken = __m1.buildToken;
var parseToken = __m1.parseToken;
var getProperty = __m1.getProperty;
var allProperties = __m1.allProperties;
var parseImmutable = __m1.parseImmutable;
var propertyListProblem = __m1.propertyListProblem;
var parseMoqtUri = __m1.parseMoqtUri;
var pathProblem = __m1.pathProblem;
var authorityProblem = __m1.authorityProblem;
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
function MoqtSession(options) {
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
var __e = {};
__e["MoqtSession"] = MoqtSession;
return __e;
})();

// ── src/bindings/webtransport.js ─────────────────────────────────────
var __m4 = (function () {
var EventEmitter = __m3["default"];
var ALPN = __m1.ALPN;
var SESSION_ERROR = __m1.SESSION_ERROR;
/**
 * moqt/src/bindings/webtransport.js — connects a MoqtSession to a
 * WebTransport session.
 *
 * Works with anything shaped like the W3C WebTransport interface: the
 * browser's `new WebTransport(url, { protocols: [ALPN] })`, or a
 * server-side object with the same surface. The binding only touches:
 *
 *   transport.ready / .closed / .close({ closeCode, reason })
 *   transport.createUnidirectionalStream() / .createBidirectionalStream()
 *   transport.incomingUnidirectionalStreams / .incomingBidirectionalStreams
 *   transport.datagrams.readable / .writable
 *   transport.protocol (negotiated WT-Available-Protocols value, if any)
 *
 * The WebTransport API is Promise-based, so the binding has to use
 * Promises internally. None of them leak out: the session sees plain
 * calls, the application sees events.
 *
 * Usage:
 *
 *   var wt = new WebTransport(url, { protocols: [ALPN] });   // 'moqt-22'
 *   var session = new MoqtSession({ role: 'client' });
 *   var binding = new WebTransportBinding({ session: session, transport: wt });
 *   binding.on('error', function (err) { ... });   // transport-level problems
 *   // binding calls session.start() itself once wt.ready resolves
 *
 * Stream errors: RESET_STREAM / STOP_SENDING carry the MOQT code in
 * WebTransportError.streamErrorCode.
 *
 * Priorities: the session's sendOrder goes to createXStream({ sendOrder })
 * and later changes to stream.sendOrder — WebTransport's own scheduler
 * then sends higher numbers first.
 *
 * Backpressure: a stream is reported blocked to the session while it is
 * still being created and whenever writer.desiredSize drops to 0, and
 * writable again when writer.ready resolves. The session then keeps
 * objects in its own queue, where expired ones can still be dropped.
 */




var EMPTY = new Uint8Array(0);

// WebTransportError exists in browsers; elsewhere a look-alike object is
// enough — receivers only read .streamErrorCode.
function streamError(code, message) {
  if (typeof WebTransportError === 'function') {
    try { return new WebTransportError({ streamErrorCode: code, message: message || '' }); } catch (e) { /* fall through */ }
  }
  var err = new Error(message || 'stream error ' + code);
  err.name = 'WebTransportError';
  err.source = 'stream';
  err.streamErrorCode = code;
  return err;
}

function codeOf(err) {
  return (err && typeof err.streamErrorCode === 'number') ? err.streamErrorCode : 0;
}

// A stream that failed because its session did (WebTransportError source
// 'session', no stream code): not a reset of that stream. Those failures can
// come before transport.closed settles; passed on as resets, the control
// stream's would read as a protocol violation instead of the session's end.
function sessionGone(err) {
  return !!err && err.source === 'session' && typeof err.streamErrorCode !== 'number';
}

/**
 * @param {object} options
 * @param {MoqtSession} options.session
 * @param {object}      options.transport   WebTransport-shaped
 * @param {boolean}     [options.autoStart=true]  call session.start() when ready
 */
function WebTransportBinding(options) {
  if (!options || !options.session) throw new TypeError('WebTransportBinding: options.session is required');
  if (!options.transport) throw new TypeError('WebTransportBinding: options.transport is required');

  this._ee = new EventEmitter();
  this.session = options.session;
  this.transport = options.transport;
  this.session.useTransport('webtransport');   // § PATH, § AUTHORITY: not over WebTransport
  this._streams = {};          // sid → { writer, reader, queue, open }
  this._closed = false;
  this._datagramWriter = null;

  var self = this;
  var s = this.session;

  // ── session → transport ──
  s.on('stream_open',  function (sid, kind, sendOrder) { self._open(sid, kind, sendOrder); });
  s.on('stream_priority', function (sid, sendOrder) { self._setOrder(sid, sendOrder); });
  s.on('stream_data',  function (sid, bytes, fin) { self._write(sid, bytes, fin); });
  // reliableSize (RESET_STREAM_AT) is ignored: the W3C API has no way to
  // ask for it, so the reset is a plain RESET_STREAM.
  s.on('stream_reset', function (sid, code) { self._reset(sid, code); });
  s.on('stop_sending', function (sid, code) { self._stopSending(sid, code); });
  s.on('datagram',     function (bytes, maxAge) { self._sendDatagram(bytes, maxAge); });
  s.on('transport_close', function (code, reason) { self._closeTransport(code, reason); });

  // ── transport → session ──
  var t = this.transport;
  t.ready.then(function () {
    if (self._closed) return;
    // A server that did not pick our version leaves protocol empty; a
    // different value means the peer speaks another MOQT draft.
    if (t.protocol && t.protocol !== ALPN) {
      self._ee.emit('error', new Error('WebTransportBinding: negotiated protocol ' + t.protocol + ', expected ' + ALPN));
      s.close(SESSION_ERROR.PROTOCOL_VIOLATION, 'unsupported version');
      return;
    }
    if (t.datagrams && t.datagrams.maxDatagramSize) s.setMaxDatagramSize(t.datagrams.maxDatagramSize);
    self._acceptLoop(t.incomingUnidirectionalStreams, 'uni');
    self._acceptLoop(t.incomingBidirectionalStreams, 'bidi');
    self._datagramLoop();
    if (options.autoStart !== false) s.start();
  }, function (err) {
    self._ee.emit('error', err);
    self._gone({ code: SESSION_ERROR.INTERNAL_ERROR, reason: String(err && err.message || err) });
  });

  t.closed.then(function (info) {
    self._gone({ code: info && info.closeCode, reason: (info && info.reason) || '' });
  }, function (err) {
    self._gone({ code: SESSION_ERROR.INTERNAL_ERROR, reason: String(err && err.message || err) });
  });
}

WebTransportBinding.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
WebTransportBinding.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };

WebTransportBinding.prototype._gone = function (info) {
  if (this._closed) return;
  this._closed = true;
  this.session.transportClosed(info);
  this._ee.emit('close', info);
};


// ── Outgoing streams ──────────────────────────────────────────────
//
// createXStream() resolves later, but the session writes at once (SETUP
// right after opening). Writes queue on the record until the writer
// exists; after that they go straight to the WritableStream, whose own
// queue keeps them in order.

WebTransportBinding.prototype._open = function (sid, kind, sendOrder) {
  var self = this;
  var rec = { writer: null, reader: null, queue: [], ended: false, blocked: true,
              writable: null, order: sendOrder };
  this._streams[sid] = rec;
  // Creation may wait for stream credit from the peer; until it is done
  // the stream cannot take data, so tell the session it is blocked.
  this.session.receiveStreamBlocked(sid);
  var opts = typeof sendOrder === 'number' ? { sendOrder: sendOrder } : undefined;
  var p = kind === 'uni' ? this.transport.createUnidirectionalStream(opts)
                         : this.transport.createBidirectionalStream(opts);
  p.then(function (stream) {
    var writable = kind === 'uni' ? stream : stream.writable;
    rec.writable = writable;
    // A priority change that arrived while the stream was being created.
    if (rec.order !== sendOrder && 'sendOrder' in writable) writable.sendOrder = rec.order;
    self._attachWriter(sid, rec, writable);
    if (kind === 'bidi') self._readLoop(sid, rec, stream.readable);
    var q = rec.queue;
    rec.queue = null;
    for (var i = 0; i < q.length; i++) q[i]();
    rec.blocked = false;
    if (!self._closed) self.session.receiveStreamWritable(sid);
  }, function (err) {
    self._ee.emit('error', err);
    self.session.close(SESSION_ERROR.INTERNAL_ERROR, 'could not open stream');
  });
};

WebTransportBinding.prototype._setOrder = function (sid, sendOrder) {
  var rec = this._streams[sid];
  if (!rec) return;
  rec.order = sendOrder;
  if (rec.writable && 'sendOrder' in rec.writable) rec.writable.sendOrder = sendOrder;
};

// After a write: a full writer means the transport is buffering — stop
// the session from handing over more until writer.ready says otherwise.
WebTransportBinding.prototype._checkPressure = function (sid, rec) {
  var self = this;
  var w = rec.writer;
  if (rec.blocked || rec.ended || w.desiredSize === null || w.desiredSize > 0) return;
  rec.blocked = true;
  this.session.receiveStreamBlocked(sid);
  w.ready.then(function () {
    rec.blocked = false;
    if (!self._closed && !rec.ended) self.session.receiveStreamWritable(sid);
  }, function () { /* errored: reported via writer.closed */ });
};

WebTransportBinding.prototype._attachWriter = function (sid, rec, writable) {
  var self = this;
  rec.writer = writable.getWriter();
  // The peer's STOP_SENDING errors our writable with its code.
  rec.writer.closed.then(null, function (err) {
    if (rec.ended || self._closed) return;
    rec.ended = true;
    if (!sessionGone(err)) self.session.receiveStopSending(sid, codeOf(err));
  });
};

WebTransportBinding.prototype._whenWritable = function (rec, fn) {
  if (rec.queue) rec.queue.push(fn);
  else fn();
};

WebTransportBinding.prototype._write = function (sid, bytes, fin) {
  var rec = this._streams[sid];
  if (!rec) return;
  var self = this;
  this._whenWritable(rec, function () {
    if (rec.ended) return;
    var w = rec.writer;
    if (bytes.length) w.write(bytes).then(null, function () { /* reported via writer.closed */ });
    if (fin) {
      rec.ended = true;
      // close() resolves once every byte and the FIN are acknowledged
      // ("all data committed"): the end of SUBGROUP_DELIVERY_TIMEOUT's
      // clock. Measured on Chromium 141 through a relay with a 400 ms round
      // trip: close() resolved one round trip after the FIN left, not when
      // it was queued.
      w.close().then(function () {
        if (!self._closed) self.session.receiveStreamFinished(sid);
      }, function () {});
      return;
    }
    self._checkPressure(sid, rec);
  });
};

WebTransportBinding.prototype._reset = function (sid, code) {
  var rec = this._streams[sid];
  if (!rec) return;
  this._whenWritable(rec, function () {
    if (rec.resetDone) return;
    rec.resetDone = true;
    rec.ended = true;
    // Also valid after FIN: SUBGROUP_DELIVERY_TIMEOUT resets a stream
    // whose data is not delivered yet. Chromium 141 sends RESET_STREAM for
    // an abort() while close() is still waiting for acknowledgments (both
    // promises reject; the peer gets the code), and nothing once all is
    // acknowledged.
    rec.writer.abort(streamError(code, 'reset')).then(null, function () {});
  });
};

WebTransportBinding.prototype._stopSending = function (sid, code) {
  var rec = this._streams[sid];
  if (!rec) return;
  rec.stopped = true;
  var cancel = function () {
    if (rec.reader) rec.reader.cancel(streamError(code, 'stop sending')).then(null, function () {});
  };
  // A local bidi stream may still be opening; its reader exists after that.
  if (rec.reader || !rec.queue) cancel();
  else rec.queue.push(cancel);
};


// ── Incoming streams ──────────────────────────────────────────────

WebTransportBinding.prototype._acceptLoop = function (incoming, kind) {
  var self = this;
  var reader = incoming.getReader();
  function next() {
    reader.read().then(function (r) {
      if (r.done || self._closed) return;
      var sid = self.session.receiveStreamOpen(kind);
      var rec = { writer: null, reader: null, queue: null, ended: false };
      self._streams[sid] = rec;
      if (kind === 'uni') {
        self._readLoop(sid, rec, r.value);
      } else {
        self._attachWriter(sid, rec, r.value.writable);
        self._readLoop(sid, rec, r.value.readable);
      }
      next();
    }, function () { /* transport closing; closed handler reports it */ });
  }
  next();
};

WebTransportBinding.prototype._readLoop = function (sid, rec, readable) {
  var self = this;
  var s = this.session;
  rec.reader = readable.getReader();
  function next() {
    rec.reader.read().then(function (r) {
      if (self._closed) return;
      if (r.done) { if (!rec.stopped) s.receiveStreamData(sid, EMPTY, true); return; }
      s.receiveStreamData(sid, r.value, false);
      next();
    }, function (err) {
      if (self._closed || rec.stopped || sessionGone(err)) return;
      s.receiveStreamReset(sid, codeOf(err));
    });
  }
  next();
};


// ── Datagrams ─────────────────────────────────────────────────────

WebTransportBinding.prototype._datagramLoop = function () {
  var d = this.transport.datagrams;
  if (!d || !d.readable) return;
  var self = this;
  var reader = d.readable.getReader();
  function next() {
    reader.read().then(function (r) {
      if (r.done || self._closed) return;
      self.session.receiveDatagram(r.value);
      next();
    }, function () {});
  }
  next();
};

// maxAge (ms, 0 = none): how long the datagram may wait in the browser's
// outgoing queue before it is better dropped (§ Delivery Timeouts). The
// W3C API sets this per transport (datagrams.outgoingMaxAge), so it is
// updated only when it changes; where the property does not exist the
// datagram goes without it.
WebTransportBinding.prototype._sendDatagram = function (bytes, maxAge) {
  var d = this.transport.datagrams;
  if (!d || !d.writable) return;
  if ('outgoingMaxAge' in d) {
    var want = maxAge ? maxAge : null;
    if (d.outgoingMaxAge !== want) { try { d.outgoingMaxAge = want; } catch (e) { /* not settable here */ } }
  }
  if (!this._datagramWriter) this._datagramWriter = d.writable.getWriter();
  // Datagrams are unreliable by nature: a failed write is a lost datagram.
  this._datagramWriter.write(bytes).then(null, function () {});
};


// ── Close ─────────────────────────────────────────────────────────

WebTransportBinding.prototype._closeTransport = function (code, reason) {
  if (this._closed) return;
  this._closed = true;
  try {
    this.transport.close({ closeCode: code, reason: reason || '' });
  } catch (e) { /* already closing */ }
  this._ee.emit('close', { code: code, reason: reason || '', local: true });
};
var __e = {};
__e["WebTransportBinding"] = WebTransportBinding;
return __e;
})();

// ── src/bindings/quico.js ────────────────────────────────────────────
var __m5 = (function () {
var EventEmitter = __m3["default"];
var ALPN = __m1.ALPN;
var SESSION_ERROR = __m1.SESSION_ERROR;
/**
 * moqt/src/bindings/quico.js — connects a MoqtSession to the server side of
 * a quico WebTransport session (the req / res of an extended CONNECT with
 * :protocol webtransport). Needs a quico with RESET_STREAM_AT, resetStream()
 * after end(), and the stream event 'committed'.
 *
 * quico is not imported: the binding takes the req / res the application
 * already has, and moqt stays dependency-free.
 *
 *   import quico from 'quico';
 *   quico.createServer({ key, cert }, function (req, res) {
 *     if (req.headers[':protocol'] !== 'webtransport') { …; return; }
 *     var session = new MoqtSession({ role: 'server' });
 *     var binding = new QuicoWebTransportBinding({ session: session, req: req, res: res });
 *     binding.on('error', function (err) { … });
 *     // the binding answered the CONNECT (200) and started the session
 *   });
 *
 * The client side needs nothing of its own: quico's WebTransport client is
 * the browser's API, so WebTransportBinding runs on it as it is.
 *
 * Why not WebTransportBinding on the server too: quico's streams have the
 * W3C views as well, but only its Node API carries what the W3C one cannot
 * say — RESET_STREAM_AT's reliable size (stream.resetStream(code,
 * { reliableSize })), and a write's backpressure without a Promise per chunk.
 *
 *   session → quico
 *     stream_open      res.createUni/BidirectionalStream({ sendOrder,
 *                      waitUntilAvailable }) — blocked until 'ready'
 *     stream_data      stream.write(); false → blocked until 'drain'; fin → end(),
 *                      and 'committed' (all acknowledged) → receiveStreamFinished
 *     stream_reset     stream.resetStream(code, { reliableSize }) — quico sends
 *                      RESET_STREAM_AT where the peer takes it, else RESET_STREAM
 *     stop_sending     stream.stopSending(code) — also what frees the peer's
 *                      stream credit for a unidirectional stream we gave up on
 *     stream_priority  stream.sendOrder
 *     datagram         res.sendDatagram(); maxAge → res.datagrams.outgoingMaxAge
 *     transport_close  res.closeSession(code, reason)
 *
 *   quico → session
 *     req 'stream' / 'unidirectionalStream'   receiveStreamOpen, then its
 *                                             'data' / 'end' as receiveStreamData
 *     stream 'peerReset' / 'peerStopSending'  receiveStreamReset / receiveStopSending
 *     req 'datagram'                          receiveDatagram
 *     req 'close' (req.closeInfo)             transportClosed
 *     req 'draining'                          binding 'draining' — the
 *                                             application's to act on (GOAWAY)
 *
 * The largest datagram is read from res.maxDatagramSize() again before each
 * datagram and each arriving one: it grows as quico learns the path MTU.
 *
 * WT-Protocol: a client that offers protocols (WT-Available-Protocols) and
 * not ours is refused (400) — it speaks another MOQT version. One that offers
 * none is accepted, as the WebTransport binding accepts a server that names
 * none.
 */




var EMPTY = new Uint8Array(0);

function u8(b) {
  return b instanceof Uint8Array ? b : new Uint8Array(b);
}

// The protocols a client offered: quico parses them (req.webTransportProtocols);
// otherwise from the header, an RFC 8941 list of strings.
function offeredProtocols(req) {
  if (Array.isArray(req.webTransportProtocols)) return req.webTransportProtocols;
  var h = req.headers && req.headers['wt-available-protocols'];
  if (!h) return [];
  var out = [], re = /"((?:[^"\\]|\\.)*)"/g, m;
  while ((m = re.exec(String(h)))) out.push(m[1]);
  return out;
}

/**
 * @param {object} options
 * @param {MoqtSession} options.session
 * @param {object} options.req         quico's request of the CONNECT
 * @param {object} options.res         quico's response
 * @param {boolean} [options.autoStart=true]  call session.start() once accepted
 * @param {boolean} [options.accept=true]     answer the CONNECT here (200, and
 *                                            WT-Protocol when offered); false:
 *                                            the application already has
 */
function QuicoWebTransportBinding(options) {
  if (!options || !options.session) throw new TypeError('QuicoWebTransportBinding: options.session is required');
  if (!options.req || !options.res) throw new TypeError('QuicoWebTransportBinding: options.req and options.res are required');

  this._ee = new EventEmitter();
  this.session = options.session;
  this.req = options.req;
  this.res = options.res;
  this.protocol = '';
  this._streams = {};          // sid → { stream, blocked, ended, readDone }
  this._closed = false;

  var self = this;
  var s = this.session;
  var req = this.req, res = this.res;
  s.useTransport('webtransport');   // § PATH, § AUTHORITY: not over WebTransport

  if (options.accept !== false) {
    var offered = offeredProtocols(req);
    if (offered.length && offered.indexOf(ALPN) < 0) {
      res.writeHead(400);
      res.end();
      this._closed = true;
      var why = 'the client offers ' + offered.join(', ') + ', not ' + ALPN;
      setTimeout(function () {
        self._ee.emit('error', new Error('QuicoWebTransportBinding: ' + why));
        s.transportClosed({ code: SESSION_ERROR.PROTOCOL_VIOLATION, reason: 'unsupported version' });
      }, 0);
      return;
    }
    if (offered.length) { res.setWebTransportProtocol(ALPN); this.protocol = ALPN; }
    res.writeHead(200);
  }

  // ── session → transport ──
  s.on('stream_open',  function (sid, kind, sendOrder) { self._open(sid, kind, sendOrder); });
  s.on('stream_priority', function (sid, sendOrder) { self._setOrder(sid, sendOrder); });
  s.on('stream_data',  function (sid, bytes, fin) { self._write(sid, bytes, fin); });
  s.on('stream_reset', function (sid, code, reliableSize) { self._reset(sid, code, reliableSize); });
  s.on('stop_sending', function (sid, code) { self._stopSending(sid, code); });
  s.on('datagram',     function (bytes, maxAge) { self._sendDatagram(bytes, maxAge); });
  s.on('transport_close', function (code, reason) { self._closeTransport(code, reason); });

  // ── transport → session ──
  req.on('stream', function (stream) { self._incoming(stream, 'bidi'); });
  req.on('unidirectionalStream', function (stream) { self._incoming(stream, 'uni'); });
  req.on('datagram', function (d) {
    if (self._closed) return;
    self._updateDatagramSize();
    s.receiveDatagram(u8(d));
  });
  req.on('draining', function () { self._ee.emit('draining'); });
  req.on('close', function () {
    var info = req.closeInfo || {};
    self._gone({ code: info.closeCode !== undefined ? info.closeCode : 0, reason: info.reason || '' });
  });

  this._updateDatagramSize();
  if (options.autoStart !== false) s.start();
}

QuicoWebTransportBinding.prototype.on = function (event, fn) { this._ee.on(event, fn); return this; };
QuicoWebTransportBinding.prototype.off = function (event, fn) { this._ee.off(event, fn); return this; };

QuicoWebTransportBinding.prototype._gone = function (info) {
  if (this._closed) return;
  this._closed = true;
  this.session.transportClosed(info);
  this._ee.emit('close', info);
};

QuicoWebTransportBinding.prototype._updateDatagramSize = function () {
  var n = typeof this.res.maxDatagramSize === 'function' ? this.res.maxDatagramSize() : 0;
  if (n > 0) this.session.setMaxDatagramSize(n);
};

// A stream's own errors are reported through 'peerReset' / 'peerStopSending'
// and 'close'; an 'error' event with no listener would end the process.
function quiet(stream) {
  stream.on('error', function () {});
}


// ── Outgoing streams ──────────────────────────────────────────────

QuicoWebTransportBinding.prototype._open = function (sid, kind, sendOrder) {
  var self = this, s = this.session;
  var opts = { waitUntilAvailable: true };
  if (typeof sendOrder === 'number') opts.sendOrder = sendOrder;
  var stream = kind === 'uni' ? this.res.createUnidirectionalStream(opts, null)
                              : this.res.createBidirectionalStream(opts, null);
  if (!stream) {
    this._ee.emit('error', new Error('QuicoWebTransportBinding: could not open a stream'));
    s.close(SESSION_ERROR.INTERNAL_ERROR, 'could not open stream');
    return;
  }
  quiet(stream);
  var rec = { stream: stream, blocked: false, ended: false, readDone: kind === 'uni' };
  this._streams[sid] = rec;
  // Bytes written before it opens wait in quico; the session holds back
  // until it is open (past the peer's MAX_STREAMS it may not be at once).
  if (stream.pending) {
    rec.blocked = true;
    s.receiveStreamBlocked(sid);
    stream.once('ready', function () { self._unblock(sid, rec); });
  }
  this._watchSend(sid, rec);
  if (kind === 'bidi') this._watchRead(sid, rec);
};

QuicoWebTransportBinding.prototype._unblock = function (sid, rec) {
  if (!rec.blocked || rec.ended || this._closed) return;
  // Still over the high-water mark: 'drain' will say.
  if (rec.stream.writableNeedDrain) return;
  rec.blocked = false;
  this.session.receiveStreamWritable(sid);
};

QuicoWebTransportBinding.prototype._watchSend = function (sid, rec) {
  var self = this, s = this.session, stream = rec.stream;
  stream.on('drain', function () { if (!stream.pending) self._unblock(sid, rec); });
  // STOP_SENDING from the peer: our writing is over.
  stream.on('peerStopSending', function (code) {
    if (self._closed || rec.ended) return;
    rec.ended = true;
    if (code !== null) s.receiveStopSending(sid, code);   // null: the session going (see peerReset)
  });
};

QuicoWebTransportBinding.prototype._setOrder = function (sid, sendOrder) {
  var rec = this._streams[sid];
  if (rec && rec.stream.sendState !== null) rec.stream.sendOrder = sendOrder;
};

QuicoWebTransportBinding.prototype._write = function (sid, bytes, fin) {
  var rec = this._streams[sid];
  if (!rec || rec.ended) return;
  var self = this, stream = rec.stream;
  if (bytes.length && !stream.write(bytes) && !rec.blocked && !fin) {
    rec.blocked = true;
    this.session.receiveStreamBlocked(sid);
  }
  if (fin) {
    rec.ended = true;
    // 'committed': every byte and the FIN acknowledged — the transport's
    // "all data committed", where § Delivery Timeouts stops
    // SUBGROUP_DELIVERY_TIMEOUT's clock. Not end()'s callback: that only
    // says the bytes were handed to QUIC, and under loss a subgroup past its
    // timeout would never be reset. A stream reset first never commits.
    stream.once('committed', function () { if (!self._closed) self.session.receiveStreamFinished(sid); });
    stream.end();
  }
};

// reliableSize (RESET_STREAM_AT): the first bytes the session wrote that
// still reach the peer — counted as quico counts them, the application's
// bytes, the WebTransport header aside.
QuicoWebTransportBinding.prototype._reset = function (sid, code, reliableSize) {
  var rec = this._streams[sid];
  if (!rec) return;
  rec.ended = true;
  // Also after the FIN ('finished'): what is not acknowledged yet is dropped
  // (SUBGROUP_DELIVERY_TIMEOUT). Nothing to do once committed (all
  // acknowledged), reset or stopped.
  var state = rec.stream.sendState;
  if (state !== 'open' && state !== 'finished') return;
  rec.stream.resetStream(code, reliableSize ? { reliableSize: reliableSize } : undefined);
};

QuicoWebTransportBinding.prototype._stopSending = function (sid, code) {
  var rec = this._streams[sid];
  if (!rec) return;
  rec.stopped = true;
  if (rec.stream.recvState === 'open') rec.stream.stopSending(code);
};


// ── Incoming streams ──────────────────────────────────────────────

QuicoWebTransportBinding.prototype._incoming = function (stream, kind) {
  if (this._closed) return;
  quiet(stream);
  var sid = this.session.receiveStreamOpen(kind);
  var rec = { stream: stream, blocked: false, ended: kind === 'uni', readDone: false };
  this._streams[sid] = rec;
  this._watchRead(sid, rec);
  if (kind === 'bidi') this._watchSend(sid, rec);
};

QuicoWebTransportBinding.prototype._watchRead = function (sid, rec) {
  var self = this, s = this.session, stream = rec.stream;
  stream.on('data', function (chunk) {
    if (self._closed || rec.readDone || rec.stopped) return;
    s.receiveStreamData(sid, u8(chunk), false);
  });
  // A RESET_STREAM ends the reading too ('end' follows) — not a FIN.
  // Without an application code (null) it is the session going, not the
  // stream: WebTransport resets a closed session's streams with
  // WT_SESSION_GONE, an HTTP/3 code — and those resets can arrive before
  // the session's own close. Passed on, the control stream's would read
  // as a protocol violation; req 'close' brings the real reason.
  stream.on('peerReset', function (code) {
    if (self._closed || rec.readDone) return;
    rec.readDone = true;
    if (code === null) return;
    if (!rec.stopped) s.receiveStreamReset(sid, code);
  });
  stream.on('end', function () {
    if (self._closed || rec.readDone) return;
    rec.readDone = true;
    if (!rec.stopped) s.receiveStreamData(sid, EMPTY, true);
  });
};


// ── Datagrams ─────────────────────────────────────────────────────

// maxAge (ms, 0 = none): how long the datagram may wait in quico's queue
// before it is better dropped (§ Delivery Timeouts) — the session's
// outgoingMaxAge, set only when it changes.
QuicoWebTransportBinding.prototype._sendDatagram = function (bytes, maxAge) {
  if (this._closed) return;
  var d = this.res.datagrams;
  if (d && 'outgoingMaxAge' in d) {
    var want = maxAge ? maxAge : null;
    if (d.outgoingMaxAge !== want) { try { d.outgoingMaxAge = want; } catch (e) { /* not settable */ } }
  }
  // A datagram is unreliable: one quico refuses (too large for the path
  // just now) is a lost datagram.
  this.res.sendDatagram(bytes);
  this._updateDatagramSize();
};


// ── Close ─────────────────────────────────────────────────────────

QuicoWebTransportBinding.prototype._closeTransport = function (code, reason) {
  if (this._closed) return;
  this._closed = true;
  try { this.res.closeSession(code >>> 0, reason || ''); } catch (e) { /* already closing */ }
  this._ee.emit('close', { code: code, reason: reason || '', local: true });
};
var __e = {};
__e["QuicoWebTransportBinding"] = QuicoWebTransportBinding;
return __e;
})();

// ── src/reorder.js ───────────────────────────────────────────────────
var __m6 = (function () {
var EventEmitter = __m3["default"];
var OBJECT_STATUS = __m1.OBJECT_STATUS;
var PROPERTY = __m1.PROPERTY;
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
 * silently, unknown / timed-out ones are reported as 'skip' — either
 * way, never waited for.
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
  var gid = obj.groupId, oid = obj.objectId;
  if (this._group !== null && (gid < this._group || (gid === this._group && oid < this._next))) {
    if (obj.status === undefined || obj.status === OBJECT_STATUS.NORMAL) this._ee.emit('late', obj);
    return;
  }
  var g = this._entry(gid);
  if (obj.datagram || obj.subgroupId === null || obj.subgroupId === undefined) g.unordered = true;
  else {
    var last = g.seen.get(obj.subgroupId);
    if (last !== undefined) g.multi = true;             // a stream carrying several objects
    if (last === undefined || oid > last) g.seen.set(obj.subgroupId, oid);
    g.stalled.delete(obj.subgroupId);
  }

  // Fast path: exactly the next object, nothing held — no copy.
  var normal = obj.status === undefined || obj.status === OBJECT_STATUS.NORMAL;
  if (normal && gid === this._group && oid === this._next && this._buffered === 0 &&
      this._timer === null) {
    this._next++;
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
 * 'range' event): { kind: 'nonexistent' | 'unknown' | 'timedout',
 * from: {group, object}, to: {group, object} } inclusive.
 */
Reorderer.prototype.markRange = function (r) {
  if (this._closed) return;
  var report = r.kind !== 'nonexistent';
  var fg = Number(r.from.group), tg = Number(r.to.group);
  var fo = Number(r.from.object), to = r.to.object === Infinity ? Infinity : Number(r.to.object);
  if (fg === tg) {
    this._gap(fg, fo, to === Infinity ? Infinity : to + 1, report);
  } else {
    this._gap(fg, fo, Infinity, report);                  // tail of the first group
    this._gap(tg, 0, to === Infinity ? Infinity : to + 1, report);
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
        this._next++;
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
    this._group = this._group + 1;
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
var __e = {};
__e["Reorderer"] = Reorderer;
return __e;
})();

// ── src/publisher.js ─────────────────────────────────────────────────
var __m7 = (function () {
var OBJECT_STATUS = __m1.OBJECT_STATUS;
var FETCH_RANGE = __m1.FETCH_RANGE;
var REQUEST_ERROR = __m1.REQUEST_ERROR;
var STREAM_RESET = __m1.STREAM_RESET;
var PUBLISH_DONE = __m1.PUBLISH_DONE;
var PROPERTY = __m1.PROPERTY;
var resolveLocationFilter = __m1.resolveLocationFilter;
var inLocationRange = __m1.inLocationRange;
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
function TrackPublisher(opts) {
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

function TrackCache(opts) {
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
var __e = {};
__e["TrackPublisher"] = TrackPublisher;
__e["TrackCache"] = TrackCache;
return __e;
})();

// ── src/msf.js ───────────────────────────────────────────────────────
var __m8 = (function () {
var EventEmitter = __m3["default"];
var TrackPublisher = __m7.TrackPublisher;
var Reorderer = __m6.Reorderer;
var PROPERTY = __m1.PROPERTY;
var renderNamespace = __m1.renderNamespace;
var getProperty = __m1.getProperty;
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






var MSF_VERSION = 'draft-01';
// "draft-01" (the convention the draft states and its examples now use)
// and "1" (what the published draft-01 examples showed).
var KNOWN_VERSIONS = { 'draft-01': true, '1': true };

var CATALOG_TRACK = 'catalog';

// § MSF Properties
var MSF_PROPERTY = { COMPRESSION: 0x78 };
var MSF_COMPRESSION = { NONE: 0, GZIP: 1 };

var PACKAGING = {
  LOC: 'loc', MEDIA_TIMELINE: 'mediatimeline', EVENT_TIMELINE: 'eventtimeline',
  MOQLOG: 'moqlog', MOQMETRICS: 'moqmetrics', CATALOG: 'catalog',
};

// § Initialization properties. A LOC track's init data: video config may
// change (resolution) so it rides on the first object of every group;
// audio config is fixed, so it is a track property. locTrack() points
// tracks at these; buildCatalog() adds the entries a catalog refers to.
var LOC_INIT_DATA = {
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
function validateCatalog(cat) {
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
function parseCatalogObject(bytes) {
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
function applyDelta(catalog, delta, opts) {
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
function buildCatalog(cat) {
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
function buildDelta(ops, generatedAt) {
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
function locTrack(o) {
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
function CatalogPublisher(opts) {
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

function CatalogSubscriber(opts) {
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
function subscribeCatalog(session, namespace, cb, o) {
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

function gzipSupported() {
  return typeof DecompressionStream === 'function' && typeof CompressionStream === 'function';
}

function gunzip(bytes, cb) { run(typeof DecompressionStream === 'function' ? DecompressionStream : null, bytes, cb); }
function gzip(bytes, cb) { run(typeof CompressionStream === 'function' ? CompressionStream : null, bytes, cb); }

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
var __e = {};
__e["MSF_VERSION"] = MSF_VERSION;
__e["CATALOG_TRACK"] = CATALOG_TRACK;
__e["MSF_PROPERTY"] = MSF_PROPERTY;
__e["MSF_COMPRESSION"] = MSF_COMPRESSION;
__e["PACKAGING"] = PACKAGING;
__e["LOC_INIT_DATA"] = LOC_INIT_DATA;
__e["validateCatalog"] = validateCatalog;
__e["parseCatalogObject"] = parseCatalogObject;
__e["applyDelta"] = applyDelta;
__e["buildCatalog"] = buildCatalog;
__e["buildDelta"] = buildDelta;
__e["locTrack"] = locTrack;
__e["CatalogPublisher"] = CatalogPublisher;
__e["CatalogSubscriber"] = CatalogSubscriber;
__e["subscribeCatalog"] = subscribeCatalog;
__e["gzipSupported"] = gzipSupported;
__e["gunzip"] = gunzip;
__e["gzip"] = gzip;
return __e;
})();

// ── src/loc.js ───────────────────────────────────────────────────────
var __m9 = (function () {
var EventEmitter = __m3["default"];
var PROPERTY = __m1.PROPERTY;
var allProperties = __m1.allProperties;
var buildImmutable = __m1.buildImmutable;
var Reorderer = __m6.Reorderer;
var TrackPublisher = __m7.TrackPublisher;
/**
 * moqt/src/loc.js — LOC packaging of WebCodecs chunks
 * (draft-ietf-moq-loc-04).
 *
 * LOC maps one EncodedVideoChunk / EncodedAudioChunk to one MOQT object:
 * the chunk's bytes, untouched, are the payload; metadata rides as Object
 * Properties a relay can read:
 *
 *   0x10 TIMESTAMP            vi64, in TIMESCALE units
 *   0x08 TIMESCALE            vi64 units per second (Track or Object).
 *                             Absent → TIMESTAMP is wall-clock µs since
 *                             the Unix epoch
 *   0x0D VIDEO_CONFIG         bytes: VideoDecoderConfig.description
 *   0x0F AUDIO_CONFIG         bytes: AudioDecoderConfig.description
 *   0x0C AUDIO_LEVEL          vi64, low 8 bits = RFC 6464 byte
 *   0x09 VIDEO_FRAME_MARKING  1-3 bytes, RFC 9626
 *
 * (LOC Private Properties exist only with Secure Objects; without
 * encryption the payload is the chunk alone.)
 *
 * Choices where the draft allows more than one placement (it lists
 * TIMESCALE and both configs as "Track, Object"; moq-wg/loc #16, #18 and
 * #30 are still open on this):
 *
 *   TIMESCALE    once, as a Track Property (1 000 000: WebCodecs
 *                timestamps are media-time µs, not wall-clock)
 *   VIDEO_CONFIG on every keyframe that has a description — a late
 *                joiner starts at a keyframe, and a resolution change
 *                carries its new config on the keyframe it applies to
 *   AUDIO_CONFIG once, as a Track Property (one object per chunk would
 *                put ~19 B of OpusHead on every 20 ms packet); on an
 *                object only when it changes mid-track
 *
 * The receiver accepts every placement: an object's value wins over the
 * track's.
 *
 * Object model (LOC § Examples):
 *   video  a keyframe opens a group; Object ID counts frames from 0 in
 *          decode order. Temporal layer N (metadata.svc.temporalLayerId)
 *          rides in Subgroup N, with VIDEO_FRAME_MARKING
 *   audio  every chunk is its own group, object 0
 *
 * Three parts:
 *   buildLocProperties / parseLocProperties  pure
 *   LocPublisher   encoder output → TrackWriter(s)
 *   LocSubscriber  Track objects → decoder input, in order, with frames
 *                  whose references are missing dropped
 */






var MICROS = 1000000;


// ═══════════════════════════════════════════════════════════════════
//  Pure: LOC properties ⇄ MOQT property list
// ═══════════════════════════════════════════════════════════════════

/**
 * @param {object} m
 *   timestamp     integer ≥ 0, in timescale units
 *   timescale     units per second (omit when it travels on the track)
 *   videoConfig   Uint8Array
 *   audioConfig   Uint8Array
 *   audioLevel    { level: 0..127 (−dBov), voice: bool }
 *   frameMarking  { start, end, independent, discardable, baseSync,
 *                   tid, lid, tl0PicIdx } — see buildFrameMarking
 * @returns {Array<{type, value}>}
 */
function buildLocProperties(m) {
  var p = [];
  if (m.timestamp !== undefined) p.push({ type: PROPERTY.TIMESTAMP, value: checkUint(m.timestamp, 'timestamp') });
  if (m.timescale !== undefined) p.push({ type: PROPERTY.TIMESCALE, value: checkUint(m.timescale, 'timescale') });
  if (m.videoConfig) p.push({ type: PROPERTY.VIDEO_CONFIG, value: m.videoConfig });
  if (m.audioConfig) p.push({ type: PROPERTY.AUDIO_CONFIG, value: m.audioConfig });
  if (m.audioLevel) p.push({ type: PROPERTY.AUDIO_LEVEL, value: buildAudioLevel(m.audioLevel) });
  if (m.frameMarking) p.push({ type: PROPERTY.VIDEO_FRAME_MARKING, value: buildFrameMarking(m.frameMarking) });
  return p;
}

/**
 * The LOC fields of a property list (Track or Object). Other properties
 * are ignored; a malformed LOC value throws.
 */
function parseLocProperties(list) {
  var m = {};
  if (!list) return m;
  // § Immutable Properties: LOC properties may sit inside 0xB too; a value
  // in the mutable list comes first, so read the expanded list backwards.
  list = allProperties(list).slice().reverse();
  for (var i = 0; i < list.length; i++) {
    var t = list[i].type, v = list[i].value;
    if (t === PROPERTY.TIMESTAMP) m.timestamp = Number(v);
    else if (t === PROPERTY.TIMESCALE) {
      if (!Number(v)) throw new Error('LOC: TIMESCALE must be non-zero');
      m.timescale = Number(v);
    }
    else if (t === PROPERTY.VIDEO_CONFIG) m.videoConfig = v;
    else if (t === PROPERTY.AUDIO_CONFIG) m.audioConfig = v;
    else if (t === PROPERTY.AUDIO_LEVEL) m.audioLevel = parseAudioLevel(v);
    else if (t === PROPERTY.VIDEO_FRAME_MARKING) m.frameMarking = parseFrameMarking(v);
  }
  return m;
}

// RFC 6464 § 3: V (voice activity) in the top bit, level 0..127 below.
function buildAudioLevel(a) {
  var level = a.level | 0;
  if (level < 0 || level > 127) throw new RangeError('LOC: audio level must be 0..127');
  return (a.voice ? 0x80 : 0) | level;
}

function parseAudioLevel(v) {
  var b = Number(v) & 0xff;
  return { level: b & 0x7f, voice: (b & 0x80) !== 0 };
}

/**
 * RFC 9626 frame marking.
 *   1 byte  |S|E|I|D|B| TID |         when lid and tl0PicIdx are absent
 *   2 bytes ... + LID
 *   3 bytes ... + TL0PICIDX
 * For a non-scalable stream B and TID are zero (the RFC's short form).
 */
function buildFrameMarking(f) {
  var tid = f.tid | 0;
  if (tid < 0 || tid > 7) throw new RangeError('LOC: frame marking TID must be 0..7');
  var b0 = (f.start !== false ? 0x80 : 0) | (f.end !== false ? 0x40 : 0) |
           (f.independent ? 0x20 : 0) | (f.discardable ? 0x10 : 0) |
           (f.baseSync && tid ? 0x08 : 0) | tid;
  if (f.tl0PicIdx !== undefined) return new Uint8Array([b0, (f.lid | 0) & 0xff, f.tl0PicIdx & 0xff]);
  if (f.lid !== undefined) return new Uint8Array([b0, f.lid & 0xff]);
  return new Uint8Array([b0]);
}

function parseFrameMarking(b) {
  if (!b || b.length < 1 || b.length > 4) throw new Error('LOC: VIDEO_FRAME_MARKING must be 1-4 bytes');
  var f = {
    start: (b[0] & 0x80) !== 0, end: (b[0] & 0x40) !== 0,
    independent: (b[0] & 0x20) !== 0, discardable: (b[0] & 0x10) !== 0,
    baseSync: (b[0] & 0x08) !== 0, tid: b[0] & 0x07,
  };
  if (b.length >= 2) f.lid = b[1];
  if (b.length >= 3) f.tl0PicIdx = b[2];
  return f;
}

function checkUint(v, what) {
  if (typeof v !== 'number' || v < 0 || v !== Math.floor(v) || v > Number.MAX_SAFE_INTEGER) {
    throw new RangeError('LOC: ' + what + ' must be an integer ≥ 0, got ' + v);
  }
  return v;
}

function toBytes(d) {
  if (!d) return null;
  if (d instanceof Uint8Array) return d;
  if (ArrayBuffer.isView(d)) return new Uint8Array(d.buffer, d.byteOffset, d.byteLength);
  return new Uint8Array(d);
}

function sameBytes(a, b) {
  if (a === b) return true;
  if (!a || !b || a.length !== b.length) return false;
  for (var i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

function chunkBytes(chunk) {
  if (typeof chunk.copyTo === 'function' && chunk.byteLength !== undefined) {
    var out = new Uint8Array(chunk.byteLength);
    chunk.copyTo(out);
    return out;
  }
  return toBytes(chunk.data);
}


// ═══════════════════════════════════════════════════════════════════
//  LocPublisher — encoder output → MOQT objects
// ═══════════════════════════════════════════════════════════════════
//
//   var pub = new LocPublisher({ kind: 'video', scalabilityMode: 'L1T2' });
//   encoder output: function (chunk, metadata) { pub.write(chunk, metadata); }
//   session.on('subscribe', function (sub) { pub.accept(sub); });
//
// A TrackPublisher (src/publisher.js): one track, every subscriber,
// accept() / addWriter(), group numbering, the cache for fills — all
// from there. What LOC adds: a keyframe opens a group (every audio chunk
// is one), the LOC properties, and which subgroup an object rides in.
//
// Video keeps the current group (GOP) in a TrackCache (`cacheGroups`,
// default 1; 0 = none), so a subscriber that asks for a fill gets a
// picture at once instead of waiting for the next keyframe. Audio keeps
// nothing by default: every chunk is its own group.

/**
 * @param {object} opts
 *   kind             'video' | 'audio'
 *   scalabilityMode  the encoder's, e.g. 'L1T3' — lets frame marking say
 *                    which frames are discardable / base-layer synced
 *   firstGroupId     default Date.now() (see TrackPublisher)
 *   cacheGroups      groups kept for fills (video 1, audio 0)
 *   cacheBytes       cap on the cache, default 16 MB
 *   immutable        true: the LOC properties travel inside Immutable
 *                    Properties (0xB), which relays must pass unchanged
 *   delivery         'subgroup' (default) | 'datagram' | 'deltas' (video:
 *                    keyframes on streams, other frames as datagrams) — an
 *                    object too large for a datagram on a subscriber's
 *                    transport goes on a stream instead, for that subscriber
 *                    (§ Objects: the original publisher picks each object's
 *                    mode; TrackWriter datagram 'fit')
 *   maxDatagramPayload  optional: payloads above this go on streams even
 *                    where a datagram would fit (default: no such limit)
 *   minGroupMs       video: the shortest group (GOP) a subscriber's request
 *                    for a new one may cause — 'keyframeRequest' waits until
 *                    the current group is that old (default 0)
 *
 * Events: 'keyframeRequest' (video) — a subscriber asked for a new group
 * (§ NEW GROUP REQUEST; the track declares DYNAMIC_GROUPS): encode the
 * next frame with { keyFrame: true }.
 */
function LocPublisher(opts) {
  if (!opts || (opts.kind !== 'video' && opts.kind !== 'audio')) {
    throw new TypeError("LocPublisher: kind must be 'video' or 'audio'");
  }
  var self = this;
  TrackPublisher.call(this, {
    firstGroupId: opts.firstGroupId,
    cacheGroups: opts.cacheGroups !== undefined ? opts.cacheGroups : (opts.kind === 'video' ? 1 : 0),
    cacheBytes: opts.cacheBytes,
    trackProperties: function () { return self._wrap(self._locTrackProperties()); },
    ready: opts.kind === 'video',               // audio: after the encoder's first output
    // Video: a new group is a keyframe, so a subscriber may ask for one
    // (§ NEW GROUP REQUEST) → 'keyframeRequest'. Audio groups are single
    // chunks already.
    onNewGroup: opts.kind === 'video' ? function () { self._keyframeRequested(); } : null,
  });
  this._ee = new EventEmitter();
  this._minGroupMs = opts.minGroupMs || 0;
  if (opts.delivery !== undefined && opts.delivery !== 'subgroup' && opts.delivery !== 'datagram' && opts.delivery !== 'deltas') {
    throw new TypeError("LocPublisher: delivery is 'subgroup', 'datagram' or 'deltas'");
  }
  this._delivery = opts.delivery || 'subgroup';
  this._maxDatagramPayload = opts.maxDatagramPayload || Infinity;
  this._immutable = !!opts.immutable;
  this._groupStartedAt = 0;
  this._keyTimer = null;
  this.kind = opts.kind;
  this._layers = temporalLayers(opts.scalabilityMode);
  this._tl0 = -1;
  this._videoConfig = null;
  this._audioConfig = null;
}
LocPublisher.prototype = Object.create(TrackPublisher.prototype);
LocPublisher.prototype.constructor = LocPublisher;

LocPublisher.prototype.on = function (ev, fn) { this._ee.on(ev, fn); return this; };

// opts.immutable: the LOC properties go inside Immutable Properties, where
// relays cannot change them — what end-to-end protection builds on.
LocPublisher.prototype._wrap = function (props) {
  if (!this._immutable || !props.length) return props;
  return [{ type: PROPERTY.IMMUTABLE_PROPERTIES, value: buildImmutable(props) }];
};

// 'keyframeRequest': encode the next frame as a keyframe (encoder.encode(
// frame, { keyFrame: true })) — a subscriber asked for a new group. With
// opts.minGroupMs, not before the current group is that old.
LocPublisher.prototype._keyframeRequested = function () {
  var self = this;
  if (this._keyTimer) return;
  var wait = this._minGroupMs - (Date.now() - this._groupStartedAt);
  if (wait <= 0) { this._ee.emit('keyframeRequest'); return; }
  this._keyTimer = setTimeout(function () { self._keyTimer = null; self._ee.emit('keyframeRequest'); }, wait);
};
LocPublisher.prototype.off = function (ev, fn) { this._ee.off(ev, fn); return this; };

// Track Properties: TIMESCALE, and the audio description once known.
LocPublisher.prototype._locTrackProperties = function () {
  var m = { timescale: MICROS };
  if (this._audioConfig) m.audioConfig = this._audioConfig;
  return buildLocProperties(m);
};

/**
 * Package one encoder output and write it to every writer.
 * @param chunk     EncodedVideoChunk / EncodedAudioChunk, or
 *                  { type, timestamp, data }
 * @param metadata  the encoder's second output argument
 * @param extra     { audioLevel: { level, voice } } — level from the PCM
 *                  before encoding (e.g. media-processing computeAudioDbov)
 * @returns {object|null} { groupId, subgroupId, objectId } or null when
 *                  dropped (a delta frame before the first keyframe)
 */
LocPublisher.prototype.write = function (chunk, metadata, extra) {
  var dc = metadata && metadata.decoderConfig;
  var m = { timestamp: Math.round(chunk.timestamp) };
  var tid;

  if (this.kind === 'video') {
    if (dc) this._videoConfig = dc.description ? toBytes(dc.description).slice() : null;
    var key = chunk.type === 'key';
    if (key) {
      this.startGroup();
      this._groupStartedAt = Date.now();
      if (this._keyTimer) { clearTimeout(this._keyTimer); this._keyTimer = null; }   // request met
    }
    else if (this._groupId === null) return null;
    if (key && this._videoConfig) m.videoConfig = this._videoConfig;
    var svc = metadata && metadata.svc;
    if (svc && svc.temporalLayerId !== undefined) {
      tid = svc.temporalLayerId;
      m.frameMarking = this._marking(key, tid);
    }
  } else {
    this.startGroup();
    if (dc) {
      var desc = dc.description ? toBytes(dc.description).slice() : null;
      if (this._ready && !sameBytes(desc, this._audioConfig)) m.audioConfig = desc;   // changed mid-track
      this._audioConfig = desc;
    }
    if (extra && extra.audioLevel) m.audioLevel = extra.audioLevel;
  }

  // END_OF_GROUP header bit: with a single layer (and audio, one chunk a
  // group) this subgroup holds the group's last object.
  var payload = chunkBytes(chunk);
  var wantDatagram = this._delivery === 'datagram' || (this._delivery === 'deltas' && chunk.type !== 'key');
  var datagram = wantDatagram && payload.length <= this._maxDatagramPayload ? 'fit' : false;
  // With datagrams in the mix no stream may say it holds the group's end.
  var single = this._delivery === 'subgroup' && (this.kind === 'audio' || !(this._layers > 1));
  var obj = this.publish({ subgroupId: this._subgroupFor(tid), properties: this._wrap(buildLocProperties(m)),
                           payload: payload, lastSubgroup: single, datagram: datagram });
  if (this.kind === 'audio') this.setReady();
  return { groupId: obj.groupId, subgroupId: obj.subgroupId, objectId: obj.objectId };
};

// Which stream (subgroup) an object rides in — the one place that decides.
// One subgroup per temporal layer, so a group is one stream per layer
// (LOC § Examples; MOQT § Subgroups: objects that depend on each other
// share a stream). MSF § Media transmission says "each MOQT Object MUST be
// mapped to a new MOQT Stream" — it contradicts LOC's examples and
// MOQT's subgroup model and looks inherited from MOQT's removed
// stream-per-object mode, so we expect it to change. If it stays: return
// a fresh subgroup per object here (e.g. the Object ID). Receivers
// handle both mappings either way.
LocPublisher.prototype._subgroupFor = function (tid) {
  return tid === undefined ? 0 : tid;
};

// RFC 9626 marking for an L1Tn stream. What the sender "knows" (the RFC
// requires D and B to be 0 otherwise), for the L1T2 / L1T3 structures
// WebCodecs encoders produce:
//   D  the top temporal layer is never referenced
//   B  layer 1 references only layer 0
// TL0PICIDX counts base-layer frames, so a receiver can tell a missing
// base frame from the gap in it.
LocPublisher.prototype._marking = function (key, tid) {
  if (tid === 0) this._tl0 = (this._tl0 + 1) & 0xff;
  var n = this._layers;
  return {
    independent: key, tid: tid, lid: 0, tl0PicIdx: this._tl0 < 0 ? 0 : this._tl0,
    discardable: n > 1 && tid === n - 1,
    baseSync: n > 1 && tid === 1,
  };
};

function temporalLayers(mode) {
  var m = /^L1T([1-3])$/.exec(mode || '');
  return m ? +m[1] : 0;
}


// ═══════════════════════════════════════════════════════════════════
//  LocSubscriber — MOQT objects → decoder input
// ═══════════════════════════════════════════════════════════════════
//
//   var sub = new LocSubscriber({ kind: 'video', track: track });
//   sub.on('config', function (c) { decoder.configure({ codec: fromCatalog, description: c.description }); });
//   sub.on('chunk',  function (c) { decoder.decode(new EncodedVideoChunk(c)); });
//
// The codec string is not part of LOC (it comes from the MSF catalog);
// 'config' carries only what LOC carries. Codecs without a description
// (VP8, VP9, Annex-B) never emit 'config': configure from the catalog.
//
// Order and dependencies:
//   - Objects go through a Reorderer (Group, then Object ID order).
//   - Video starts at a keyframe and, after any loss it cannot repair,
//     waits for the next one. "Keyframe" is the I bit of the frame
//     marking, or Object 0 of a group (LOC: object 0 is the IDR frame).
//   - With frame marking (SVC), loss is narrowed per RFC 9626:
//       a base frame whose TL0PICIDX skips one → a base frame is missing
//         → everything waits for a keyframe;
//       an upper-layer frame whose TL0PICIDX is not the last base frame
//         delivered → its base is missing → dropped;
//       after an unknown gap, upper-layer frames are dropped until a
//         base frame or one marked B (depends only on the base layer).
//   - Audio chunks are independent: nothing is ever dropped for
//     dependencies.
//
// Events:
//   'config' { description }            before the first chunk it applies to
//   'chunk'  { type, timestamp, data, groupId, objectId, audioLevel?, frameMarking? }
//            ready for new EncodedVideoChunk(...) / EncodedAudioChunk(...)
//   'drop'   { groupId, objectId, reason: 'late' | 'need-key' | 'dependency' }
//   'gap'    { groupId, from, to }      objects given up on (never arrived)
//
// A subscription with a fill (session.subscribe({ fill: 1 })) starts with
// the current group: its objects come on the fill stream, merged in order
// with the live ones; what the fill says about gaps is used, not waited on.

/**
 * @param {object} opts
 *   kind        'video' | 'audio'
 *   track       a session Track: wires its 'object' / 'close' and reads
 *               its Track Properties. Without it, call push() yourself
 *               and pass `properties`.
 *   properties  Track Properties, when there is no `track`
 *   maxWait     ms to wait for a missing object (Reorderer)
 */
function LocSubscriber(opts) {
  if (!opts || (opts.kind !== 'video' && opts.kind !== 'audio')) {
    throw new TypeError("LocSubscriber: kind must be 'video' or 'audio'");
  }
  var self = this;
  this._ee = new EventEmitter();
  this.kind = opts.kind;
  var tp = parseLocProperties(opts.track ? opts.track.properties : opts.properties);
  this._trackTimescale = tp.timescale || null;
  this._config = (this.kind === 'video' ? tp.videoConfig : tp.audioConfig) || null;
  this._configSent = false;
  this._needKey = this.kind === 'video';
  this._brokenUpper = false;
  this._lastTl0 = null;
  this._reorder = new Reorderer({ maxWait: opts.maxWait });
  this._reorder.on('object', function (o) { self._onObject(o); });
  this._reorder.on('late', function (o) { self._ee.emit('drop', { groupId: o.groupId, objectId: o.objectId, reason: 'late' }); });
  this._reorder.on('skip', function (s) { self._onGap(s); });
  if (opts.track) {
    this._track = opts.track;
    this._onTrackObject = function (o) { self.push(o); };
    this._onTrackRange = function (r) { self.markRange(r); };
    this._onTrackClose = function () { self.close(); };
    opts.track.on('object', this._onTrackObject);
    opts.track.on('range', this._onTrackRange);
    opts.track.on('close', this._onTrackClose);
  }
}

LocSubscriber.prototype.on = function (ev, fn) { this._ee.on(ev, fn); return this; };
LocSubscriber.prototype.off = function (ev, fn) { this._ee.off(ev, fn); return this; };

LocSubscriber.prototype.push = function (obj) { this._reorder.push(obj); };

/** A Track 'range' event (wired automatically with `track`). */
LocSubscriber.prototype.markRange = function (r) { this._reorder.markRange(r); };

LocSubscriber.prototype.close = function () {
  this._reorder.close();
  if (this._track) {
    this._track.off('object', this._onTrackObject);
    this._track.off('range', this._onTrackRange);
    this._track.off('close', this._onTrackClose);
    this._track = null;
  }
};

LocSubscriber.prototype._onGap = function (s) {
  this._ee.emit('gap', s);
  if (this.kind !== 'video' || this._needKey) return;
  // Without marking every frame depends on the one before: start over.
  // With marking, a missing base frame shows up in TL0PICIDX; here only
  // the upper layers are cut off.
  if (this._lastTl0 === null) this._needKey = true;
  else this._brokenUpper = true;
};

LocSubscriber.prototype._onObject = function (o) {
  var p = parseLocProperties(o.properties);
  var video = this.kind === 'video';
  var fm = p.frameMarking;
  var key = video ? (fm ? fm.independent : o.objectId === 0) : true;

  if (video && !this._accept(o, fm, key)) return;

  var cfg = video ? p.videoConfig : p.audioConfig;
  if (cfg && !sameBytes(cfg, this._config)) { this._config = cfg; this._configSent = false; }
  if (!this._configSent && this._config) {
    this._configSent = true;
    this._ee.emit('config', { description: this._config });
  }

  var scale = p.timescale || this._trackTimescale;
  var ts = p.timestamp === undefined ? 0 : p.timestamp;
  var c = {
    type: key ? 'key' : 'delta',
    timestamp: scale && scale !== MICROS ? Math.round(ts * MICROS / scale) : ts,
    data: o.payload, groupId: o.groupId, objectId: o.objectId,
  };
  if (p.audioLevel) c.audioLevel = p.audioLevel;
  if (fm) c.frameMarking = fm;
  this._ee.emit('chunk', c);
};

// Dependency rules (see the header). true = deliver.
LocSubscriber.prototype._accept = function (o, fm, key) {
  var self = this;
  function drop(reason) {
    self._ee.emit('drop', { groupId: o.groupId, objectId: o.objectId, reason: reason });
    return false;
  }
  if (key) {
    this._needKey = false;
    this._brokenUpper = false;
    this._lastTl0 = fm && fm.tl0PicIdx !== undefined ? fm.tl0PicIdx : null;
    return true;
  }
  if (this._needKey) return drop('need-key');
  if (!fm || fm.tl0PicIdx === undefined) return true;

  if (fm.tid === 0) {
    if (this._lastTl0 !== null && fm.tl0PicIdx !== ((this._lastTl0 + 1) & 0xff)) {
      this._needKey = true;                       // a base frame went missing
      return drop('need-key');
    }
    this._lastTl0 = fm.tl0PicIdx;
    this._brokenUpper = false;
    return true;
  }
  if (fm.tl0PicIdx !== this._lastTl0) return drop('dependency');   // its base frame is missing
  if (this._brokenUpper) {
    if (!fm.baseSync) return drop('dependency');
    this._brokenUpper = false;
  }
  return true;
};
var __e = {};
__e["buildLocProperties"] = buildLocProperties;
__e["parseLocProperties"] = parseLocProperties;
__e["buildAudioLevel"] = buildAudioLevel;
__e["parseAudioLevel"] = parseAudioLevel;
__e["buildFrameMarking"] = buildFrameMarking;
__e["parseFrameMarking"] = parseFrameMarking;
__e["LocPublisher"] = LocPublisher;
__e["LocSubscriber"] = LocSubscriber;
return __e;
})();

// ── index.js ─────────────────────────────────────────────────────────
var __m0 = (function () {

/**
 * moqt — Media over QUIC Transport for browsers and Node.js.
 *
 * Tracks draft-ietf-moq-transport-22 (ALPN "moqt-22").
 *
 * Layers (bottom up):
 *   wire     — pure build/parse of every MOQT structure        (ready)
 *   session  — sans-IO MoqtSession: requests, tracks, streams  (ready)
 *   reorder  — (Group, Object) order across subgroup streams   (ready)
 *   loc      — LOC packaging of WebCodecs chunks               (ready)
 *   publisher— TrackPublisher + TrackCache: one track, many subscribers, fills (ready)
 *   msf      — MSF catalog: build / parse / delta, pub / sub, gzip (ready)
 *   bindings — WebTransport (browser / any W3C-shaped client), quico
 *              (server side of a WebTransport session); native QUIC planned
 */
var __e = {};
for (var __k in __m1) if (__k !== "default") __e[__k] = __m1[__k];
__e["MoqtSession"] = __m2.MoqtSession;
__e["WebTransportBinding"] = __m4.WebTransportBinding;
__e["QuicoWebTransportBinding"] = __m5.QuicoWebTransportBinding;
__e["Reorderer"] = __m6.Reorderer;
__e["TrackPublisher"] = __m7.TrackPublisher;
__e["TrackCache"] = __m7.TrackCache;
__e["CatalogPublisher"] = __m8.CatalogPublisher;
__e["CatalogSubscriber"] = __m8.CatalogSubscriber;
__e["subscribeCatalog"] = __m8.subscribeCatalog;
__e["parseCatalogObject"] = __m8.parseCatalogObject;
__e["buildCatalog"] = __m8.buildCatalog;
__e["buildDelta"] = __m8.buildDelta;
__e["applyDelta"] = __m8.applyDelta;
__e["validateCatalog"] = __m8.validateCatalog;
__e["locTrack"] = __m8.locTrack;
__e["MSF_VERSION"] = __m8.MSF_VERSION;
__e["MSF_PROPERTY"] = __m8.MSF_PROPERTY;
__e["MSF_COMPRESSION"] = __m8.MSF_COMPRESSION;
__e["PACKAGING"] = __m8.PACKAGING;
__e["LOC_INIT_DATA"] = __m8.LOC_INIT_DATA;
__e["CATALOG_TRACK"] = __m8.CATALOG_TRACK;
__e["gzip"] = __m8.gzip;
__e["gunzip"] = __m8.gunzip;
__e["gzipSupported"] = __m8.gzipSupported;
__e["LocPublisher"] = __m9.LocPublisher;
__e["LocSubscriber"] = __m9.LocSubscriber;
__e["buildLocProperties"] = __m9.buildLocProperties;
__e["parseLocProperties"] = __m9.parseLocProperties;
__e["buildFrameMarking"] = __m9.buildFrameMarking;
__e["parseFrameMarking"] = __m9.parseFrameMarking;
__e["buildAudioLevel"] = __m9.buildAudioLevel;
__e["parseAudioLevel"] = __m9.parseAudioLevel;
return __e;
})();

return __m0;
})();
export default moqt;
export var VERSION = moqt.VERSION,
  ALPN = moqt.ALPN,
  MSG = moqt.MSG,
  MSG_NAMES = moqt.MSG_NAMES,
  REQUEST_FIRST = moqt.REQUEST_FIRST,
  STREAM_TYPE = moqt.STREAM_TYPE,
  PADDING_DATAGRAM = moqt.PADDING_DATAGRAM,
  SETUP_OPTION = moqt.SETUP_OPTION,
  PARAM = moqt.PARAM,
  PARAMS_FOR = moqt.PARAMS_FOR,
  disallowedParam = moqt.disallowedParam,
  checkTrackProperties = moqt.checkTrackProperties,
  LOCATION_FILTER = moqt.LOCATION_FILTER,
  GROUP_ORDER = moqt.GROUP_ORDER,
  TOKEN_ALIAS = moqt.TOKEN_ALIAS,
  PROPERTY = moqt.PROPERTY,
  OBJECT_STATUS = moqt.OBJECT_STATUS,
  SESSION_ERROR = moqt.SESSION_ERROR,
  REQUEST_ERROR = moqt.REQUEST_ERROR,
  PUBLISH_DONE = moqt.PUBLISH_DONE,
  STREAM_RESET = moqt.STREAM_RESET,
  DATAGRAM_FLAG = moqt.DATAGRAM_FLAG,
  SUBGROUP_FLAG = moqt.SUBGROUP_FLAG,
  SUBGROUP_ID_MODE = moqt.SUBGROUP_ID_MODE,
  LIMITS = moqt.LIMITS,
  MoqtWireError = moqt.MoqtWireError,
  varintSize = moqt.varintSize,
  buildVarint = moqt.buildVarint,
  parseVarint = moqt.parseVarint,
  toBytes = moqt.toBytes,
  toText = moqt.toText,
  buildKeyValuePairs = moqt.buildKeyValuePairs,
  buildImmutable = moqt.buildImmutable,
  parseImmutable = moqt.parseImmutable,
  allProperties = moqt.allProperties,
  propertyListProblem = moqt.propertyListProblem,
  getProperty = moqt.getProperty,
  getProperties = moqt.getProperties,
  parseKeyValuePairs = moqt.parseKeyValuePairs,
  buildToken = moqt.buildToken,
  parseToken = moqt.parseToken,
  getParam = moqt.getParam,
  buildMessage = moqt.buildMessage,
  parseMessage = moqt.parseMessage,
  parseStreamType = moqt.parseStreamType,
  buildSubgroupHeader = moqt.buildSubgroupHeader,
  parseSubgroupHeader = moqt.parseSubgroupHeader,
  buildSubgroupObjectHeader = moqt.buildSubgroupObjectHeader,
  parseSubgroupObjectHeader = moqt.parseSubgroupObjectHeader,
  parseSubgroupObject = moqt.parseSubgroupObject,
  buildDatagram = moqt.buildDatagram,
  parseDatagram = moqt.parseDatagram,
  rangeFiltersOf = moqt.rangeFiltersOf,
  checkRangeFilters = moqt.checkRangeFilters,
  updateRangeFilters = moqt.updateRangeFilters,
  rangeFiltersPass = moqt.rangeFiltersPass,
  trackFiltersPass = moqt.trackFiltersPass,
  OBJECT_RANGE_FILTERS = moqt.OBJECT_RANGE_FILTERS,
  renderNamespace = moqt.renderNamespace,
  renderTrackName = moqt.renderTrackName,
  parseRenderedName = moqt.parseRenderedName,
  namespaceHasPrefix = moqt.namespaceHasPrefix,
  namespacesOverlap = moqt.namespacesOverlap,
  namespaceKey = moqt.namespaceKey,
  SESSION_NAMESPACE = moqt.SESSION_NAMESPACE,
  isSessionNamespace = moqt.isSessionNamespace,
  isDotNamespace = moqt.isDotNamespace,
  FETCH_RANGE = moqt.FETCH_RANGE,
  buildFetchHeader = moqt.buildFetchHeader,
  parseFetchHeader = moqt.parseFetchHeader,
  buildFetchObjectHeader = moqt.buildFetchObjectHeader,
  nextFetchPrior = moqt.nextFetchPrior,
  parseFetchObjectHeader = moqt.parseFetchObjectHeader,
  resolveLocationFilter = moqt.resolveLocationFilter,
  inLocationRange = moqt.inLocationRange,
  authorityProblem = moqt.authorityProblem,
  pathProblem = moqt.pathProblem,
  parseMoqtUri = moqt.parseMoqtUri,
  MoqtSession = moqt.MoqtSession,
  WebTransportBinding = moqt.WebTransportBinding,
  QuicoWebTransportBinding = moqt.QuicoWebTransportBinding,
  Reorderer = moqt.Reorderer,
  TrackPublisher = moqt.TrackPublisher,
  TrackCache = moqt.TrackCache,
  CatalogPublisher = moqt.CatalogPublisher,
  CatalogSubscriber = moqt.CatalogSubscriber,
  subscribeCatalog = moqt.subscribeCatalog,
  parseCatalogObject = moqt.parseCatalogObject,
  buildCatalog = moqt.buildCatalog,
  buildDelta = moqt.buildDelta,
  applyDelta = moqt.applyDelta,
  validateCatalog = moqt.validateCatalog,
  locTrack = moqt.locTrack,
  MSF_VERSION = moqt.MSF_VERSION,
  MSF_PROPERTY = moqt.MSF_PROPERTY,
  MSF_COMPRESSION = moqt.MSF_COMPRESSION,
  PACKAGING = moqt.PACKAGING,
  LOC_INIT_DATA = moqt.LOC_INIT_DATA,
  CATALOG_TRACK = moqt.CATALOG_TRACK,
  gzip = moqt.gzip,
  gunzip = moqt.gunzip,
  gzipSupported = moqt.gzipSupported,
  LocPublisher = moqt.LocPublisher,
  LocSubscriber = moqt.LocSubscriber,
  buildLocProperties = moqt.buildLocProperties,
  parseLocProperties = moqt.parseLocProperties,
  buildFrameMarking = moqt.buildFrameMarking,
  parseFrameMarking = moqt.parseFrameMarking,
  buildAudioLevel = moqt.buildAudioLevel,
  parseAudioLevel = moqt.parseAudioLevel;
