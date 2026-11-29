/**
 * moqt/src/wire.js — MOQT wire format (draft-ietf-moq-transport-23).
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
 * (§ Session Termination Error Codes: MALFORMED_MESSAGE, INVALID_PARAMETER,
 * INVALID_STREAM_HEADER, …). The session decides what to do with it.
 *
 * Integers: every vi64 field decodes to a Number when it fits in 2^53-1
 * and to a BigInt above that. Builders accept either. In practice IDs,
 * aliases and timestamps stay Numbers; the BigInt path exists because
 * the draft allows the full 64-bit range and a peer may use it.
 *
 * Section references (§) point at draft-ietf-moq-transport-23.
 */


// ═══════════════════════════════════════════════════════════════════
//  Version
// ═══════════════════════════════════════════════════════════════════
//
// The version is negotiated outside MOQT: ALPN for native QUIC and
// WT-Available-Protocols for WebTransport (§ "Version and Extension
// Negotiation"). There is no version field in SETUP any more.

export var VERSION = 23;
export var ALPN = 'moqt-23';


// ═══════════════════════════════════════════════════════════════════
//  Code points
// ═══════════════════════════════════════════════════════════════════

// § Control Messages — message types. 0x18 was FETCH_OK up to draft-22;
// it is RESERVED now (a FETCH is answered with REQUEST_OK), so receiving it
// is an unknown message type.
export var MSG = {
  SETUP:                0x2F00,
  GOAWAY:               0x10,
  SUBSCRIBE:            0x3,
  SUBSCRIBE_OK:         0x4,
  PUBLISH_STATE_NOTIFY: 0x22,
  PUBLISH:              0x1D,
  PUBLISH_DONE:         0xB,
  FETCH:                0x16,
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

export var MSG_NAMES = {};
Object.keys(MSG).forEach(function (k) { MSG_NAMES[MSG[k]] = k; });

// Messages allowed to open a bidirectional request stream (§ Session
// initialization). Anything else first on a bidi stream is UNEXPECTED_MESSAGE.
export var REQUEST_FIRST = {};
[MSG.SUBSCRIBE, MSG.PUBLISH, MSG.FETCH, MSG.TRACK_STATUS,
 MSG.PUBLISH_NAMESPACE, MSG.SUBSCRIBE_NAMESPACE, MSG.SUBSCRIBE_TRACKS]
  .forEach(function (t) { REQUEST_FIRST[t] = true; });

// § Unidirectional Streams — the first vi64 of every uni stream.
// SUBGROUP_HEADER is a pattern (0b0XX1XXXX), not a single value; see
// parseStreamType. The control stream starts with SETUP itself.
export var STREAM_TYPE = {
  FETCH_HEADER: 0x05,
  SETUP:        0x2F00,
  PADDING:      0x132B3E28,
};

// § Padding — a datagram whose type is this value carries only padding.
export var PADDING_DATAGRAM = 0x132B3E29;

// § Setup Options (IANA "Setup Options"). Odd = bytes, even = varint.
export var SETUP_OPTION = {
  PATH:                      0x01,
  AUTHORIZATION_TOKEN:       0x03,
  MAX_AUTH_TOKEN_CACHE_SIZE: 0x04,
  AUTHORITY:                 0x05,
  MAX_FILTER_RANGES:         0x06,
  MOQT_IMPLEMENTATION:       0x07,
  MAX_REQUEST_UPDATES:       0x08,
  MAX_CONTROL_MESSAGE_SIZE:  0x09,
};

// § Control Message Parameters. PAUSED (0x11) replaced draft-22's FORWARD
// (0x10), with the meaning inverted: 1 = paused, and 0 the default.
export var PARAM = {
  OBJECT_DELIVERY_TIMEOUT:   0x02,
  AUTHORIZATION_TOKEN:       0x03,
  RENDEZVOUS_TIMEOUT:        0x04,
  SUBGROUP_DELIVERY_TIMEOUT: 0x06,
  EXPIRES:                   0x08,
  LARGEST_OBJECT:            0x09,
  FILL_TIMEOUT:              0x0A,
  PAUSED:                    0x11,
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
  SUBSCRIBE_TRACKS_ID:       0x36,
};

// How each parameter's value is laid out (§ Control Message Parameters).
// Unknown parameters cannot be skipped — there is no length — which is
// exactly why the draft makes them an INVALID_PARAMETER.
var PARAM_CODEC = {};
PARAM_CODEC[PARAM.OBJECT_DELIVERY_TIMEOUT]   = 'varint';
PARAM_CODEC[PARAM.AUTHORIZATION_TOKEN]       = 'token';
PARAM_CODEC[PARAM.RENDEZVOUS_TIMEOUT]        = 'varint';
PARAM_CODEC[PARAM.SUBGROUP_DELIVERY_TIMEOUT] = 'varint';
PARAM_CODEC[PARAM.EXPIRES]                   = 'varint';
PARAM_CODEC[PARAM.LARGEST_OBJECT]            = 'location';
PARAM_CODEC[PARAM.FILL_TIMEOUT]              = 'varint';
PARAM_CODEC[PARAM.PAUSED]                    = 'uint8';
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
PARAM_CODEC[PARAM.SUBSCRIBE_TRACKS_ID]       = 'varint';

// § Control Message Parameters: a type may appear once per message,
// unless its definition allows more — AUTHORIZATION_TOKEN (several
// distinct tokens) and the Range Filters (one per SetID).
var PARAM_REPEATABLE = {};
[PARAM.AUTHORIZATION_TOKEN, PARAM.SUBGROUP_FILTER, PARAM.OBJECTID_FILTER, PARAM.PRIORITY_FILTER,
 PARAM.OBJECT_PROPERTY_FILTER, PARAM.TRACK_PROPERTY_FILTER].forEach(function (t) { PARAM_REPEATABLE[t] = true; });

// Which parameters each message may carry ("The parameters that can
// appear in X are …"). REQUEST_UPDATE and REQUEST_OK depend on the
// request; here they get the union, and the session checks the request's
// own list (PARAMS_FOR).
var P = PARAM;
var OBJECT_FILTERS_LIST = [P.SUBGROUP_FILTER, P.OBJECTID_FILTER, P.PRIORITY_FILTER, P.OBJECT_PROPERTY_FILTER];
var SUBSCRIBE_PARAMS = [P.OBJECT_DELIVERY_TIMEOUT, P.AUTHORIZATION_TOKEN, P.RENDEZVOUS_TIMEOUT,
  P.SUBGROUP_DELIVERY_TIMEOUT, P.PAUSED, P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER, P.GROUP_ORDER,
  P.FILL_PARAMETERS, P.NEW_GROUP_REQUEST, P.INCLUDE_PROPERTIES].concat(OBJECT_FILTERS_LIST);

/** The parameters a request's REQUEST_UPDATE / REQUEST_OK may carry (§ REQUEST_UPDATE, § REQUEST_OK). */
export var PARAMS_FOR = {
  update: {
    subscription: [P.OBJECT_DELIVERY_TIMEOUT, P.AUTHORIZATION_TOKEN, P.SUBGROUP_DELIVERY_TIMEOUT, P.PAUSED,
      P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER, P.FILL_PARAMETERS, P.NEW_GROUP_REQUEST].concat(OBJECT_FILTERS_LIST),
    fetch: [P.AUTHORIZATION_TOKEN, P.SUBSCRIBER_PRIORITY],
    publishNamespace: [P.AUTHORIZATION_TOKEN],
    subscribeNamespace: [P.AUTHORIZATION_TOKEN, P.TRACK_NAMESPACE_PREFIX],
    subscribeTracks: [P.AUTHORIZATION_TOKEN, P.PAUSED, P.TRACK_PROPERTY_FILTER, P.TRACK_NAMESPACE_PREFIX],
  },
  ok: {
    publish: [P.EXPIRES],
    fetch: [P.EXPIRES, P.LARGEST_OBJECT],
    update: [P.EXPIRES, P.LARGEST_OBJECT],
    trackStatus: [P.EXPIRES, P.LARGEST_OBJECT],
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
  P.EXPIRES, P.LARGEST_OBJECT, P.PAUSED, P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER, P.GROUP_ORDER,
  P.FILL_PARAMETERS, P.SUBSCRIBE_TRACKS_ID];
PARAMS_ALLOWED[MSG.PUBLISH_STATE_NOTIFY] = [P.LARGEST_OBJECT, P.PAUSED, P.LOCATION_FILTER];
PARAMS_ALLOWED[MSG.FETCH] = [P.AUTHORIZATION_TOKEN, P.FILL_TIMEOUT, P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER,
  P.GROUP_ORDER, P.INCLUDE_PROPERTIES].concat(OBJECT_FILTERS_LIST);
PARAMS_ALLOWED[MSG.TRACK_STATUS] = [P.AUTHORIZATION_TOKEN, P.INCLUDE_PROPERTIES];
PARAMS_ALLOWED[MSG.PUBLISH_NAMESPACE] = [P.AUTHORIZATION_TOKEN];
PARAMS_ALLOWED[MSG.SUBSCRIBE_NAMESPACE] = [P.AUTHORIZATION_TOKEN];
// § SUBSCRIBE_TRACKS: an explicit list now — no RENDEZVOUS_TIMEOUT or
// NEW_GROUP_REQUEST ("only apply to a SUBSCRIBE for a single Track").
PARAMS_ALLOWED[MSG.SUBSCRIBE_TRACKS] = [P.OBJECT_DELIVERY_TIMEOUT, P.AUTHORIZATION_TOKEN, P.SUBGROUP_DELIVERY_TIMEOUT,
  P.PAUSED, P.SUBSCRIBER_PRIORITY, P.LOCATION_FILTER, P.GROUP_ORDER, P.FILL_PARAMETERS]
  .concat(OBJECT_FILTERS_LIST).concat([P.TRACK_PROPERTY_FILTER, P.INCLUDE_PROPERTIES]);
// § NAMESPACE carries Parameters, but no parameter is defined for it.
PARAMS_ALLOWED[MSG.NAMESPACE] = [];
PARAMS_ALLOWED[MSG.REQUEST_UPDATE] = [];
PARAMS_ALLOWED[MSG.REQUEST_OK] = [];
Object.keys(PARAMS_FOR.update).forEach(function (k) { PARAMS_ALLOWED[MSG.REQUEST_UPDATE] = PARAMS_ALLOWED[MSG.REQUEST_UPDATE].concat(PARAMS_FOR.update[k]); });
Object.keys(PARAMS_FOR.ok).forEach(function (k) { PARAMS_ALLOWED[MSG.REQUEST_OK] = PARAMS_ALLOWED[MSG.REQUEST_OK].concat(PARAMS_FOR.ok[k]); });

/** The first parameter of `params` not in `allowed`, or null. */
export function disallowedParam(params, allowed) {
  for (var i = 0; i < (params || []).length; i++) if (allowed.indexOf(params[i].type) < 0) return params[i].type;
  return null;
}

// Repeats, and parameters a message may not carry. `fail` makes the error
// (an INVALID_PARAMETER when parsing, an input error when building).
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
// the session with INVALID_PARAMETER.
function checkParamValue(type, v, fail) {
  if ((type === PARAM.PAUSED || type === PARAM.INCLUDE_PROPERTIES) && v !== 0 && v !== 1) {
    throw fail((type === PARAM.PAUSED ? 'PAUSED' : 'INCLUDE_PROPERTIES') + ' must be 0 or 1');
  }
  if (type === PARAM.GROUP_ORDER && v !== GROUP_ORDER.ASCENDING && v !== GROUP_ORDER.DESCENDING) {
    throw fail('GROUP_ORDER must be 1 or 2');
  }
}

// § Track Properties whose values are bounded: MALFORMED_KEY_VALUE.
export function checkTrackProperties(props) {
  var all = allProperties(props);
  for (var i = 0; i < all.length; i++) {
    var p = all[i], v = p.value;
    if (p.type === PROPERTY.DEFAULT_PUBLISHER_PRIORITY && v > 255) throw kvError('DEFAULT_PUBLISHER_PRIORITY above 255');
    if (p.type === PROPERTY.DEFAULT_PUBLISHER_GROUP_ORDER && v !== 1 && v !== 2) throw kvError('DEFAULT_PUBLISHER_GROUP_ORDER must be 1 or 2');
    if (p.type === PROPERTY.DYNAMIC_GROUPS && v !== 0 && v !== 1) throw kvError('DYNAMIC_GROUPS must be 0 or 1');
  }
}
var TRACK_PROPERTY_MESSAGES = {};
[MSG.SUBSCRIBE_OK, MSG.PUBLISH, MSG.REQUEST_OK].forEach(function (t) { TRACK_PROPERTY_MESSAGES[t] = true; });

// § LOCATION_FILTER Parameter — filter types.
export var LOCATION_FILTER = {
  NONE:                 0x00,
  RELATIVE_START_GROUP: 0x01,  // StartGroup groups before the Next Group
  START:                0x02,  // StartGroup, StartObject
  START_END_GROUP:      0x03,  // + EndGroupDelta
  START_END_OBJECT:     0x04,  // + EndObject
  NEXT_OBJECT:          0x05,
};

// § GROUP_ORDER Parameter.
export var GROUP_ORDER = { ASCENDING: 0x1, DESCENDING: 0x2 };

// § Token structure — Alias Type.
export var TOKEN_ALIAS = { DELETE: 0x0, REGISTER: 0x1, USE_ALIAS: 0x2, USE_VALUE: 0x3 };

// § IANA "Properties" (Track and Object). The LOC entries are the
// provisional registrations listed in the same table; they share the
// type space, so they live here rather than only in loc.js.
export var PROPERTY = {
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
  CODEC_STRING:                  0x11,  // LOC
  DEFAULT_PUBLISHER_GROUP_ORDER: 0x22,
  DYNAMIC_GROUPS:                0x30,
  PADDING:                       0x32,  // secure-objects
  PRIOR_GROUP_ID_GAP:            0x3C,
  PRIOR_OBJECT_ID_GAP:           0x3E,
};

// § Object Status. Only NORMAL may carry a payload or properties.
export var OBJECT_STATUS = { NORMAL: 0x0, END_OF_GROUP: 0x3, END_OF_TRACK: 0x4 };

// § Session Termination Error Codes. 0x200–0x2FF are data stream and
// datagram errors, 0x300–0x3FF control stream and message errors,
// 0x400–0x4FF either (§ Session Termination Error Codes).
export var SESSION_ERROR = {
  NO_ERROR:                   0x0,
  INTERNAL_ERROR:             0x1,
  UNAUTHORIZED:               0x2,
  PROTOCOL_VIOLATION:         0x3,
  INVALID_REQUEST_ID:         0x4,
  DUPLICATE_TRACK_ALIAS:      0x5,
  MALFORMED_KEY_VALUE:        0x6,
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
  INVALID_STREAM_HEADER:      0x200,
  MALFORMED_OBJECT:           0x201,
  INVALID_OBJECT_STATUS:      0x202,
  TRUNCATED_OBJECT:           0x203,
  MALFORMED_MESSAGE:          0x300,
  INVALID_FIELD:              0x301,
  INVALID_TRACK_NAMESPACE:    0x302,
  UNEXPECTED_MESSAGE:         0x303,
  ROLE_VIOLATION:             0x304,
  INVALID_PARAMETER:          0x305,
  CLOSED_CONTROL_STREAM:      0x306,
  DELTA_ENCODING_OVERFLOW:    0x400,
  FIELD_LENGTH_EXCEEDED:      0x401,
};

// § Request Error Codes (REQUEST_ERROR).
export var REQUEST_ERROR = {
  INTERNAL_ERROR:        0x0,
  UNAUTHORIZED:          0x1,
  TIMEOUT:               0x2,
  NOT_SUPPORTED:         0x3,
  MALFORMED_AUTH_TOKEN:  0x4,
  EXPIRED_AUTH_TOKEN:    0x5,
  GOING_AWAY:            0x6,
  EXCESSIVE_LOAD:        0x9,
  UNAVAILABLE:           0xA,
  DOES_NOT_EXIST:        0x10,
  INVALID_RANGE:         0x11,
  MALFORMED_TRACK:       0x12,
  UNINTERESTED:          0x20,
  NAMESPACE_TOO_LARGE:   0x31,
  UNSUPPORTED_EXTENSION: 0x33,
  REDIRECT:              0x34,
  CONFLICTING_FILTERS:   0x35,
  INVALID_FILTER:        0x36,
};

// § Error Details (IANA "MOQT Error Detail Types"): structured information
// at the end of a REQUEST_ERROR, as Key-Value-Pairs.
export var ERROR_DETAIL = {
  REDIRECT:             0x01,   // bytes: Connect URI, Track Namespace, Track Name
  UNSUPPORTED_PROPERTY: 0x02,   // varint: a Mandatory Track Property type
};

// § PUBLISH_DONE Codes.
export var PUBLISH_DONE = {
  INTERNAL_ERROR:     0x0,
  UNAUTHORIZED:       0x1,
  TRACK_ENDED:        0x2,
  GOING_AWAY:         0x4,
  TOO_FAR_BEHIND:     0x5,
  EXPIRED:            0x6,
  EXPIRED_AUTH_TOKEN: 0x7,
  UPDATE_FAILED:      0x8,
  EXCESSIVE_LOAD:     0x9,
  MALFORMED_TRACK:    0x12,
};

// § Stream Reset Error Codes (RESET_STREAM / STOP_SENDING on data streams).
// draft-23 removed UNKNOWN_OBJECT_STATUS (0x6): a fetch marks such Objects.
export var STREAM_RESET = {
  INTERNAL_ERROR:        0x0,
  CANCELLED:             0x1,
  DELIVERY_TIMEOUT:      0x2,
  SESSION_CLOSED:        0x3,
  GOING_AWAY:            0x4,
  TOO_FAR_BEHIND:        0x5,
  EXPIRED_AUTH_TOKEN:    0x7,
  EXCESSIVE_LOAD:        0x9,
  MALFORMED_TRACK:       0x12,
};

// § Object Datagram — Type Flags bits.
export var DATAGRAM_FLAG = {
  PROPERTIES:       0x01,
  END_OF_GROUP:     0x02,
  ZERO_OBJECT_ID:   0x04,
  DEFAULT_PRIORITY: 0x08,
  STATUS:           0x20,
};
var DATAGRAM_KNOWN_BITS = 0x2F;   // bit 0x10 is reserved and must be 0

// § Subgroup Header — Type Flags bits. Bit 0x10 is always set; it is
// what tells a SUBGROUP_HEADER apart from the other uni stream types.
export var SUBGROUP_FLAG = {
  PROPERTIES:       0x01,
  SUBGROUP_ID_MASK: 0x06,   // (flags & 0x06) >> 1 → mode 0..2
  END_OF_GROUP:     0x08,
  MARKER:           0x10,
  DEFAULT_PRIORITY: 0x20,
  FIRST_OBJECT:     0x40,
};

// SUBGROUP_ID_MODE values.
export var SUBGROUP_ID_MODE = {
  ZERO:         0,  // Subgroup ID absent, equals 0
  FIRST_OBJECT: 1,  // absent, equals the first Object ID on the stream
  PRESENT:      2,  // carried in the header
};

// § Limits. A control message's Length is a varint since draft-23; how
// long it may be is the receiver's MAX_CONTROL_MESSAGE_SIZE (§ MAX_CONTROL_
// MESSAGE_SIZE: at least 65535, and 65535 until the peer's SETUP says more).
export var LIMITS = {
  MAX_CONTROL_MESSAGE:  0xFFFF,  // the default MAX_CONTROL_MESSAGE_SIZE, and its minimum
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

export function MoqtWireError(message, code) {
  var err = new Error('moqt wire: ' + message);
  err.name = 'MoqtWireError';
  err.code = (code === undefined) ? SESSION_ERROR.PROTOCOL_VIOLATION : code;
  return err;
}

function violation(message) {
  return MoqtWireError(message, SESSION_ERROR.PROTOCOL_VIOLATION);
}

// The specific codes of § Session Termination Error Codes, by what failed.
function kvError(message) { return MoqtWireError(message, SESSION_ERROR.MALFORMED_KEY_VALUE); }
function paramError(message) { return MoqtWireError(message, SESSION_ERROR.INVALID_PARAMETER); }
function overflow(message) { return MoqtWireError(message, SESSION_ERROR.DELTA_ENCODING_OVERFLOW); }
function tooLong(message) { return MoqtWireError(message, SESSION_ERROR.FIELD_LENGTH_EXCEEDED); }
function badNamespace(message) { return MoqtWireError(message, SESSION_ERROR.INVALID_TRACK_NAMESPACE); }
function badStreamHeader(message) { return MoqtWireError(message, SESSION_ERROR.INVALID_STREAM_HEADER); }
function badObject(message) { return MoqtWireError(message, SESSION_ERROR.MALFORMED_OBJECT); }
function badStatus(message) { return MoqtWireError(message, SESSION_ERROR.INVALID_OBJECT_STATUS); }
function badMessage(message) { return MoqtWireError(message, SESSION_ERROR.MALFORMED_MESSAGE); }
function badField(message) { return MoqtWireError(message, SESSION_ERROR.INVALID_FIELD); }
function badToken(message) { return MoqtWireError(message, SESSION_ERROR.MALFORMED_AUTH_TOKEN); }

function inputError(message) {
  // Our own caller passed something that cannot be encoded. Not a peer
  // problem, so INTERNAL_ERROR rather than a protocol error.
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
export var U64_MAX = BIG_U64_MAX;

function normalize(big) {
  return big <= BIG_MAX_SAFE ? Number(big) : big;
}

export function normU64(v) {
  return typeof v === 'bigint' ? normalize(v) : v;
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

export function cmpU64(a, b) {
  if (typeof a === 'number' && typeof b === 'number') return a < b ? -1 : (a > b ? 1 : 0);
  var x = BigInt(a), y = BigInt(b);
  return x < y ? -1 : (x > y ? 1 : 0);
}

// a + b, or null when the sum leaves the 64-bit range.
export function addU64(a, b) {
  if (typeof a === 'number' && typeof b === 'number' && a + b <= MAX_SAFE) return a + b;
  var s = BigInt(a) + BigInt(b);
  return s > BIG_U64_MAX ? null : normalize(s);
}

// a - b, caller guarantees a >= b.
export function subU64(a, b) {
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

export function varintSize(v) {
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

export function buildVarint(v) {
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

export function parseVarint(bytes, offset) {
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
// message whose Length we already have, or a length-prefixed block) running
// short means the peer lied about a length: `code` says which error that
// is — MALFORMED_MESSAGE in a control message, MALFORMED_OBJECT in an
// object. In unbounded mode (a stream still filling up) running short
// means "wait for more" → NEED_MORE.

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


function Reader(bytes, start, end, bounded, code) {
  this.bytes = bytes;
  this.pos = start;
  this.end = end;
  this.bounded = bounded;
  this.code = code === undefined ? SESSION_ERROR.MALFORMED_MESSAGE : code;
}

Reader.prototype.short = function (what) {
  if (this.bounded) return MoqtWireError(what + ' runs past the end of its container', this.code);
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
  if (typeof v !== 'number') throw tooLong(what + ' is absurdly large');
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
  if (max !== undefined && n > max) throw tooLong(what + ' longer than ' + max + ' bytes');
  return this.take(n, what);
};

// Child reader over the next n bytes; always bounded. In an unbounded
// parent a short buffer still means "wait", so check before bounding.
Reader.prototype.sub = function (n, what) {
  if (this.pos + n > this.end) throw this.short(what);
  var r = new Reader(this.bytes, this.pos, this.pos + n, true, this.code);
  this.pos += n;
  return r;
};

// Length-prefixed child reader.
Reader.prototype.lenSub = function (what) {
  return this.sub(this.size(what), what);
};

// Run fn(reader) over bytes[offset..]. NEED_MORE → null. A stream's
// length-prefixed blocks (Object Properties) that lie are MALFORMED_OBJECT.
function runParse(bytes, offset, fn) {
  offset = offset || 0;
  var r = new Reader(bytes, offset, bytes.length, false, SESSION_ERROR.MALFORMED_OBJECT);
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

export function toBytes(v, what) {
  if (v instanceof Uint8Array) return v;
  if (typeof v === 'string') return textEncoder.encode(v);
  if (ArrayBuffer.isView(v)) return new Uint8Array(v.buffer, v.byteOffset, v.byteLength);
  if (v instanceof ArrayBuffer) return new Uint8Array(v);
  throw inputError((what || 'value') + ' must be bytes or a string');
}

export function toText(bytes) {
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
// TRACK_STATUS, PUBLISH, PUBLISH_SKIPPED and the REDIRECT Error Detail —
// one helper pair. § Track Naming: a Track Name has at least one byte (an
// empty one is a PROTOCOL_VIOLATION); only a namespace request's REDIRECT
// carries an empty one, so `allowEmpty` is for that alone.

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
  if (count > LIMITS.MAX_NAMESPACE_FIELDS) throw badNamespace('Track Namespace has more than 32 fields');
  var fields = new Array(count);
  var total = 0;
  for (var i = 0; i < count; i++) {
    var b = r.lenBytes('Track Namespace field', LIMITS.MAX_FULL_TRACK_NAME);
    if (!b.length) throw badNamespace('empty Track Namespace field');
    total += b.length;
    if (total > LIMITS.MAX_FULL_TRACK_NAME) throw tooLong('Track Namespace longer than 4096 bytes');
    fields[i] = b;
  }
  if (sizeOut) sizeOut.n = total;
  return fields;
}

function writeFullTrackName(w, ns, name, what, allowEmpty) {
  var nsBytes = writeNamespace(w, ns, what);
  var n = w.lenValue(name === undefined || name === null ? '' : name, what, LIMITS.MAX_FULL_TRACK_NAME - nsBytes);
  if (!n && !allowEmpty) throw inputError(what + ': a Track Name must not be empty');
}

// Reads namespace + name into target.namespace / target.trackName.
function readFullTrackName(r, target, allowEmpty) {
  var size = { n: 0 };
  target.namespace = readNamespace(r, size);
  var b = r.lenBytes('Track Name', LIMITS.MAX_FULL_TRACK_NAME);
  if (size.n + b.length > LIMITS.MAX_FULL_TRACK_NAME) throw tooLong('Full Track Name longer than 4096 bytes');
  if (!b.length && !allowEmpty) throw violation('empty Track Name');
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
    if (type === null) throw overflow('Key-Value-Pair type exceeds 2^64-1');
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

export function buildKeyValuePairs(list) {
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
export function buildImmutable(props) {
  for (var i = 0; i < (props || []).length; i++) {
    if (props[i].type === PROPERTY.IMMUTABLE_PROPERTIES) throw inputError('Immutable Properties inside Immutable Properties');
  }
  return buildKeyValuePairs(props);
}

/** The properties inside an Immutable Properties value; throws MoqtWireError when they cannot be parsed. */
export function parseImmutable(bytes) {
  return readKvps(new Reader(toBytes(bytes), 0, bytes.length, true));
}

var expanded = typeof WeakMap === 'function' ? new WeakMap() : null;

/**
 * A property list with the contents of its Immutable Properties after the
 * mutable ones (0xB itself left in). Contents that cannot be parsed are
 * left out here — that is a malformed track, for the validator to say.
 */
export function allProperties(props) {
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

// § MOQT Properties: where each Property this library supports may
// appear — 'track', 'object' or 'both' — and, since none of their
// definitions allows more, that each appears at most once (§ Track and
// Object Properties: "A Track or Object MUST NOT contain more than one
// instance of the Property"; mutable and Immutable together count). A
// supported Property outside its scope, or repeated, makes the track
// malformed. Properties of other specifications (LOC, …) are not judged
// here.
var PROPERTY_SCOPE = {};
PROPERTY_SCOPE[PROPERTY.OBJECT_DELIVERY_TIMEOUT] = 'both';
PROPERTY_SCOPE[PROPERTY.SUBGROUP_DELIVERY_TIMEOUT] = 'both';
PROPERTY_SCOPE[PROPERTY.IMMUTABLE_PROPERTIES] = 'both';
PROPERTY_SCOPE[PROPERTY.MAX_CACHE_DURATION] = 'track';
PROPERTY_SCOPE[PROPERTY.DEFAULT_PUBLISHER_PRIORITY] = 'track';
PROPERTY_SCOPE[PROPERTY.DEFAULT_PUBLISHER_GROUP_ORDER] = 'track';
PROPERTY_SCOPE[PROPERTY.DYNAMIC_GROUPS] = 'track';
PROPERTY_SCOPE[PROPERTY.PRIOR_GROUP_ID_GAP] = 'object';
PROPERTY_SCOPE[PROPERTY.PRIOR_OBJECT_ID_GAP] = 'object';

/** § Grease: 0x7f * N + 0x9D. */
export function isGrease(v) {
  if (typeof v === 'bigint') return v >= BigInt(0x9D) && (v - BigInt(0x9D)) % BigInt(0x7F) === BigInt(0);
  return v >= 0x9D && (v - 0x9D) % 0x7F === 0;
}

/**
 * § Mandatory to Understand Track Properties: 0x4000–0x7FFF, except the
 * grease values in that range ("are not Mandatory Track Properties").
 */
export function isMandatoryProperty(t) {
  var n = Number(t);
  return n >= 0x4000 && n <= 0x7FFF && !isGrease(n);
}

/**
 * What makes a property list malformed (§ Track and Object Properties,
 * § Immutable Properties, § Prior Group/Object ID Gap, § Mandatory to
 * Understand Track Properties): the reason, or null. `scope` is 'object'
 * (default) or 'track'. Senders refuse to send it; receivers treat the
 * track as malformed.
 */
export function propertyListProblem(props, scope) {
  scope = scope || 'object';
  var seen = {};
  function one(type) {
    var t = Number(type), sc = PROPERTY_SCOPE[t];
    if (sc) {
      if (seen[t]) return 'property 0x' + t.toString(16) + ' more than once';
      seen[t] = true;
      if (sc !== 'both' && sc !== scope) {
        return (sc === 'track' ? 'Track' : 'Object') + '-only property 0x' + t.toString(16) + ' as ' +
               (scope === 'track' ? 'a Track' : 'an Object') + ' Property';
      }
    }
    if (scope === 'object' && isMandatoryProperty(t)) return 'a Mandatory Track Property (0x' + t.toString(16) + ') as an Object Property';
    return null;
  }
  for (var i = 0; i < (props || []).length; i++) {
    var bad = one(props[i].type);
    if (bad) return bad;
    if (Number(props[i].type) === PROPERTY.IMMUTABLE_PROPERTIES) {
      var inner;
      try { inner = parseImmutable(props[i].value); } catch (e) { return 'Immutable Properties that cannot be parsed'; }
      for (var j = 0; j < inner.length; j++) {
        if (Number(inner[j].type) === PROPERTY.IMMUTABLE_PROPERTIES) return 'Immutable Properties inside Immutable Properties';
        bad = one(inner[j].type);
        if (bad) return bad;
      }
    }
  }
  return null;
}

/** The first value of `type`, mutable list first, then Immutable Properties; undefined when absent. */
export function getProperty(props, type) {
  var all = allProperties(props);
  for (var i = 0; i < all.length; i++) if (cmpU64(all[i].type, type) === 0) return all[i].value;
  return undefined;
}

/** Every value of `type`, from both places. */
export function getProperties(props, type) {
  var all = allProperties(props), out = [];
  for (var i = 0; i < all.length; i++) if (cmpU64(all[i].type, type) === 0) out.push(all[i].value);
  return out;
}

export function parseKeyValuePairs(bytes, offset, length) {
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

// `fail` is inputError on build, badStatus (INVALID_OBJECT_STATUS) on parse.
// § Object Status: 0x0, 0x3, 0x4 only ("any other value ... SHOULD close
// the session with INVALID_OBJECT_STATUS"); only Normal carries a payload
// or properties.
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
// value is "whatever is left". A token that cannot be decoded — an unknown
// Alias Type included — is MALFORMED_AUTH_TOKEN (§ Authorization Token).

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
      if (r.remaining()) throw badToken('trailing bytes after token alias');
      return tok;
    }
    if (at === TOKEN_ALIAS.REGISTER) tok.alias = r.varint('Token Alias');
    else if (at !== TOKEN_ALIAS.USE_VALUE) throw badToken('unknown token Alias Type ' + at);
    tok.tokenType = r.varint('Token Type');
    tok.value = r.take(r.remaining(), 'Token Value');
    return tok;
  } catch (e) {
    if (e && e.name === 'MoqtWireError' && e.code !== SESSION_ERROR.MALFORMED_AUTH_TOKEN) {
      throw badToken('malformed token: ' + e.message);
    }
    throw e;
  }
}

var EMPTY = new Uint8Array(0);

export function buildToken(tok) {
  var w = new Writer();
  writeToken(w, tok);
  return w.finish();
}

export function parseToken(bytes, offset, length) {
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
// FILL_PARAMETERS (draft-23): "a Number of Parameters (vi64) followed by
// that many Parameters" — no length prefix any more; the nested list is
// a scope of its own (§ FILL PARAMETERS).
//
// LOCATION_FILTER: an explicit Location Filter Type, then the fields that
// type names (no length prefix).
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
// endpoint MUST close the session with DELTA_ENCODING_OVERFLOW."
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
      writeParams(w, value); return;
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
      if (!fields) throw paramError('unknown Location Filter Type ' + ft);
      var v = { filterType: ft };
      for (i = 0; i < fields.length; i++) v[fields[i]] = r.varint('Location Filter field');
      if (endGroupOverflows(v)) throw overflow('StartGroup + EndGroupDelta exceeds 2^64 - 1');
      return v;
    }
    case 'rangeFilter':    return readRangeFilter(r, false);
    case 'propertyFilter': return readRangeFilter(r, true);
    case 'namespace':      return readNamespace(r, null);
    case 'fill': {
      var inner = readParams(r);
      checkParamList(inner, PARAMS_FOR.fill, 'FILL_PARAMETERS', paramError);
      return inner;
    }
  }
  throw paramError('unknown Message Parameter type 0x' + Number(type).toString(16));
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
    if (type === null) throw overflow('parameter type exceeds 2^64-1');
    prev = type;
    var v = readParamValue(r, type);
    checkParamValue(type, v, paramError);
    list.push({ type: type, value: v });
  }
  return list;
}

// Convenience: first value of a parameter type, or `fallback`.
export function getParam(params, type, fallback) {
  if (params) {
    for (var i = 0; i < params.length; i++) if (params[i].type === type) return params[i].value;
  }
  return fallback;
}


// ═══════════════════════════════════════════════════════════════════
//  Control messages (§ Control Messages)
// ═══════════════════════════════════════════════════════════════════
//
//   { Message Type (vi64), Message Length (vi64), Message Body }
//
// One codec per message type. Field names in JS:
//
//   requestId, namespace, trackName, trackAlias, params, properties,
//   options (SETUP), statusCode, streamCount, reason, errorCode,
//   retryInterval, details, redirect, unsupportedProperties, uri, timeout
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

BODY[MSG.PUBLISH_NAMESPACE]   = PREFIX_BODY;
BODY[MSG.SUBSCRIBE_NAMESPACE] = PREFIX_BODY;
BODY[MSG.SUBSCRIBE_TRACKS]    = PREFIX_BODY;

// NAMESPACE: a namespace suffix, then Parameters (draft-23); sent again
// when they change. NAMESPACE_DONE: the suffix only.
BODY[MSG.NAMESPACE] = {
  write: function (w, m) { writeNamespace(w, m.namespace, 'namespace suffix'); writeParams(w, m.params); },
  read:  function (r, m) { m.namespace = readNamespace(r, null); m.params = readParams(r); },
};
BODY[MSG.NAMESPACE_DONE] = {
  write: function (w, m) { writeNamespace(w, m.namespace, 'namespace suffix'); },
  read:  function (r, m) { m.namespace = readNamespace(r, null); },
};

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

// ── REQUEST_ERROR and its Error Details (§ REQUEST_ERROR, § Error Details) ──
//
//   { Error Code, Retry Interval, Error Reason, Error Details (KVPs) }
//
// In JS: details — every Error Detail as received [{ type, value }];
// redirect — the REDIRECT detail, decoded ({ uri, namespace, trackName }),
// read only when the code is REDIRECT ("MUST ignore a known Error Detail
// type that accompanies an Error Code it is not defined for");
// unsupportedProperties — the UNSUPPORTED_PROPERTY details' Property
// Types, read only with UNSUPPORTED_EXTENSION. Building takes the same
// fields (and `details` for raw extra ones).
//
// The REDIRECT detail's Track Name is empty for a namespace request and
// not otherwise; which applies is the session's to judge (it knows the
// request), so both are read here.

function buildRedirect(rd) {
  var w = new Writer();
  w.lenValue(rd.uri || '', 'redirect uri');
  writeFullTrackName(w, rd.namespace || [], rd.trackName, 'redirect', true);
  return w.finish();
}

function parseRedirect(value) {
  if (!(value instanceof Uint8Array)) throw kvError('REDIRECT Error Detail is not bytes');
  var r = new Reader(value, 0, value.length, true, SESSION_ERROR.MALFORMED_KEY_VALUE);
  var rd = { uri: toText(r.lenBytes('Connect URI')) };
  readFullTrackName(r, rd, true);
  if (r.remaining()) throw kvError('trailing bytes in the REDIRECT Error Detail');
  return rd;
}

BODY[MSG.REQUEST_ERROR] = {
  write: function (w, m) {
    w.varint(m.errorCode, 'errorCode');
    w.varint(m.retryInterval || 0, 'retryInterval');
    writeReason(w, m.reason);
    var details = (m.details || []).filter(function (d) {
      return d.type !== ERROR_DETAIL.REDIRECT && d.type !== ERROR_DETAIL.UNSUPPORTED_PROPERTY;
    });
    if (m.redirect) {
      if (m.errorCode !== REQUEST_ERROR.REDIRECT) throw inputError('a REDIRECT Error Detail goes only with REDIRECT');
      details.push({ type: ERROR_DETAIL.REDIRECT, value: buildRedirect(m.redirect) });
    } else if (m.errorCode === REQUEST_ERROR.REDIRECT) {
      throw inputError('REDIRECT needs its REDIRECT Error Detail (redirect)');
    }
    (m.unsupportedProperties || []).forEach(function (t) {
      if (m.errorCode !== REQUEST_ERROR.UNSUPPORTED_EXTENSION) throw inputError('UNSUPPORTED_PROPERTY goes only with UNSUPPORTED_EXTENSION');
      details.push({ type: ERROR_DETAIL.UNSUPPORTED_PROPERTY, value: t });
    });
    writeKvps(w, details, 'error detail');
  },
  read: function (r, m) {
    m.errorCode = r.varint('Error Code');
    m.retryInterval = r.varint('Retry Interval');
    m.reason = readReason(r);
    m.details = readKvps(r);
    if (m.errorCode === REQUEST_ERROR.REDIRECT) {
      var rd = null;
      for (var i = 0; i < m.details.length && !rd; i++) {
        if (m.details[i].type === ERROR_DETAIL.REDIRECT) rd = parseRedirect(m.details[i].value);
      }
      if (!rd) throw badMessage('REDIRECT without a REDIRECT Error Detail');
      m.redirect = rd;
    }
    if (m.errorCode === REQUEST_ERROR.UNSUPPORTED_EXTENSION) {
      m.unsupportedProperties = m.details.filter(function (d) { return d.type === ERROR_DETAIL.UNSUPPORTED_PROPERTY; })
        .map(function (d) { return d.value; });
    }
  },
};

/**
 * Serialize one control message.
 *
 *   buildMessage({ type: MSG.SUBSCRIBE, requestId: 0,
 *                  namespace: ['live', 'room1'], trackName: 'video',
 *                  params: [{ type: PARAM.PAUSED, value: 1 }] })
 *
 * `maxLength`: the receiver's MAX_CONTROL_MESSAGE_SIZE, when the caller
 * wants it enforced (§ Control Messages: "MUST NOT send a control message
 * with a length larger than the peer's MAX_CONTROL_MESSAGE_SIZE").
 * Message Length is a varint: one byte is reserved and the body shifted
 * only when its length needs more (endLength).
 */
export function buildMessage(m, maxLength) {
  if (!m || typeof m.type !== 'number') throw inputError('message.type is required');
  var codec = BODY[m.type];
  if (!codec) throw inputError('unknown message type 0x' + m.type.toString(16));
  if (m.params) checkParamList(m.params, PARAMS_ALLOWED[m.type], MSG_NAMES[m.type], inputError);
  var w = new Writer();
  w.varint(m.type);
  var at = w.beginLength();
  codec.write(w, m);
  var len = w.pos - at - 1;
  if (maxLength !== undefined && len > maxLength) {
    throw inputError(MSG_NAMES[m.type] + ' of ' + len + ' bytes, over the peer\'s MAX_CONTROL_MESSAGE_SIZE ' + maxLength);
  }
  w.endLength(at);
  return w.finish();
}

/**
 * Parse one control message from a control or request stream buffer.
 * Returns null until the whole message (header + Length bytes) is in.
 * The result's `bytesRead` is how much to drop from the stream buffer.
 * `maxLength`: our MAX_CONTROL_MESSAGE_SIZE (default 65535); a longer
 * message is FIELD_LENGTH_EXCEEDED as soon as its Length is read.
 */
export function parseMessage(bytes, offset, maxLength) {
  offset = offset || 0;
  var max = maxLength === undefined ? LIMITS.MAX_CONTROL_MESSAGE : maxLength;
  var head = runParse(bytes, offset, function (r) {
    var t = r.varint('Message Type');
    var len = r.varint('Message Length');
    if (typeof len !== 'number' || len > max) throw tooLong('control message of ' + len + ' bytes, over MAX_CONTROL_MESSAGE_SIZE ' + max);
    return { type: t, length: len, at: r.pos };
  });
  if (!head) return null;
  var h = head.value;
  if (h.at + h.length > bytes.length) return null;   // body not complete yet
  var codec = typeof h.type === 'number' ? BODY[h.type] : undefined;
  if (!codec) throw MoqtWireError('unknown control message type 0x' + Number(h.type).toString(16), SESSION_ERROR.UNEXPECTED_MESSAGE);
  var r = new Reader(bytes, h.at, h.at + h.length, true, SESSION_ERROR.MALFORMED_MESSAGE);
  var m = { type: h.type };
  codec.read(r, m);
  if (r.remaining() !== 0) throw badMessage(MSG_NAMES[h.type] + ' body shorter than its Length');
  if (m.params) checkParamList(m.params, PARAMS_ALLOWED[h.type], MSG_NAMES[h.type], paramError);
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

export function parseStreamType(bytes, offset) {
  var res = parseVarint(bytes, offset);
  if (!res) return null;
  var t = res.value;
  var kind = classifyStreamType(t);
  if (!kind) throw badStreamHeader('unknown unidirectional stream type 0x' + Number(t).toString(16));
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

export function buildSubgroupHeader(h) {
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

export function parseSubgroupHeader(bytes, offset) {
  return runParse(bytes, offset, function (r) {
    var flags = r.varint('Subgroup Type Flags');
    if (typeof flags !== 'number' || flags >= 0x80) throw badStreamHeader('SUBGROUP_HEADER flags must be below 128');
    if (!(flags & SUBGROUP_FLAG.MARKER)) throw badStreamHeader('SUBGROUP_HEADER flags without bit 0x10');
    var mode = (flags & SUBGROUP_FLAG.SUBGROUP_ID_MASK) >> 1;
    if (mode === 3) throw badStreamHeader('reserved SUBGROUP_ID_MODE 0b11');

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
export function buildSubgroupObjectHeader(header, prevObjectId, obj) {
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
    if (id === null) throw overflow('Object ID exceeds 2^64-1');
  }
  var o = { objectId: id, properties: NO_PROPS, status: OBJECT_STATUS.NORMAL, payloadLength: 0 };
  if (header.hasProperties) o.properties = readObjectProperties(r);
  o.payloadLength = r.size('Object Payload Length');
  if (o.payloadLength === 0) {
    o.status = r.varint('Object Status');
    checkObjectRules(o.status, 0, o.properties.length, badStatus);
  }
  return o;
}

export function parseSubgroupObjectHeader(bytes, offset, header, prevObjectId) {
  return runParse(bytes, offset, function (r) {
    return readSubgroupObjectHeader(r, header, prevObjectId);
  });
}

// Header + payload in one go, when the whole object is in one buffer.
export function parseSubgroupObject(bytes, offset, header, prevObjectId) {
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

export function buildDatagram(d) {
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

export function parseDatagram(bytes, offset) {
  offset = offset || 0;
  // No whole type at the start (an empty datagram, a cut varint): not a
  // datagram type we know — INVALID_STREAM_HEADER (§ Data Streams and
  // Datagrams); what is short after a valid type is MALFORMED_OBJECT.
  var r = new Reader(bytes, offset, bytes.length, true, SESSION_ERROR.INVALID_STREAM_HEADER);
  var flags = r.varint('Datagram Type Flags');
  r.code = SESSION_ERROR.MALFORMED_OBJECT;
  if (flags === PADDING_DATAGRAM) return { value: { padding: true }, bytesRead: bytes.length - offset };
  // Check the range first: bitwise ops truncate to 32 bits.
  if (typeof flags !== 'number' || flags >= 0x80 || (flags & ~DATAGRAM_KNOWN_BITS)) {
    throw badStreamHeader('invalid OBJECT_DATAGRAM flags 0x' + Number(flags).toString(16));
  }
  if ((flags & DATAGRAM_FLAG.STATUS) && (flags & DATAGRAM_FLAG.END_OF_GROUP)) {
    throw badStreamHeader('OBJECT_DATAGRAM with both STATUS and END_OF_GROUP');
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
    if (!d.properties.length) throw badObject('OBJECT_DATAGRAM PROPERTIES flag with zero length');
  }
  if (flags & DATAGRAM_FLAG.STATUS) {
    d.status = r.varint('Object Status');
    checkObjectRules(d.status, 0, d.properties.length, badStatus);
    if (r.remaining()) throw badObject('bytes after the Object Status in a datagram');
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
export function rangeFiltersOf(params) {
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
export function checkRangeFilters(filters, maxRanges, allowed) {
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
export function updateRangeFilters(current, updateParams) {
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
export function rangeFiltersPass(filters, obj, defaultPriority) {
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
export function trackFiltersPass(filters, trackProperties) {
  return setsPass(filters && filters.filter(function (f) { return f.type === PARAM.TRACK_PROPERTY_FILTER; }), function (f) {
    var v = propertyValue(trackProperties, f.propertyType);
    return v !== undefined && typeof v !== 'object' && inRanges(f.ranges, v);
  });
}

export var OBJECT_RANGE_FILTERS = OBJECT_FILTER_TYPES.slice();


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
export function renderNamespace(namespace) {
  return namespace.map(renderElement).join('-');
}

/** (['live', 'room1'], 'video') → 'live-room1--video' */
export function renderTrackName(namespace, name) {
  return renderNamespace(namespace) + '--' + renderElement(name);
}

/** The inverse: 'live-room1--video' → { namespace: [bytes...], name: bytes }; name null without '--'. Throws on any deviation. */
export function parseRenderedName(s) {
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
export function namespaceHasPrefix(namespace, prefix) {
  if (prefix.length > namespace.length) return false;
  for (var i = 0; i < prefix.length; i++) if (!sameField(namespace[i], prefix[i])) return false;
  return true;
}

/** Two prefixes overlap when one is a prefix of the other. */
export function namespacesOverlap(a, b) {
  return namespaceHasPrefix(a, b) || namespaceHasPrefix(b, a);
}

/** One string per distinct namespace (or Full Track Name), for maps and sets. */
export function namespaceKey(namespace, name) {
  return renderNamespace(namespace) + (name === undefined ? '' : '--' + renderElement(name));
}

// § Session-Level Tracks and Namespaces: a namespace whose first field is
// ".session" belongs to the MOQT implementation, never to the application.
export var SESSION_NAMESPACE = '.session';
export function isSessionNamespace(namespace) {
  return namespace.length > 0 && sameField(namespace[0], SESSION_NAMESPACE);
}

// § Reserved Namespaces: a first field of exactly "." "MUST NOT be used for
// any purpose"; requests referencing it are refused with DOES_NOT_EXIST.
// (Other fields starting with "." are reserved for future definitions and
// reach the application.)
export function isDotNamespace(namespace) {
  return namespace.length > 0 && sameField(namespace[0], '.');
}

// ═══════════════════════════════════════════════════════════════════
//  Fetch streams (§ Fetch Streams)
// ═══════════════════════════════════════════════════════════════════
//
// A fetch stream — a FETCH response or a subscription's fill — is
//   FETCH_HEADER { Type 0x5, Request ID }
// followed by entries, each one of
//   an object   { Serialization Flags (< 128), [Group ID Delta],
//                 [Subgroup ID], [Object ID Delta], [Publisher Priority (8)],
//                 [Properties], Object Payload Length, [Payload] }
//   End of Range { Flags 0x8C / 0x10C / 0x20C / 0x40C, Group ID Delta,
//                 Object ID Delta }: every Location after the prior entry
//                 up to the one decoded, inclusive, does not exist / is
//                 Unknown / timed out / is Gone
//   End of Group (0x80), End of Track (0x81): no fields — the prior Object
//                 is the last of its Group / of the Track.
//
// Fields left out are inherited from the prior entry, so both sides carry
// a `prior` — null before the first entry:
//   { groupId, subgroupId, objectId, priority }
// subgroupId and priority are those of the last real object (an End of
// Range does not change them); subgroupId is null after a datagram object.
// After End of Group / End of Track the prior Object ID is 2^64 - 1
// (§ Prior Object Fields), so the next entry has to start a new group.
//
// Objects (§ Fetch Header): the first carries absolute IDs. A Group ID
// Delta d steps in the request's group order — prior + d + 1 ascending,
// prior − (d + 1) descending — and then the Object ID Delta is the
// absolute Object ID. Within the group, an Object ID Delta d means
// prior + d + 2 (draft-23: + 1 is what leaving the field out says).
//
// End of Range (§ ID Decoding): absolute when it is the first entry;
// otherwise the Group ID is prior ± Group ID Delta (no + 1), and with a
// Group ID Delta of 0 the Object ID is prior + Object ID Delta + 1, else
// the Object ID Delta is the absolute Object ID.
//
// Overflows are DELTA_ENCODING_OVERFLOW; references to a prior entry that
// does not exist, and unknown indicators, MALFORMED_OBJECT. These
// encodings cannot go backwards, so the stream order holds by itself.
//
// In JS an object is
//   { groupId, subgroupId (null = datagram), objectId, publisherPriority,
//     properties, payload }
// an End of Range { range: FETCH_RANGE.*, groupId, objectId }, and an
// End of Group / Track { end: FETCH_END.*, groupId, objectId } (the
// prior Location, as parsed; groupId and objectId are ignored when built).

export var FETCH_RANGE = { NONEXISTENT: 0x8C, UNKNOWN: 0x10C, TIMED_OUT: 0x20C, GONE: 0x40C };
export var FETCH_END = { GROUP: 0x80, TRACK: 0x81 };

function isFetchRange(v) {
  return v === FETCH_RANGE.NONEXISTENT || v === FETCH_RANGE.UNKNOWN || v === FETCH_RANGE.TIMED_OUT || v === FETCH_RANGE.GONE;
}

var FETCH_FLAG = {
  SUBGROUP_MASK: 0x03,   // 0: zero, 1: prior, 2: prior + 1, 3: present
  OBJECT_ID:     0x04,
  GROUP_ID:      0x08,
  PRIORITY:      0x10,
  PROPERTIES:    0x20,
  DATAGRAM:      0x40,
};

export function buildFetchHeader(requestId) {
  var w = new Writer(16);
  w.varint(STREAM_TYPE.FETCH_HEADER);
  w.varint(requestId, 'requestId');
  return w.finish();
}

export function parseFetchHeader(bytes, offset) {
  return runParse(bytes, offset, function (r) {
    var t = r.varint('Stream Type');
    if (t !== STREAM_TYPE.FETCH_HEADER) throw badStreamHeader('not a FETCH_HEADER stream');
    return { requestId: r.varint('Request ID') };
  });
}

/**
 * Bytes of one fetch-stream entry up to (not including) the payload.
 * @param prior       prior state (null before the first entry)
 * @param o           an object, an End of Range, or an End of Group / Track
 * @param descending  the stream's group order
 */
export function buildFetchObjectHeader(prior, o, descending) {
  var w = new Writer(32);

  if (o.end !== undefined) {
    if (o.end !== FETCH_END.GROUP && o.end !== FETCH_END.TRACK) throw inputError('unknown End of Group / Track kind ' + o.end);
    if (!prior) throw inputError('End of Group / End of Track needs a prior object');
    w.varint(o.end);
    return w.finish();
  }

  var g = checkU64(o.groupId, 'groupId');
  var id = checkU64(o.objectId, 'objectId');

  if (o.range !== undefined) {
    if (!isFetchRange(o.range)) throw inputError('unknown End of Range kind ' + o.range);
    w.varint(o.range);
    if (!prior) { w.varint(g); w.varint(id); return w.finish(); }
    checkFetchOrder(prior, g, id, descending, inputError);
    if (cmpU64(g, prior.groupId) === 0) {
      w.varint(0);
      w.varint(subU64(subU64(id, prior.objectId), 1));
    } else {
      w.varint(descending ? subU64(prior.groupId, g) : subU64(g, prior.groupId));
      w.varint(id);
    }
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
    } else if (!nextIs(id, prior.objectId)) {
      objectDelta = subU64(subU64(id, prior.objectId), 2);   // § Fetch Header: prior + delta + 2
    }
  }
  if (groupDelta !== null) flags |= FETCH_FLAG.GROUP_ID;
  if (objectDelta !== null) flags |= FETCH_FLAG.OBJECT_ID;

  var sgField = null;
  if (datagram) flags |= FETCH_FLAG.DATAGRAM;
  else if (cmpU64(sg, 0) === 0) flags |= 0x00;
  else if (prior && prior.subgroupId !== null && prior.subgroupId !== undefined && cmpU64(sg, prior.subgroupId) === 0) flags |= 0x01;
  else if (prior && prior.subgroupId !== null && prior.subgroupId !== undefined && nextIs(sg, prior.subgroupId)) flags |= 0x02;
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

// b + 1 === a, also when b is 2^64 - 1 (nothing follows it).
function nextIs(a, b) {
  var n = addU64(b, 1);
  return n !== null && cmpU64(a, n) === 0;
}

// Fetch streams are in group order, then Object ID order (what we build;
// what we parse cannot be out of order — see above).
function checkFetchOrder(prior, g, id, descending, fail) {
  var c = cmpU64(g, prior.groupId);
  if (c === 0) {
    if (cmpU64(id, prior.objectId) <= 0) throw fail('fetch stream: Object IDs must increase within a group');
  } else if (descending ? c > 0 : c < 0) {
    throw fail('fetch stream: groups out of ' + (descending ? 'descending' : 'ascending') + ' order');
  }
}

/** Prior state after `o` (an object, an End of Range, an End of Group / Track). */
export function nextFetchPrior(prior, o) {
  if (o.end !== undefined) {
    return { groupId: prior.groupId, objectId: normalize(BIG_U64_MAX),
             subgroupId: prior.subgroupId, priority: prior.priority };
  }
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
  if (typeof flags !== 'number') throw badObject('invalid Serialization Flags');
  if (flags >= 0x80) {
    if (flags === FETCH_END.GROUP || flags === FETCH_END.TRACK) {
      if (!prior) throw badObject('End of Group / End of Track before any object');
      return { end: flags, groupId: prior.groupId, objectId: prior.objectId };
    }
    if (!isFetchRange(flags)) throw badObject('invalid Serialization Flags 0x' + flags.toString(16));
    var gd = r.varint('End of Range Group ID Delta'), od = r.varint('End of Range Object ID Delta');
    var m = { range: flags, groupId: gd, objectId: od };
    if (prior) {
      if (descending) {
        if (cmpU64(prior.groupId, gd) < 0) throw overflow('End of Range Group ID below 0');
        m.groupId = subU64(prior.groupId, gd);
      } else {
        m.groupId = addU64(prior.groupId, gd);
        if (m.groupId === null) throw overflow('End of Range Group ID exceeds 2^64-1');
      }
      if (cmpU64(gd, 0) === 0) {
        m.objectId = addU64(prior.objectId, od);
        if (m.objectId !== null) m.objectId = addU64(m.objectId, 1);
        if (m.objectId === null) throw overflow('End of Range Object ID exceeds 2^64-1');
      }
    }
    return m;
  }
  var refsPrior = !(flags & FETCH_FLAG.GROUP_ID) || !(flags & FETCH_FLAG.OBJECT_ID) || !(flags & FETCH_FLAG.PRIORITY) ||
                  (!(flags & FETCH_FLAG.DATAGRAM) && ((flags & 3) === 1 || (flags & 3) === 2));
  if (!prior && refsPrior) throw badObject('first fetch object refers to a prior object');

  var o = { groupId: null, subgroupId: null, objectId: null, publisherPriority: undefined,
            properties: NO_PROPS, payloadLength: 0 };
  if (flags & FETCH_FLAG.GROUP_ID) {
    var gdelta = r.varint('Group ID Delta');
    if (!prior) o.groupId = gdelta;
    else {
      var step = addU64(gdelta, 1);
      o.groupId = step === null ? null
        : (descending ? (cmpU64(prior.groupId, step) < 0 ? null : subU64(prior.groupId, step)) : addU64(prior.groupId, step));
      if (o.groupId === null) throw overflow('fetch Group ID out of range');
    }
  } else {
    o.groupId = prior.groupId;
  }
  if (!(flags & FETCH_FLAG.DATAGRAM)) {
    var mode = flags & 3;
    if (mode === 0) o.subgroupId = 0;
    else if (mode === 3) o.subgroupId = r.varint('Subgroup ID');
    else {
      if (prior.subgroupId === null || prior.subgroupId === undefined) throw badObject('fetch object refers to a prior Subgroup ID that does not exist');
      o.subgroupId = mode === 1 ? prior.subgroupId : addU64(prior.subgroupId, 1);
      if (o.subgroupId === null) throw overflow('Subgroup ID exceeds 2^64-1');
    }
  }
  if (flags & FETCH_FLAG.OBJECT_ID) {
    var odelta = r.varint('Object ID Delta');
    if (flags & FETCH_FLAG.GROUP_ID) o.objectId = odelta;
    else {
      o.objectId = addU64(prior.objectId, odelta);
      if (o.objectId !== null) o.objectId = addU64(o.objectId, 2);
    }
  } else {
    o.objectId = addU64(prior.objectId, 1);
  }
  if (o.objectId === null) throw overflow('Object ID exceeds 2^64-1');
  if (flags & FETCH_FLAG.PRIORITY) o.publisherPriority = r.u8('Publisher Priority');
  else {
    if (prior.priority === undefined) throw badObject('fetch object refers to a prior Priority that does not exist');
    o.publisherPriority = prior.priority;
  }
  if (flags & FETCH_FLAG.PROPERTIES) o.properties = readObjectProperties(r);
  o.payloadLength = r.size('Object Payload Length');
  return o;
}

/**
 * The mirror of buildFetchObjectHeader: an object (with payloadLength —
 * the payload bytes follow), an End of Range, or an End of Group / Track.
 * null when more bytes are needed.
 */
export function parseFetchObjectHeader(bytes, offset, prior, descending) {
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
export function resolveLocationFilter(filter, largest, forFetch) {
  var ft = filter ? filter.filterType : LOCATION_FILTER.NONE;
  // Locations are 64-bit: a field past 2^53 is a BigInt (and a sum may
  // pass 2^64 - 1, "past the last Object"), so the arithmetic is exact.
  var next = largest ? { group: largest.group, object: addExact(largest.object, 1) } : { group: 0, object: 0 };
  var start, end = null;
  switch (ft) {
    case LOCATION_FILTER.NONE:        start = { group: 0, object: 0 }; break;
    case LOCATION_FILTER.NEXT_OBJECT: start = next; break;
    case LOCATION_FILTER.RELATIVE_START_GROUP: {
      var base = largest ? addExact(largest.group, 1) : 0;
      start = { group: cmpU64(base, filter.startGroup) > 0 ? subU64(base, filter.startGroup) : 0, object: 0 };
      break;
    }
    case LOCATION_FILTER.START:
      start = { group: filter.startGroup, object: filter.startObject }; break;
    case LOCATION_FILTER.START_END_GROUP:
      start = { group: filter.startGroup, object: filter.startObject };
      end = { group: addExact(filter.startGroup, filter.endGroupDelta), object: null }; break;
    case LOCATION_FILTER.START_END_OBJECT:
      start = { group: filter.startGroup, object: filter.startObject };
      end = { group: addExact(filter.startGroup, filter.endGroupDelta), object: filter.endObject }; break;
    default: throw inputError('unknown location filter type ' + ft);
  }
  if (forFetch) {
    if (!largest) return null;
    var eg = end ? cmpU64(end.group, largest.group) : 1;
    if (!end || eg > 0 || (eg === 0 && (end.object === null || cmpU64(end.object, largest.object) > 0))) {
      end = { group: largest.group, object: largest.object };
    }
    // end.object null: the whole of that group (an End Group before Largest's).
    var sg = cmpU64(start.group, end.group);
    if (sg > 0 || (sg === 0 && end.object !== null && cmpU64(start.object, end.object) > 0)) return null;
  }
  return { start: start, end: end };
}

// a + b, exact: a BigInt when it passes 2^53 - 1 (also past 2^64 - 1).
export function addExact(a, b) {
  if (typeof a === 'number' && typeof b === 'number' && a + b <= MAX_SAFE) return a + b;
  return normalize(BigInt(a) + BigInt(b));
}

/** Does Location {group, object} fall in a resolved range? */
export function inLocationRange(range, group, object) {
  var sg = cmpU64(group, range.start.group);
  if (sg < 0 || (sg === 0 && cmpU64(object, range.start.object) < 0)) return false;
  if (!range.end) return true;
  var eg = cmpU64(group, range.end.group);
  if (eg > 0) return false;
  return !(eg === 0 && range.end.object !== null && cmpU64(object, range.end.object) > 0);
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
export function authorityProblem(a, out) {
  var p = checkAuthority(a, out);
  return p ? p.reason : null;
}

/**
 * The same, telling the two AUTHORITY errors apart (§ AUTHORITY):
 * { reason, malformed } — malformed true when the value breaks RFC 3986's
 * syntax (MALFORMED_AUTHORITY), false when it is valid RFC 3986 but cannot
 * be used here (INVALID_AUTHORITY: userinfo, a port outside 1-65535);
 * null when fine.
 */
export function authorityError(a) { return checkAuthority(a, null); }

var URI_USERINFO = new RegExp('^(?:[' + URI_UNRESERVED + URI_SUB_DELIMS.replace(/[\\\]\-^]/g, '\\$&') + ':]|%[0-9A-Fa-f]{2})*$');

function checkAuthority(a, out) {
  function bad(reason) { return { reason: reason, malformed: true }; }
  function unusable(reason) { return { reason: reason, malformed: false }; }
  if (typeof a !== 'string') return bad('not a string');
  var userinfo = null, at = a.lastIndexOf('@');
  if (at >= 0) { userinfo = a.slice(0, at); a = a.slice(at + 1); }
  var host, port = '';
  if (a.charAt(0) === '[') {
    var close = a.indexOf(']');
    if (close < 0) return bad('an IP literal without "]"');
    host = a.slice(1, close);
    var rest = a.slice(close + 1);
    if (rest && rest.charAt(0) !== ':') return bad('something after the IP literal');
    port = rest.slice(1);
    if (!isIPv6(host) && !URI_IP_FUTURE.test(host)) return bad('an invalid IP literal');
  } else {
    var colon = a.lastIndexOf(':');
    host = colon < 0 ? a : a.slice(0, colon);
    port = colon < 0 ? '' : a.slice(colon + 1);
    if (!host) return bad('an empty host');
    if (!URI_REG_NAME.test(host)) return bad('an invalid host');
  }
  if (userinfo !== null && !URI_USERINFO.test(userinfo)) return bad('an invalid userinfo');
  if (port !== '' && !/^\d+$/.test(port)) return bad('an invalid port');
  // Valid RFC 3986 from here, but not usable: the URI becomes an https one,
  // where RFC 9110 forbids userinfo; a port must be 1-65535.
  if (userinfo !== null) return unusable('userinfo is not allowed');
  var portNum = 443;
  if (port !== '') {
    portNum = Number(port);
    if (portNum < 1 || portNum > 65535) return unusable('a port out of range');
  }
  if (out) { out.host = host; out.port = portNum; }
  return null;
}

/** What is wrong with a path (path-abempty [ "?" query ], as the PATH option carries it), or null. */
export function pathProblem(p) {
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
export function parseMoqtUri(uri) {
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
