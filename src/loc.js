/**
 * moqt/src/loc.js — LOC packaging of WebCodecs chunks
 * (draft-ietf-moq-loc-05).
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
 *   0x11 CODEC_STRING         bytes: the WebCodecs codec string in UTF-8
 *                             (AudioDecoderConfig / VideoDecoderConfig
 *                             .codec), Track or Object
 *
 * (LOC Private Properties exist only with Secure Objects; without
 * encryption the payload is the chunk alone.)
 *
 * Choices where the draft allows more than one placement (it lists
 * TIMESCALE, both configs and CODEC_STRING as "Track, Object";
 * moq-wg/loc #16, #18 and #30 are still open on this):
 *
 *   TIMESCALE    once, as a Track Property (1 000 000: WebCodecs
 *                timestamps are media-time µs, not wall-clock)
 *   VIDEO_CONFIG on every keyframe that has a description — a late
 *                joiner starts at a keyframe, and a resolution change
 *                carries its new config on the keyframe it applies to
 *   AUDIO_CONFIG opts.audioConfigOn 'track' (default): once, as a Track
 *                Property (one per object would put ~19 B of OpusHead on
 *                every 20 ms packet). MSF § 12.2 makes that a promise —
 *                Track property = immutable — so a config that changes
 *                mid-track is refused (write throws). 'object': on every
 *                object (each audio chunk is its group's first object),
 *                never on the track; it may change
 *   CODEC_STRING as a Track Property once known (opts.codec, else the
 *                encoder's first decoderConfig). Video, whose subscribers
 *                may be accepted before the encoder's first output: also
 *                on every keyframe, like VIDEO_CONFIG — unless opts.codec
 *                gave it from the start, then only on a keyframe where it
 *                changes. Audio (accepted only after the first output):
 *                on an object only when it changes
 *
 * The receiver accepts every placement: an object's value wins over the
 * track's.
 *
 * Object model (LOC § Examples):
 *   video  a keyframe opens a group; Object ID counts frames from 0 in
 *          decode order. Temporal layer N (metadata.svc.temporalLayerId)
 *          is the object's layer (TrackPublisher limitLayers), marked
 *          with VIDEO_FRAME_MARKING
 *   audio  every chunk is its own group, object 0
 *
 * Streams (MSF § LOC to MOQT Stream mapping — LOC itself leaves this
 * open): opts.streamMapping 'group' (default: every object of a group in
 * Subgroup 0, in Object ID order — one stream per group, all layers in
 * it) or 'object' (every object in its own subgroup, Subgroup ID = Object
 * ID). MSF allows no other mapping, so no subgroup per layer. Datagrams
 * (opts.delivery 'datagram' / 'deltas') are plain MOQT delivery that MSF
 * has no mapping for: such a track cannot be described in an MSF catalog
 * (msf.js locTrack refuses it).
 *
 * Group IDs (MSF § Group numbering): from opts.firstGroupId (default the
 * wall clock in ms), +1 per group. opts.previousGroupId (the last one
 * before a restart, when known) makes the first group say how many IDs
 * were skipped (PRIOR_GROUP_ID_GAP). Alternate tracks (opts.altGroup)
 * MUST start at one identical Group ID (MSF § 4.3): firstGroupId is
 * required with altGroup (msf.js AlternateGroup hands it out).
 *
 * Three parts:
 *   buildLocProperties / parseLocProperties  pure
 *   LocPublisher   encoder output → TrackWriter(s)
 *   LocSubscriber  Track objects → decoder input, in order, with frames
 *                  whose references are missing dropped
 */

import EventEmitter from './events.js';
import { PROPERTY, allProperties, buildImmutable, normU64, addExact } from './wire.js';
import { Reorderer } from './reorder.js';
import { TrackPublisher } from './publisher.js';

var MICROS = 1000000;

/**
 * Where a publisher's Group IDs start (MSF § 6.1): opts.firstGroupId, else
 * the wall clock in ms — above opts.previousGroupId (the last Group ID
 * before a restart: "the new starting Group ID MUST be greater"), whose
 * gap the first group signals (PRIOR_GROUP_ID_GAP, SHOULD).
 * → { firstGroupId, priorGap }. Throws if firstGroupId is not above it.
 */
export function restartGroups(opts, who) {
  var prev = opts.previousGroupId, first = opts.firstGroupId;
  if (prev !== undefined && (typeof prev !== 'number' || !Number.isInteger(prev) || prev < 0)) throw new TypeError(who + ': previousGroupId is an integer ≥ 0');
  if (first === undefined && prev !== undefined) first = Math.max(Date.now(), prev + 1);
  if (prev !== undefined && first <= prev) throw new RangeError(who + ': firstGroupId ' + first + ' is not above previousGroupId ' + prev + ' (MSF § 6.1)');
  return { firstGroupId: first, priorGap: prev !== undefined && first > prev + 1 ? first - prev - 1 : 0 };
}

// LOC § Codec String (draft-05). Not in wire.js's PROPERTY table (yet).
export var CODEC_STRING = PROPERTY.CODEC_STRING !== undefined ? PROPERTY.CODEC_STRING : 0x11;
var UTF8 = new TextEncoder();
var UNUTF8 = new TextDecoder('utf-8', { fatal: true });

// MSF § LOC to MOQT Stream mapping.
export var STREAM_MAPPING = { GROUP: 'group', OBJECT: 'object' };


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
 *   codec         the WebCodecs codec string, e.g. 'avc1.42e01f'
 * @returns {Array<{type, value}>}
 */
export function buildLocProperties(m) {
  var p = [];
  if (m.timestamp !== undefined) p.push({ type: PROPERTY.TIMESTAMP, value: checkUint(m.timestamp, 'timestamp') });
  if (m.timescale !== undefined) p.push({ type: PROPERTY.TIMESCALE, value: checkUint(m.timescale, 'timescale') });
  if (m.videoConfig) p.push({ type: PROPERTY.VIDEO_CONFIG, value: m.videoConfig });
  if (m.audioConfig) p.push({ type: PROPERTY.AUDIO_CONFIG, value: m.audioConfig });
  if (m.audioLevel) p.push({ type: PROPERTY.AUDIO_LEVEL, value: buildAudioLevel(m.audioLevel) });
  if (m.frameMarking) p.push({ type: PROPERTY.VIDEO_FRAME_MARKING, value: buildFrameMarking(m.frameMarking) });
  if (m.codec !== undefined) p.push({ type: CODEC_STRING, value: buildCodecString(m.codec) });
  return p;
}

/**
 * The LOC fields of a property list (Track or Object). Other properties
 * are ignored; a malformed LOC value throws.
 */
export function parseLocProperties(list) {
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
    else if (t === CODEC_STRING) m.codec = parseCodecString(v);
  }
  return m;
}

// LOC § Codec String: the string's UTF-8 (WebCodecs holds it as UTF-16).
// A codec string is never empty and has no unpaired surrogate, which has
// no UTF-8.
export function buildCodecString(codec) {
  if (typeof codec !== 'string' || !codec) throw new TypeError('LOC: the codec string must be a non-empty string');
  if (/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(^|[^\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(codec)) {
    throw new TypeError('LOC: the codec string has an unpaired surrogate (no UTF-8 for it)');
  }
  return UTF8.encode(codec);
}

export function parseCodecString(v) {
  if (!(v instanceof Uint8Array) || !v.length) throw new Error('LOC: CODEC_STRING must be non-empty bytes');
  try { return UNUTF8.decode(v); }
  catch (e) { throw new Error('LOC: CODEC_STRING is not UTF-8'); }
}

// RFC 6464 § 3: V (voice activity) in the top bit, level 0..127 below.
export function buildAudioLevel(a) {
  var level = a.level | 0;
  if (level < 0 || level > 127) throw new RangeError('LOC: audio level must be 0..127');
  return (a.voice ? 0x80 : 0) | level;
}

export function parseAudioLevel(v) {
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
export function buildFrameMarking(f) {
  var tid = f.tid | 0;
  if (tid < 0 || tid > 7) throw new RangeError('LOC: frame marking TID must be 0..7');
  var b0 = (f.start !== false ? 0x80 : 0) | (f.end !== false ? 0x40 : 0) |
           (f.independent ? 0x20 : 0) | (f.discardable ? 0x10 : 0) |
           (f.baseSync && tid ? 0x08 : 0) | tid;
  if (f.tl0PicIdx !== undefined) return new Uint8Array([b0, (f.lid | 0) & 0xff, f.tl0PicIdx & 0xff]);
  if (f.lid !== undefined) return new Uint8Array([b0, f.lid & 0xff]);
  return new Uint8Array([b0]);
}

export function parseFrameMarking(b) {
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
// is one), the LOC properties, and which subgroup an object rides in
// (MSF's stream mapping).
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
 *   firstGroupId     default Date.now() (see TrackPublisher), above
 *                    previousGroupId
 *   previousGroupId  the last Group ID of this track before a restart, when
 *                    known: its first object then carries PRIOR_GROUP_ID_GAP
 *                    (MSF § 6.1: SHOULD)
 *   altGroup         the MSF alternate group this track belongs to: needs
 *                    firstGroupId, the same for every track of the group
 *                    (MSF § 4.3; msf.js AlternateGroup)
 *   audioConfigOn    audio: 'track' (default) | 'object' — where
 *                    AUDIO_CONFIG goes (see the header; MSF § 12.2)
 *   cacheGroups      groups kept for fills (video 1, audio 0)
 *   cacheBytes       cap on the cache, default 16 MB
 *   immutable        true: the LOC properties travel inside Immutable
 *                    Properties (0xB), which relays must pass unchanged
 *   delivery         'subgroup' (default) | 'datagram' | 'deltas' (video:
 *                    keyframes on streams, other frames as datagrams) — the
 *                    datagram objects go as datagram 'fit' (see
 *                    TrackPublisher / TrackWriter for what happens to one
 *                    too large). Only 'subgroup' has an MSF stream mapping:
 *                    a datagram-delivered track has no catalog entry
 *                    (locTrack refuses it)
 *   maxDatagramPayload  optional: payloads above this go on streams even
 *                    where a datagram would fit (default: no such limit)
 *   minGroupMs       video: the shortest group (GOP) a subscriber's request
 *                    for a new one may cause — 'keyframeRequest' waits until
 *                    the current group is that old (default 0)
 *   codec            the codec string, when known before the encoder's first
 *                    output (CODEC_STRING on the track from the start)
 *   streamMapping    'group' (default) | 'object' — MSF § LOC to MOQT Stream
 *                    mapping; say the same in the catalog (locTrack's
 *                    streamMapping)
 *
 * Events: 'keyframeRequest' (video) — a subscriber asked for a new group
 * (§ NEW GROUP REQUEST; the track declares DYNAMIC_GROUPS): encode the
 * next frame with { keyFrame: true }.
 */
export function LocPublisher(opts) {
  if (!opts || (opts.kind !== 'video' && opts.kind !== 'audio')) {
    throw new TypeError("LocPublisher: kind must be 'video' or 'audio'");
  }
  var self = this;
  if (opts.altGroup !== undefined) {
    if (typeof opts.altGroup !== 'number' || !Number.isInteger(opts.altGroup)) throw new TypeError('LocPublisher: altGroup is an integer');
    if (opts.firstGroupId === undefined) throw new TypeError('LocPublisher: tracks of an alternate group MUST start at the identical Group ID (MSF § 4.3) — give every one the same firstGroupId (msf.js AlternateGroup does)');
  }
  if (opts.audioConfigOn !== undefined && opts.audioConfigOn !== 'track' && opts.audioConfigOn !== 'object') {
    throw new TypeError("LocPublisher: audioConfigOn is 'track' or 'object'");
  }
  var start = restartGroups(opts, 'LocPublisher');
  TrackPublisher.call(this, {
    firstGroupId: start.firstGroupId,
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
  this.delivery = this._delivery;
  this.altGroup = opts.altGroup;
  this.audioConfigOn = opts.kind === 'audio' ? (opts.audioConfigOn || 'track') : undefined;
  this._priorGap = start.priorGap;
  if (opts.streamMapping !== undefined && opts.streamMapping !== STREAM_MAPPING.GROUP && opts.streamMapping !== STREAM_MAPPING.OBJECT) {
    throw new TypeError("LocPublisher: streamMapping is 'group' or 'object'");
  }
  this.streamMapping = opts.streamMapping || STREAM_MAPPING.GROUP;
  if (opts.codec !== undefined) buildCodecString(opts.codec);   // checks it
  this._codec = opts.codec !== undefined ? opts.codec : null;
  this._codecFixed = opts.codec !== undefined;        // on the track from the start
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

LocPublisher.prototype.close = function (statusCode, reason) {
  if (this._keyTimer) { clearTimeout(this._keyTimer); this._keyTimer = null; }
  TrackPublisher.prototype.close.call(this, statusCode, reason);
};

// Track Properties: TIMESCALE, the codec string and (audioConfigOn
// 'track') the audio description once known.
LocPublisher.prototype._locTrackProperties = function () {
  var m = { timescale: MICROS };
  if (this._codec) m.codec = this._codec;
  if (this._audioConfig && this.audioConfigOn === 'track') m.audioConfig = this._audioConfig;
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

  var desc;
  if (this.kind === 'audio' && dc) {
    desc = dc.description ? toBytes(dc.description).slice() : null;
    // A Track property is the track's for its whole life (MSF § 12.2:
    // immutable); once subscribers may hold it, it cannot change.
    if (this.audioConfigOn === 'track' && this._ready && !sameBytes(desc, this._audioConfig)) {
      throw new Error("LocPublisher: the audio decoder config changed mid-track, but AUDIO_CONFIG is a Track Property (immutable, MSF § 12.2) — publish a new track, or use audioConfigOn: 'object'");
    }
  }

  var codecChanged = false;
  if (dc && dc.codec && dc.codec !== this._codec) {
    buildCodecString(dc.codec);
    codecChanged = this._codec !== null;
    this._codec = dc.codec;
  }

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
    // Subscribers accepted before the codec was known never got it on the
    // track: every keyframe says it (unless opts.codec gave it up front).
    if (key && this._codec && (!this._codecFixed || codecChanged)) m.codec = this._codec;
    var svc = metadata && metadata.svc;
    if (svc && svc.temporalLayerId !== undefined) {
      tid = svc.temporalLayerId;
      m.frameMarking = this._marking(key, tid);
    }
  } else {
    if (dc) this._audioConfig = desc;
    this.startGroup();
    // audioConfigOn 'object': on every object — each is its group's first.
    if (this.audioConfigOn === 'object' && this._audioConfig) m.audioConfig = this._audioConfig;
    if (this._ready && codecChanged) m.codec = this._codec;   // changed mid-track
    if (extra && extra.audioLevel) m.audioLevel = extra.audioLevel;
  }

  // END_OF_GROUP header bit: with a single layer (and audio, one chunk a
  // group) this subgroup holds the group's last object.
  var payload = chunkBytes(chunk);
  var wantDatagram = this._delivery === 'datagram' || (this._delivery === 'deltas' && chunk.type !== 'key');
  var datagram = wantDatagram && payload.length <= this._maxDatagramPayload ? 'fit' : false;
  // With datagrams in the mix no stream may say it holds the group's end;
  // nor, with layers (a subscriber limited to the base does not get the
  // group's last object), nor one subgroup per object (which one is last
  // is known only at the next keyframe).
  var single = this._delivery === 'subgroup' && (this.kind === 'audio' ||
    (!(this._layers > 1) && this.streamMapping === STREAM_MAPPING.GROUP));
  var props = this._wrap(buildLocProperties(m));
  // The first group after a restart: the Group IDs skipped since the last
  // one (MSF § 6.1; TrackPublisher signals later gaps itself).
  if (this._priorGap) { props.push({ type: PROPERTY.PRIOR_GROUP_ID_GAP, value: this._priorGap }); this._priorGap = 0; }
  var nextObj = this._objectId === -1 ? 0 : addExact(this._objectId, 1);
  var o = { subgroupId: this._subgroupFor(nextObj), properties: props,
            payload: payload, lastSubgroup: single, datagram: datagram };
  if (tid !== undefined) o.layer = tid;
  var obj = this.publish(o);
  if (this.kind === 'audio') this.setReady();
  return { groupId: obj.groupId, subgroupId: obj.subgroupId, objectId: obj.objectId };
};

// Which stream (subgroup) an object rides in — the one place that decides.
// MSF § LOC to MOQT Stream mapping: 'group' — every object of the group
// in one subgroup, in Object ID order; "All MOQT Objects SHOULD be placed
// on MOQT Subgroup 0 unless streamMapping indicates otherwise", so that
// one is 0. 'object' — each object in its own subgroup; its Object ID
// names it. Temporal layers are not subgroups under either mode: a layer
// is the object's `layer` (TrackPublisher), which limitLayers() uses.
LocPublisher.prototype._subgroupFor = function (objectId) {
  return this.streamMapping === STREAM_MAPPING.OBJECT ? objectId : 0;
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
//   sub.on('config', function (c) { decoder.configure({ codec: c.codec || fromCatalog, description: c.description }); });
//   sub.on('chunk',  function (c) { decoder.decode(new EncodedVideoChunk(c)); });
//
// 'config' carries what LOC carries: the codec string (CODEC_STRING,
// LOC draft-05) and the description. It fires before the first chunk once
// either is known, and again when one changes. Codecs without a
// description (VP8, VP9, Annex-B) get { codec } alone; a publisher that
// sends no CODEC_STRING leaves the codec to the MSF catalog.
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
//   'config' { codec?, description? }   before the first chunk it applies to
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
export function LocSubscriber(opts) {
  if (!opts || (opts.kind !== 'video' && opts.kind !== 'audio')) {
    throw new TypeError("LocSubscriber: kind must be 'video' or 'audio'");
  }
  var self = this;
  this._ee = new EventEmitter();
  this.kind = opts.kind;
  var tp = parseLocProperties(opts.track ? opts.track.properties : opts.properties);
  this._trackTimescale = tp.timescale || null;
  this._config = (this.kind === 'video' ? tp.videoConfig : tp.audioConfig) || null;
  this._codec = tp.codec || null;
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
  var key = video ? (fm ? fm.independent : normU64(o.objectId) === 0) : true;

  if (video && !this._accept(o, fm, key)) return;

  var cfg = video ? p.videoConfig : p.audioConfig;
  if (cfg && !sameBytes(cfg, this._config)) { this._config = cfg; this._configSent = false; }
  if (p.codec && p.codec !== this._codec) { this._codec = p.codec; this._configSent = false; }
  if (!this._configSent && (this._config || this._codec)) {
    this._configSent = true;
    var ev = {};
    if (this._codec) ev.codec = this._codec;
    if (this._config) ev.description = this._config;
    this._ee.emit('config', ev);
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
