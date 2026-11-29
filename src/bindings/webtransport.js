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
 *   var wt = new WebTransport(url, { protocols: [ALPN] });   // 'moqt-23'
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

import EventEmitter from '../events.js';
import { ALPN, SESSION_ERROR } from '../wire.js';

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
export function WebTransportBinding(options) {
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
