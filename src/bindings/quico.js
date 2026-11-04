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

import EventEmitter from '../events.js';
import { ALPN, SESSION_ERROR } from '../wire.js';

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
export function QuicoWebTransportBinding(options) {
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
