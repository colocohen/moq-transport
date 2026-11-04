# moq-transport

Media over QUIC Transport (**MOQT**) for browsers and Node.js.
It tracks [draft-ietf-moq-transport-22](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/) and negotiates with ALPN `moqt-22`.

- **No dependencies.** Ships as ESM and runs the same in the browser and in Node.
- **Sans-IO.** The library never opens a socket. You feed it bytes and it hands bytes back, so it can run over WebTransport, native QUIC, or any carrier you provide.
- **Callbacks and events, no Promises.**

```
npm install moq-transport
```

> Status: early. Implemented: the wire layer; the session (SUBSCRIBE with fill, PUBLISH, REQUEST_UPDATE, FETCH, TRACK_STATUS, PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, SUBSCRIBE_TRACKS, range filters, subgroup and fetch streams, datagrams); LOC packaging ([draft-ietf-moq-loc-04](https://datatracker.ietf.org/doc/draft-ietf-moq-loc/)); the MSF catalog. Every message parameter of the draft, with its rules. Not yet: a relay.

Files: `wire.js` (bytes), `session.js` (the protocol), `publisher.js` (`TrackPublisher`, `TrackCache`), `reorder.js`, `loc.js`, `msf.js` (catalog and its gzip), `bindings/`.

## Wire layer

Every MOQT structure comes as a pure pair of functions:

```js
var bytes = buildX(obj);             // → Uint8Array
var res   = parseX(bytes, offset);   // → { value, bytesRead } | null
```

- `null` means *not enough bytes yet*. This is normal on a stream: keep the buffer and wait for more data.
- A complete but invalid structure throws `MoqtWireError`. Its `.code` is the session error the draft requires, usually `PROTOCOL_VIOLATION`.
- Integers decode to `Number` up to 2^53−1 and to `BigInt` above that. Builders accept either type.

### Control messages

```js
import { buildMessage, parseMessage, MSG, PARAM } from 'moq-transport';

var bytes = buildMessage({
  type: MSG.SUBSCRIBE,
  requestId: 0,
  namespace: ['live', 'room1'],      // strings or Uint8Array
  trackName: 'video',
  params: [
    { type: PARAM.FORWARD, value: 1 },
    { type: PARAM.SUBSCRIBER_PRIORITY, value: 200 },
  ],
});

var res = parseMessage(streamBuffer, 0);
if (res) { handle(res.value); streamBuffer = streamBuffer.subarray(res.bytesRead); }
```

### Objects

```js
import { buildSubgroupHeader, buildSubgroupObjectHeader, parseStreamType,
         parseSubgroupHeader, parseSubgroupObject,
         buildDatagram, parseDatagram } from 'moq-transport';

var header = { trackAlias: 1, groupId: 7, subgroupId: 0, hasProperties: true };
send(buildSubgroupHeader(header));
// Only the bytes before the payload are built; the payload goes out
// as-is, so a large frame is never copied.
send(buildSubgroupObjectHeader(header, null, { objectId: 0, payload: keyframe })); send(keyframe);
send(buildSubgroupObjectHeader(header, 0,    { objectId: 1, payload: delta }));    send(delta);
```

## Session

`MoqtSession` runs one MOQT session without doing any I/O. A binding connects it to a real transport: it forwards the session's outgoing events to the transport, and calls the session's `receive*` methods with what arrives.

Two bindings come with it:
- **`WebTransportBinding`** is for anything with the browser's WebTransport API. That covers the browser itself, and also quico's Node client, which has the same API. It calls `session.start()` once the transport is ready. The W3C API has no way to send RESET_STREAM_AT, so its resets are plain.
- **`QuicoWebTransportBinding`** is for the server side of a quico (≥ 0.6) WebTransport session. It takes the `req` / `res` of the CONNECT, so moqt does not import quico. Then it:
  - answers the CONNECT: 200, with `WT-Protocol: "moqt-22"` when the client offered it, or 400 when the client offered only other versions;
  - starts the session;
  - maps everything to quico's own stream API: `resetStream(code, { reliableSize })` (RESET_STREAM_AT where the peer supports it), `stopSending`, `sendOrder`, `write()`/`'drain'` backpressure, datagrams with `outgoingMaxAge`, `closeSession`;
  - reads `maxDatagramSize()` again for every datagram, since it grows with the path MTU;
  - reports a stream as delivered (`receiveStreamFinished`) only on quico's `'committed'`, when every byte and the FIN have been acknowledged ("all data committed"). That is where SUBGROUP_DELIVERY_TIMEOUT's clock stops. A subgroup still unacknowledged when the timeout expires is reset even after its FIN, so what was lost is not sent again. This needs quico with `'committed'` and `resetStream()` after `end()`;
  - emits `'draining'` when the client sends DRAIN, so the application can send a GOAWAY.

```js
quico.createServer({ key, cert }, function (req, res) {
  var session = new MoqtSession({ role: 'server' });
  new QuicoWebTransportBinding({ session: session, req: req, res: res });
});
```

Both bindings report a stream as delivered only when every byte and the FIN have been acknowledged, which is where SUBGROUP_DELIVERY_TIMEOUT's clock stops. In the quico binding that point is quico's `'committed'` event. In the WebTransport binding it is `writer.close()` resolving: measured on Chromium 141 through a relay with a 400 ms round trip, `close()` resolved one round trip after the FIN left. An `abort()` while `close()` was still waiting sent RESET_STREAM with its code, so a reset after the FIN works from the browser too.

Both bindings treat a stream that failed because its session ended (WebTransport's WT_SESSION_GONE, or a WebTransportError with source `'session'`) as the end of the session, not as a reset of that stream. Those failures can arrive before the session's own close does. Passed on as a reset, the control stream's would be read as a protocol violation.

```js
import { MoqtSession, REQUEST_ERROR } from 'moq-transport';

var s = new MoqtSession({ role: 'client', implementation: 'my-app/1.0' });   // default 'moqt/0.0.1'; false: none

// Binding side (outgoing)
s.on('stream_open',  function (sid, kind) { /* open a 'uni' or 'bidi' stream */ });
s.on('stream_data',  function (sid, bytes, fin) { /* write to it */ });
s.on('stream_reset', function (sid, code) {});
s.on('stop_sending', function (sid, code) {});
s.on('datagram',     function (bytes) {});
s.on('transport_close', function (code, reason) {});

// Binding side (incoming)
//   var sid = s.receiveStreamOpen('uni' | 'bidi');
//   s.receiveStreamData(sid, bytes, fin);
//   s.receiveStreamReset(sid, code);  s.receiveStopSending(sid, code);
//   s.receiveDatagram(bytes);         s.transportClosed(info);

s.start();

// Subscriber
s.subscribe({ namespace: ['live', 'room1'], name: 'video' }, function (err, track) {
  if (err) return console.error(err.code, err.reason);
  track.on('object', function (obj) { /* obj.groupId, obj.objectId, obj.payload, obj.properties */ });
  track.on('done',   function (info) { /* PUBLISH_DONE */ });
  // track.update({ forward: false }, cb);   track.close();
});

// Publisher
s.on('subscribe', function (sub) {          // sub: the request AND its TrackWriter
  if (sub.name !== 'video') return sub.reject(REQUEST_ERROR.DOES_NOT_EXIST);
  sub.on('cancel', function () {});          // can come even before the answer
  sub.accept();                              // { delivery: 'datagram' }: the default mode
  sub.write({ groupId: 0, objectId: 0, payload: bytes, properties: [] });
  // sub.close();                            // PUBLISH_DONE
});
```

**The peer's SETUP.** `on('setup', function (info, answer) { … })` sees it first — `info.path`, `info.authority`, `info.auth`, `info.implementation`, `info.options` — and may answer later (a lookup); until then nothing from the peer is processed. `answer()` goes on to `'ready'`; `answer(code, reason)` closes the session, e.g. `SESSION_ERROR.INVALID_PATH` for a path not served here (§ PATH, § AUTHORITY). With no listener the session goes on at once. Before the hook, the session checks what the draft fixes: PATH and AUTHORITY never from a server nor over WebTransport (`INVALID_PATH` / `INVALID_AUTHORITY`), and following RFC 3986 (`MALFORMED_PATH` / `MALFORMED_AUTHORITY`, userinfo included).

**Transport and URI.** The binding tells the session what it runs on: `session.useTransport('webtransport' | 'quic')` (the WebTransport binding does it itself), or the `transport` option. A client given `uri: 'moqt://…'` sends AUTHORITY and PATH from it over native QUIC — the draft requires both there — and never over WebTransport, where the URI went in the CONNECT request; `session.uri` keeps it.

**Reserved namespaces.** A request under `.session` (the implementation's; none defined here) or under `.` (reserved for nothing, § Reserved Namespaces) is refused with `DOES_NOT_EXIST` before the application sees it — a prefix update to either too, which, as any failed update of a namespace request, ends the request. Other names starting with `.` reach the application, for future definitions. The session refuses to publish under either.

**Range Filters before the peer's SETUP.** Its MAX_FILTER_RANGES is unknown until then, and the default is 0 ("MUST NOT send any such filter"): a request with Range Filters made earlier waits for the SETUP, then goes — or fails here with `INVALID_FILTER`, never reaching the wire.

**Track Properties from options.** What `accept()` / `publish()` options declare (delivery timeouts, default priority, group order) replaces an application property of the same type, so what is announced is what the writer does.

**Errors.** Every error the session gives carries `err.code` and `err.source` — `'request'` (REQUEST_ERROR), `'publishDone'`, `'stream'` (a reset / STOP_SENDING) or `'session'` — since the four code spaces overlap (0x4 is GOING_AWAY for a stream, something else for a request). An unknown code reads as that space's INTERNAL_ERROR, as § Error Handling requires, with `err.receivedCode` keeping what came (likewise `'done'`'s `statusCode` and `'close'`'s `code`). `err.reason` is the peer's text as sent; `err.message` has it sanitized (printable ASCII; the rest as `\xNN`), since messages end up in logs (§ Logging of Untrusted String Fields). A request with no listener is refused with `NOT_SUPPORTED` (a PUBLISH with `UNINTERESTED`).

Every request from the peer arrives as **one object**: its fields (`namespace`, `name`, `filter`, `fill`, …), `accept()` / `reject()`, and its events from the first moment. The application can answer later (after a lookup, say); if the peer cancels in the meantime it hears `'cancel'`, `closed` becomes true, and a late `accept()` throws instead of returning something dead. `'subscribe'` gives a `TrackWriter`, `'publish'` a `Track`, `'fetch'` a `FetchRequest`, `'trackStatus'` a `TrackStatusRequest`. A REQUEST_UPDATE that overtakes the answer waits for it. With no listener, the request is refused.

### Refusing a request: retry and redirect

Every `reject(code, reason, o)` takes the same `o`:

```js
sub.reject(REQUEST_ERROR.EXCESSIVE_LOAD, 'busy', { retryAfter: 500 });   // try again in 500 ms (0 = at once)
sub.reject(REQUEST_ERROR.DOES_NOT_EXIST);                                // no retryAfter: do not retry
sub.reject(REQUEST_ERROR.REDIRECT, 'moved', {
  redirect: { uri: 'moqt://edge2.example.com/live', namespace: ['live', 'room1'], name: 'video' } });
```

The requester's error carries the same: `err.retryAfter` (ms; `null` = do not retry) and, for `REDIRECT`, `err.redirect = { uri, namespace, name }` (`uri` `null` = this session's server; no `name` for namespace requests). On the wire the Retry Interval is ms + 1, with 0 for "never"; the session converts both ways. Following a redirect, retrying, and spreading retries out (the draft suggests randomizing the interval) are the application's: the session opens no connections.

What the peer would have to close the session over is refused before sending: `REDIRECT` without a target, a redirect with another code, a Connect URI from a client, a Track Name in a namespace request's redirect. Received, the last two, and a `REDIRECT` answering a REQUEST_UPDATE, are a `PROTOCOL_VIOLATION`.

### GOAWAY and moving to another session

**The whole session.** `session.goaway(uri, timeoutMs)` tells the peer to move (only a server gives a URI, at most 8,192 bytes). After a GOAWAY from the peer, every new request (subscribe, fetch, trackStatus, publish, the namespace requests) fails at once with `GOING_AWAY` and never reaches the wire. `session.goawaySent` and `session.goawayReceived` (`{ uri, timeout }`, `uri` null = the same server) let the application refuse incoming requests itself (`reject(REQUEST_ERROR.GOING_AWAY)`); the session does not, since a relay may still want the subscriptions moving to it.

- **Timer.** With `timeoutMs` > 0 the sender closes the session when it runs out: `GOAWAY_TIMEOUT` if requests are still open, else `NO_ERROR`.
- **`'drained'`.** After a GOAWAY either way, each time no request is left open (`session.openRequests()`), so the application can close politely before the timer.

**One request.** Every long-lived request object, on both sides, has `goaway(uri, timeoutMs)` and the `'goaway'` event: only that request moves. When the timeout runs out the sender resets its stream with `GOING_AWAY`, and the request ends on both sides as if cancelled.

**Moving.** The library opens no connections. Once the application has a new session, `moveTo` sends the same request there and keeps the object the application holds; its listeners stay, its methods act on the new request, and each object (each namespace) is delivered once:

```js
old.on('goaway', function (g) {
  var fresh = connect(g.uri || currentUri);           // the application's own binding
  fresh.on('ready', function () {
    old.migrateTo(fresh, function (errors) { /* [] when everything moved */ });
  });
});
old.on('drained', function () { old.close(); });
```

| Request | Moves | The old one ends |
|---|---|---|
| `track.moveTo(s, o, cb)` (our SUBSCRIBE) | same options, current priority and filters, no fill | once it has reached the first object the new one delivered, or when it ends. An idle track waits on the old session until it publishes again |
| `track.continueWith(newTrack)` (a PUBLISH from the peer) | the publisher re-published elsewhere; accept the new one, then join it | as above |
| `fetch.moveTo(s, o, cb)` | the same range; nothing up to the last object delivered comes twice | at the new answer |
| `watch.moveTo(...)` (PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, SUBSCRIBE_TRACKS) | known namespaces are not announced again; a SUBSCRIBE_TRACKS PUBLISH for a track already open joins it | at the new answer |
| `writer.moveTo(s, o, cb)` (our PUBLISH) | objects go out on both meanwhile | at PUBLISH_OK, with PUBLISH_DONE `GOING_AWAY` |

`o` overrides options; tokens registered on the old session go by value. A failed move (`cb(err)`) leaves the old request as it was.

**Where to connect.** GOAWAY and REDIRECT carry `moqt://` URIs as strings. `parseMoqtUri()` takes one apart:

```js
var u = parseMoqtUri('moqt://relay.example.com:4443/live/room?token=abc#t:12');
u.https       // 'https://relay.example.com:4443/live/room?token=abc'  → new WebTransport(u.https)
u.host, u.port              // native QUIC: where to connect (443 when absent)
u.authority, u.path         // native QUIC: the AUTHORITY and PATH setup options ('/live/room?token=abc')
u.fragment    // { type: 't', value: '12' } — local, never sent
```

A malformed URI throws, saying what is wrong. `authorityProblem()` and `pathProblem()` check the setup options by the same rules.

### Timers

The draft names the timeouts (session close codes, § PUBLISH_DONE) but leaves the values to the implementation. Session options, in ms (0 = off):

| Option | Default | When it runs out |
|---|---|---|
| `controlMessageTimeout` | 10 000 | No SETUP from the peer, or no answer to a request or update: the session closes with `CONTROL_MESSAGE_TIMEOUT`. A SUBSCRIBE's `rendezvousTimeout` is added: the peer may hold it on purpose |
| `dataStreamTimeout` | off | No byte at all in the middle of a data stream's header or object: `DATA_STREAM_TIMEOUT`. Any byte restarts it, so a slow stream that moves is fine. Off by default because priorities can legitimately starve a low-priority stream (a fill behind live video) for a long time |
| `idleSubgroupTimeout` | off | No new object on an open subgroup stream: STOP_SENDING on that stream only (as the draft allows); the subscription goes on. Quiet tracks are normal, so only the application knows the right value |
| `publishDoneTimeout` | 2 000 | After PUBLISH_DONE, streams still announced (Stream Count) are waited for at least the larger delivery timeout and this; then only those already open |

More data streams than PUBLISH_DONE's Stream Count close the session (`PROTOCOL_VIOLATION`), except for a shared alias, where the draft does not say which subscription a stream counts for, and for the "unknown" count (2^64 − 1).

### Resource limits

QUIC's stream limits and flow control are the first line (§ Resource Exhaustion). On top, what the draft asks for, with the values left to the implementation. Session options (0 = none):

| Option | Default | When it is reached |
|---|---|---|
| `maxPeerRequests` | none | Requests the peer holds open here. One more is refused with `EXCESSIVE_LOAD` (with `maxPeerRequestsRetryAfter`) before the application sees it |
| `unknownAliasTimeout` | 2 000 ms | Data for a Track Alias no subscription has claimed is held "briefly" (§ Unknown Track Alias); then dropped, its streams stopped |
| `unknownAliasBytes` | 4 MB | All held data together; above it the oldest held objects go |
| `maxObjectSize` | 64 MB | An incoming object announcing more — or more than that waiting on a stream not readable yet (a fetch before FETCH_OK, anything before the peer's SETUP) — costs its stream: STOP_SENDING, `EXCESSIVE_LOAD`. The subscription goes on |
| `maxBufferedBytes` | 64 MB | Bytes queued for sending on data streams. Above it the lowest-priority streams with queued data are reset (`EXCESSIVE_LOAD`) until it fits, as § Resource Exhaustion requires; a subgroup so reset is not reopened |

Per subscription, `accept({ maxBufferedBytes })` (or `publish()`): a subscriber whose own queue grows past it ends with PUBLISH_DONE `TOO_FAR_BEHIND`, and what was queued for it never goes. Rate limiting by time (requests per second) is relay policy and belongs there.

### How subgroup streams end

A FIN tells the subscriber it has every object of the subgroup, so the writer uses one only when that is true (§ Closing Subgroup Streams).

- **Reset instead of FIN.** Pausing resets the open subgroup streams. So does an update that moves the range past them, and so does `close()` with any status other than `TRACK_ENDED`.
- **One stream per subgroup.** A subgroup never spans two streams. Once its stream has ended for any reason, writes to it return `false` (a `TrackPublisher` then continues that subscriber at the next group).
- **Ending groups.** By default, writing a newer group ends the older ones. `accept({ endGroupsOnNewer: false })` keeps several groups open until `endGroup(g)` or `close()`.
- **FIRST_OBJECT.** A stream carries FIRST_OBJECT only when it starts with the first object ever published in its subgroup. `TrackPublisher` marks those objects (`obj.first`); otherwise only object 0 of a group counts. Receivers see it as `obj.first`.

### Delivery Mode, and objects in parts

**Delivery Mode is the object's** (§ Objects): `write({ …, datagram: true })` sends that object as a datagram, `datagram: false` on a stream; `accept({ delivery })` is only the default for objects that do not say. A track may mix both, even within a group. `TrackPublisher({ delivery })` gives every object one mode for all subscribers (and its cache keeps it, so fills match); `LocPublisher({ delivery: 'deltas' })` sends keyframes on streams and the other frames as datagrams, and `'datagram'` everything. A datagram is one packet: the binding tells `session.setMaxDatagramSize(n)` (WebTransport's `maxDatagramSize`), and with `datagram: true` a larger one is refused (`write()` throws) — what a relay passing objects on needs. `datagram: 'fit'` is the original publisher's choice instead: a datagram where the whole OBJECT_DATAGRAM fits on this writer's transport (1100 bytes when the binding has not said), the subgroup's stream otherwise, decided per writer. `LocPublisher` uses `'fit'`; `maxDatagramPayload` can lower the bar further.

**Objects in parts** (§ Objects: a publisher "SHOULD begin sending incomplete objects when available") — what a relay needs to forward an object while it arrives:

```js
var o = writer.writeStart({ groupId: 0, objectId: 0, length: 2000000, properties: [] });  // also FetchRequest
o.write(part); o.write(part); o.end();       // exactly `length` bytes; o.abort(code) resets the stream

client.subscribe({ namespace: ns, name: 'video', partialObjects: true }, function (err, track) {   // also fetch()
  track.on('objectStart', function (obj) {   // header in: groupId, objectId, payloadLength, properties …
    obj.on('data', function (bytes) {});      // each part as it arrives
    obj.on('end', function () {});
    obj.on('abort', function (code) {});      // its stream was reset, the track was malformed, …
  });
});
```

`writeStart()` returns null when the writer does not send the object (paused, filtered out); until `end()` its subgroup takes no other object, and if the stream must end first (`endGroup()`, an early close) it is reset — a FIN would claim the object complete — and the sink's `write()` returns false. Receiving, the malformed checks that compare payloads run at `'end'`, and `maxObjectSize` does not apply: nothing is held. A shared alias delivers whole objects.

### Object statuses, gaps, and what the subscriber hears

- **Statuses.** An object is normal (0), `END_OF_GROUP` (3) or `END_OF_TRACK` (4); anything else is a `PROTOCOL_VIOLATION`, and is never built. After `END_OF_GROUP` the writer sends nothing more of that group; after `END_OF_TRACK`, nothing at all. Neither counts toward Largest Object. An object after either status on the same stream closes the session.
- **TrackPublisher.** `endGroup()` publishes `END_OF_GROUP` at the next Object ID and ends the group's streams. `close()` (with `TRACK_ENDED`) publishes `END_OF_TRACK` first, so a cache, and a FETCH it serves, can say End of Track.
- **Skipping.** `startGroup(id)` may jump ahead and `publish({ objectId })` may skip IDs: the publisher adds a Prior Group ID Gap (0x3C) or Prior Object ID Gap (0x3E) to the next object.
- **The header bit.** With `obj.lastSubgroup` the subgroup header says END_OF_GROUP; with the stream's FIN that means nothing after its last object exists in the group. `LocPublisher` sets it with one layer, and for audio.
- **`'range'`.** Whatever a live object says does not exist (a gap property, the header bit + FIN) reaches `track.on('range', r)` as `nonexistent`, before the object itself — the same signal a fetch stream gives. `Reorderer` uses it to stop waiting.

**Immutable Properties (0xB).** `{ type: PROPERTY.IMMUTABLE_PROPERTIES, value: buildImmutable([...]) }` wraps properties a relay may not change. Readers (`getProperty`, `allProperties`, LOC, MSF) look inside it automatically. `new LocPublisher({ immutable: true })` sends its LOC properties that way.

**Per-subgroup delivery timeouts.** An `OBJECT_DELIVERY_TIMEOUT` or `SUBGROUP_DELIVERY_TIMEOUT` property on a subgroup's first object overrides the track's value for that subgroup. The subgroup timer starts when the subgroup ends, even while its stream is still blocked. A datagram goes to the binding as `'datagram'(bytes, maxAge)`; the WebTransport binding sets `datagrams.outgoingMaxAge` from it (only when it changes), so the browser drops a datagram that waited too long.

### Extensions and Mandatory Track Properties

```js
var s = new MoqtSession({ role: 'client', extensions: [
  { option: 0x3802, value: 1, trackProperties: [0x4002],   // the 0x4000–0x7FFF types it defines
    changesControl: false,                                 // true: hold our requests until the peer's SETUP
    negotiate: function (ours, theirs) { return theirs; } } // optional; false = not agreed
] });
s.on('ready', function () { s.extensions; });             // the ones both sides declared
```

A Track Property in 0x4000–0x7FFF must be understood. One we do not know: an incoming PUBLISH is refused, a SUBSCRIBE_OK or FETCH_OK is cancelled, both with `UNSUPPORTED_EXTENSION`. Sending, the session refuses to put one in front of a peer that did not negotiate it (`accept()` and `publish()` throw, `SubscribeTracksRequest.publish()` returns `null`). Before the peer's SETUP arrives nothing counts as negotiated. One as an Object Property is a malformed track.

### Malformed tracks

The session checks every object it receives against the rules of § Malformed Tracks and § Caching Relays: a subgroup with two Publisher Priorities, an object after a subgroup's final object or after the end of a group or track, two FINs with different finals, a status below an object already received, the same object again with another payload, Immutable Properties, delivery mode, subgroup or priority, gap properties that contradict what arrived, nested or repeated 0xB. The subscription then ends with `MALFORMED_TRACK`: the track hears `'error'` (`err.code === PUBLISH_DONE.MALFORMED_TRACK`, the reason in `err.message`) and closes; a FETCH's callback gets the error. The writers (`TrackWriter`, `FetchWriter`) refuse to send an object whose own properties would be malformed.

State is kept per track for the newest `malformedWindow` groups (session option, default 16); a conflict with anything older goes unnoticed.

Several subscriptions to one track may share a Track Alias (§ Track Alias). The session then sorts each object by every subscription's own filters and delivers it once per subscription. An alias the publisher reuses after an earlier subscription ended works again, even when its data overtakes the SUBSCRIBE_OK.

### Priorities and flow control

- **Send order.** Every stream the session opens comes with a `sendOrder` number in `stream_open(sid, kind, sendOrder)`; higher is sent first. It encodes the draft's scheduling rules: control, then requests, then data by subscriber priority, publisher priority, group order and subgroup. When a subscriber changes its priority, `stream_priority(sid, sendOrder)` re-ranks the open streams. The WebTransport binding passes it straight to `createUnidirectionalStream({ sendOrder })`.
- **Request streams** rank above every data stream, by subscriber priority among themselves — including those the peer opened (our answers on them), and both ends follow a priority update.
- **The fill** (§ Scheduling Algorithm, rules 3–4): with the subscription's group order, ascending, it goes above every group of the subscription; with another order, or descending, below. It follows a priority update unless FILL_PARAMETERS gave it its own. A publisher with no cache resets a fill with `UNKNOWN_OBJECT_STATUS`.
- **Backpressure.** The binding reports `receiveStreamBlocked(sid)` and `receiveStreamWritable(sid)`. While a data stream is blocked, objects wait inside the session rather than in the transport. `writer.bufferedAmount` counts the queued bytes, and `'drain'` fires when the queue empties.
- **Delivery timeouts.** Set `objectDeliveryTimeout` and/or `subgroupDeliveryTimeout` (in ms) on `accept()`, `publish()`, `subscribe()` or `update()`. When both the publisher and the subscriber set a value, the smaller one is used. Queued objects that expire are dropped by resetting the stream with `DELIVERY_TIMEOUT`, and that subgroup is not reopened. For live media this is how stale groups get skipped. A subgroup may override the track's values (see below).

- **RESET_STREAM_AT.** `stream_reset(sid, code, reliableSize)`: for a data stream, the bytes of its header already handed to the binding (§ Closing Subgroup Streams: the reliable size "SHOULD include the stream header", so the receiver knows the subscription and counts the stream for PUBLISH_DONE); 0 otherwise. A binding with RESET_STREAM_AT (draft-ietf-quic-reliable-stream-reset, in the RFC Editor queue) uses it: the quico binding does; the WebTransport binding cannot ask the browser for it and sends a plain reset. Receiving needs nothing: bytes before a reset are read as usual.
- **Padding.** Padding streams and datagrams received are discarded, as required. Sending them (a MAY, for probing bandwidth) is not implemented: a subscription at priority 255 does the same job.

Stream ids belong to the session in both directions. The binding maps them to its own streams, so the session doesn't depend on how any particular transport numbers streams.

### Joining mid-group: fill

A subscription normally gets what is published from now on. With `fill` it also gets what is already there, on a separate fetch stream (draft-22 § Fill Semantics; this replaces the "Joining FETCH" of earlier drafts).

```js
// Subscriber: the current group so far, then live (§ Joining an Ongoing Track)
session.subscribe({ namespace: ns, name: 'video', fill: 1 }, cb);
// fill: N — N-1 groups further back;  fill: { groups | filter, timeout, priority, groupOrder }
// fill: {} — no fill filter: the subscription's own range (the track up to Largest Object)

// Publisher: the session keeps nothing, so the fill comes from a TrackCache
var cache = new TrackCache({ maxGroups: 1 });       // add() every object you write
session.on('subscribe', function (sub) {
  sub.accept({ largest: cache.largest });
  cache.serveFill(sub);                             // = sub.openFill() → FetchWriter, filled, closed
});
```

Fill objects arrive through the track's `'object'` event with `fill: true`. What the fill stream says about objects it did not carry (marked ranges, and unmarked gaps, which the draft defines as non-existent) arrives as `'range'`, so `Reorderer` and `LocSubscriber` never wait for them. Ranges are always given in ascending terms, even for a descending stream.

`'fill'(err)` ends the fill: `null` when it is complete, or an error carrying the reset code when the publisher gave up, in which case what did not arrive was first reported as `unknown`. The same holds for a FETCH whose data stream is reset (`'error'`, then `'close'`). On the publishing side:
- An empty fill range opens no stream.
- A `TrackPublisher` without a cache fails a fill by opening the stream and resetting it, which is the draft's only way to say so.
- Closing a subscription resets a fill that is still being written, rather than calling it complete. `FetchWriter` (write objects as they become available, `markRange()`, `close()`) is the same class a FETCH response uses, and `TrackCache` is what a relay will serve from.

A fill can also be asked for later, on an existing subscription: `track.update({ fill: 1 }, cb)`. On the publisher the writer emits `'update'(u)` with `u.fill` and `u.openFill()`; `TrackPublisher` answers it from its cache by itself.

`LocPublisher` keeps the current GOP in a cache by default, so with `pub.accept(sub)` a viewer who subscribes with `fill: 1` gets a picture at once instead of waiting for the next keyframe.

### FETCH: past objects, without subscribing

```js
// Subscriber
var f = session.fetch({ namespace: ns, name: 'video',
                        filter: { filterType: LOCATION_FILTER.START_END_GROUP, startGroup: 10, startObject: 0, endGroupDelta: 2 },
                        groupOrder: GROUP_ORDER.DESCENDING },   // optional; priority, timeout, rangeFilters
  function (err, fetch) { /* FETCH_OK: fetch.end, fetch.endOfTrack, fetch.properties */ });
f.on('object', function (obj) {});
f.on('range',  function (r) { /* objects the publisher says it will not send, and why */ });
f.on('end',    function () { /* everything delivered */ });
// f.update({ priority: 10 }, cb);  f.close();     // close = cancel

// Publisher
session.on('fetch', function (fr) {      // fr.filter, fr.groupOrder, fr.rangeFilters …
  // fr.accept({ end, endOfTrack, properties }) → FETCH_OK, then fr.write() / markRange() / close()
  // or fr.write() first and fr.ok({ end }) once the End Location is known
  // fr.reject(code, reason) (default INVALID_RANGE)
  publisher.fetch(fr);                    // a TrackPublisher serves it from its TrackCache
});
```

Objects can arrive before the callback: the draft lets a publisher start sending before it knows the End Location. The data stream is a fetch stream in the order asked for; groups the cache no longer has are marked `UNKNOWN` instead of being silently skipped. With no `'fetch'` listener the session answers `NOT_SUPPORTED`.

### TRACK_STATUS

```js
session.trackStatus({ namespace: ns, name: 'video' }, function (err, st) { /* st.largest, st.properties */ });
session.on('trackStatus', function (ts) {
  publisher.trackStatus(ts);              // or ts.accept({ largest, properties }) / ts.reject(code)
});
```

Answers what a SUBSCRIBE would, without subscribing. No listener → `NOT_SUPPORTED`.

### Range filters

A subscription, a fill or a fetch can narrow what it receives with the draft's range filters: `SUBGROUP_FILTER`, `OBJECTID_FILTER`, `PRIORITY_FILTER`, `OBJECT_PROPERTY_FILTER` (0x25–0x28). Filters with the same `setId` are AND-ed and different sets are OR-ed; an object is sent when it passes Forward, the location filter and the range filters.

```js
session.subscribe({ namespace: ns, name: 'video',
  rangeFilters: [{ type: PARAM.SUBGROUP_FILTER, setId: 0, ranges: [{ start: 0, end: 1 }] }] }, cb);   // base layers only
track.update({ rangeFilters: [...] });             // replaces the filters of those types
track.update({ removeFilters: [PARAM.SUBGROUP_FILTER] });
```

- The publisher's session applies them: `writer.write()` returns `true` for an object that was filtered out (it was handled, not refused), so a `TrackPublisher` keeps going.
- Each side announces `MAX_FILTER_RANGES` in SETUP (session option `maxFilterRanges`, default 64). A request over the peer's limit fails locally; one over ours is refused with `INVALID_FILTER` (on an update, the subscription ends with `UPDATE_FAILED`).
- With filters present, an unmarked gap on a fetch stream may just be filtered out, so it is reported as unknown rather than non-existent.
- `TRACK_PROPERTY_FILTER` (0x29) applies to whole tracks: SUBSCRIBE_TRACKS uses it to pick which tracks a subscriber gets (`SubscribeTracksRequest.publish()` returns `null` for a track that fails it — see Namespaces).

### Namespaces

Three requests let peers find each other's tracks by namespace prefix (draft-22 § Publisher and Namespace Discovery). Prefixes match field by field, so `['room1']` covers `['room1', 'alice']` but not `['room10']`; `[]` covers everything.

```js
// PUBLISH_NAMESPACE: "I have tracks under this prefix"
var ann = session.publishNamespace({ namespace: ['room1'] }, function (err, ann) { /* ann.expires */ });
ann.close();                                       // withdraw
session.on('publishNamespace', function (r) { r.accept(); /* r.close(code) revokes */ });

// SUBSCRIBE_NAMESPACE: "tell me what is under this prefix, and what changes"
session.subscribeNamespace({ namespace: ['room1'] }, function (err, w) {
  w.on('namespace', function (ns) {});            // full namespaces: ['room1', 'alice']
  w.on('done', function (ns) {});
  // w.namespaces;  w.update({ namespace: ['room1', 'vip'] }, cb);  w.close();
});
session.on('subscribeNamespace', function (r) {
  r.accept();
  r.add(['room1', 'alice']);                       // NAMESPACE (the suffix goes on the wire)
  r.remove(['room1', 'alice']);                    // NAMESPACE_DONE
});

// SUBSCRIBE_TRACKS: "subscribe me to every track under this prefix, now and later"
session.subscribeTracks({ namespace: ['room1'], fill: 1, priority: 10 }, function (err, w) {
  w.on('publish', function (track) { track.accept(); });   // one PUBLISH per track
  w.on('skipped', function (ns, name) {});                  // PUBLISH_SKIPPED
});
session.on('subscribeTracks', function (r) {
  r.accept();
  var writer = r.publish({ namespace: ['room1', 'alice'], name: 'video' });   // or null: not for this subscriber
  // r.skip(ns, name);   or, from a TrackPublisher:  video.offer(r, { namespace: [...], name: 'video' });
});
```

- **Cancelling.** On the requester's object `close()` cancels. On the responder's, `close()` ends it gracefully and `close(code)` cancels with a code (e.g. `NAMESPACE_TOO_LARGE`). `'cancel'` means the other side cancelled; `'close'` always comes last. A FIN from the requester is not a cancellation. When a namespace subscription ends, every active namespace gets `'done'`.
- **PREFIX_OVERLAP.** Within a session, two SUBSCRIBE_NAMESPACEs (or two SUBSCRIBE_TRACKSs) may not overlap. Ours fail before sending; the peer's are refused.
- **SUBSCRIBE_TRACKS.** Its options become every resulting subscription's initial parameters: they are written into each PUBLISH, and range filters and fill are applied by the publisher. `TRACK_PROPERTY_FILTER` picks the tracks, `includeProperties: false` leaves their properties out, and a track the subscriber itself published is never offered back. A PUBLISH carries no reference to the SUBSCRIBE_TRACKS, so the session routes it by namespace to the one watch whose prefix covers it; other PUBLISHes go to `on('publish')`. Cancelling the request leaves the subscriptions it made.
- **The session keeps no namespace table.** Which session announced what, and where to send a SUBSCRIBE, is a relay's job.
- **`.session`.** Requests under the `.session` namespace belong to the implementation (§ Session-Level Tracks and Namespaces). They are refused with `DOES_NOT_EXIST` before reaching the application, and the application cannot publish or announce under it.

### Parameters

**Authorization tokens.** Every request and update takes `auth`: a `{ type, value }`, a registered token, or a list of them. The receiving side always gets whole tokens in `req.auth`, and validating them is up to the application (`reject(REQUEST_ERROR.UNAUTHORIZED)` or `EXPIRED_AUTH_TOKEN`).

```js
var s = new MoqtSession({ role: 'client', auth: [setupToken], maxAuthTokenCacheSize: 4096 });
var t = s.registerToken({ type: 1, value: jwt });
s.subscribe({ namespace: ns, name: 'video', auth: t }, cb);   // REGISTER, later USE_ALIAS
t.delete();                                                   // DELETE, with a later message
s.on('ready', function (info) { info.auth; });                // the peer's SETUP tokens
```

The session chooses how each token travels, by the draft's rules. A token goes by alias only when the peer's `MAX_AUTH_TOKEN_CACHE_SIZE` has room. On another stream, the alias is used only after the REGISTER was answered. DELETE waits until no message using the alias awaits its answer. A SETUP registration that did not fit is purged. Receiving, it enforces the cache limit (`AUTH_TOKEN_CACHE_OVERFLOW`) and duplicate aliases (`DUPLICATE_AUTH_TOKEN_ALIAS`). A request with an unknown alias, or the same token twice, is refused with `MALFORMED_AUTH_TOKEN` before the application sees it, and registrations stick even when a request fails.

**EXPIRES.** Set with `accept({ expires })`, `publish({ expires })` and `track.accept({ expires })`. Read as `expires` / `expiresAt` on tracks, writers and namespace requests. To extend, the subscriber sends an update (with a fresh token); the publisher grants it by setting `u.expires` in its `'update'` handler, and the value goes into the answer. The session never ends anything on its own: the value is advisory.

**New groups.** `subscribe({ newGroup: true })` or `track.requestNewGroup(cb)` asks the original publisher to start a group. A `TrackPublisher` with `onNewGroup` declares `DYNAMIC_GROUPS`, and is called once per burst of requests and only for requests not already met. `LocPublisher` (video) turns that into `'keyframeRequest'`, no sooner than `minGroupMs` into the current group (`new LocPublisher({ kind: 'video', minGroupMs: 500 })`):

```js
pub.on('keyframeRequest', function () { forceKeyframe = true; });   // encoder.encode(frame, { keyFrame: true })
```

**Other parameters:**
- `rendezvousTimeout` (subscribe): read by the publisher as `sub.rendezvousTimeout`. Holding a subscribe until a publisher appears is a relay's job.
- `includeProperties: false` (subscribe, fetch, trackStatus, subscribeTracks): the answer's Track Properties are left empty by the session.
- `maxRequestUpdates` (session option): updates beyond the peer's limit wait in a queue, and a peer that exceeds ours closes the session (`TOO_MANY_REQUEST_UPDATES`).

**Rules.** A parameter a message may not carry, a repeated one (other than tokens and range filters), or a value out of range (`FORWARD`, `GROUP_ORDER`, `INCLUDE_PROPERTIES`, `DYNAMIC_GROUPS`, `DEFAULT_PUBLISHER_GROUP_ORDER`) is a `PROTOCOL_VIOLATION` when received, and an error before sending. Updates and answers are checked against the list for their own request.

## LOC: WebCodecs chunks as MOQT objects

`LocPublisher` takes what a WebCodecs encoder outputs and writes it to every subscriber of the track. `LocSubscriber` turns a track's objects back into input for a decoder. The payload is the chunk's bytes, untouched; the metadata travels as object properties that a relay can read.

```js
// Publisher
var pub = new LocPublisher({ kind: 'video', scalabilityMode: 'L1T3' });   // mode optional
encoder = new VideoEncoder({ output: function (chunk, md) { pub.write(chunk, md); }, error: onError });
session.on('subscribe', function (sub) { pub.accept(sub); });   // properties, Largest Object, fill

// Subscriber
var sub = new LocSubscriber({ kind: 'video', track: track });
sub.on('config', function (c) { decoder.configure({ codec: codecFromCatalog, description: c.description }); });
sub.on('chunk',  function (c) { decoder.decode(new EncodedVideoChunk(c)); });
```

Where the draft allows a choice (it lists TIMESCALE and both configs as "Track, Object"), this is what is sent. A receiver accepts every placement, and an object's value wins over the track's.

| Property | Sent |
|---|---|
| `TIMESTAMP` 0x10 | on every object (WebCodecs µs) |
| `TIMESCALE` 0x08 | once, on the track (1 000 000). Without it the draft reads timestamps as wall-clock time |
| `VIDEO_CONFIG` 0x0D | on every keyframe that has a description, so a late joiner and a resolution change both get it |
| `AUDIO_CONFIG` 0x0F | once, on the track (`pub.ready()` waits for the encoder's first output); on an object only if it changes |
| `AUDIO_LEVEL` 0x0C | when `write(chunk, md, { audioLevel: { level, voice } })` is given (RFC 6464) |
| `VIDEO_FRAME_MARKING` 0x09 | with SVC: TID, I, D, B and TL0PICIDX (RFC 9626) |

Object model: a video keyframe opens a group and object ids count frames from 0; temporal layer *N* rides in subgroup *N*. Every audio chunk is its own group. A writer added mid-stream, or one that refused a write (paused), starts again at the next group.

On the receiving side:

- **Order.** Layers in different subgroups arrive on different streams. `Reorderer` merges them back into (group, object) order. It never waits for an object the publisher said does not exist (Prior Object ID Gap, END_OF_GROUP). It waits up to `maxWait` ms (default 50) for one whose fate is unknown, which is the one policy the draft leaves open. A layer that stops costs one wait per group, not one per frame.
- **Dependencies.** Video starts at a keyframe. Without frame marking, any loss waits for the next keyframe. With marking, a missing base frame shows up as a jump in TL0PICIDX and waits for a keyframe; a missing upper-layer frame drops only the frames that depend on it, until a base frame or a frame marked B. Audio chunks are independent and are never dropped for dependencies.
- **Not in LOC:** the codec string. It comes from the MSF catalog.

## MSF: the catalog

The catalog is a track named `catalog` that tells a subscriber which tracks exist and how to decode them, including the codec string that LOC does not carry ([draft-ietf-moq-msf](https://datatracker.ietf.org/doc/draft-ietf-moq-msf/), editor's copy of 2026-08, catalog version `"draft-01"`). Object 0 of each group is a complete catalog; later objects in that group are delta updates.

```js
// Publisher
var catalog = new CatalogPublisher();                  // { compress: 'track' | 'object', maxDeltas }
session.on('subscribe', function (sub) {
  if (sub.name === 'catalog') return catalog.accept(sub);   // held until the first set()
  if (sub.name === 'video') return video.accept(sub);
});
catalog.set({ tracks: [
  locTrack({ name: 'video', kind: 'video', decoderConfig: dc, config: encoderConfig, renderGroup: 1 }),
  locTrack({ name: 'audio', kind: 'audio', decoderConfig: adc, config: audioConfig, renderGroup: 1 }),
] });
catalog.update([{ op: 'add', tracks: [screenTrack] }]);    // add | remove | clone | update

// Subscriber: fill (complete catalog + deltas so far), then live, at priority 0
subscribeCatalog(session, ['room', 'alice'], function (err, sub) {
  sub.on('catalog', function (catalog, info) { /* subscribe to tracks, configure decoders */ });
});
```

- `locTrack()` builds a track entry from what the encoder already reports (codec, size, sample rate, channels; bitrate and frame rate from the encoder config) and points it at LOC's init data: `VIDEO_CONFIG` on the first object of every group, `AUDIO_CONFIG` as a track property. These are the placements MSF § Initialization properties gives for mutable and fixed init data. `buildCatalog()` adds the matching `initDataList` entries and writes them after `tracks`.
- Parsing is lenient: unknown fields pass through, and MUST-level problems become `'warning'` events, so one sloppy field does not cost a subscriber the whole catalog. Building is strict. An unknown `version` is never parsed.
- `CatalogPublisher` and `LocPublisher` are both `TrackPublisher`s (one track, many subscribers, fills from a cache, group IDs from the wall clock). Future JSON tracks (timelines, events, logs, metrics) are built the same way.
- GZIP (`MSF_COMPRESSION`, which every implementation must read) uses `CompressionStream` / `DecompressionStream`, available in browsers and in Node 18+. That is the only Promise in the library; callers get callbacks, and objects are processed strictly in order.

### Where the drafts are unclear, and what we did

| Issue | Choice |
|---|---|
| MSF § Media transmission: "each MOQT Object MUST be mapped to a new MOQT Stream" contradicts LOC's examples and MOQT's subgroup model | One stream per group (per temporal layer with SVC), as LOC and MOQT describe. It is decided in one place, `LocPublisher._subgroupFor()`. Receivers handle every mapping |
| `update` names its target with `parentName` in the text but with `name` in the example | Both accepted; we send `parentName` |
| Catalog `version`: the published draft-01 examples used `"1"` | `"draft-01"` sent; both understood |
| `isLive` is required, but several examples omit it on non-media tracks | A warning when parsing |
| How a namespace tuple is written as a catalog string is not defined | Tracks normally omit it (inheriting the catalog's). For matching, the catalog's namespace uses MOQT's recommended rendering (`renderNamespace`) unless the application gives its own |
| The SCTE-35 example in the draft is not valid JSON | — |
| SUBSCRIBE_TRACKS: the text allows every SUBSCRIBE parameter and describes joining with `LOCATION_FILTER` and `FILL_PARAMETERS`, but the message's list leaves both out | Both sent and accepted |
| Objects a subscriber's own Range Filters leave out of a subgroup: § Closing Subgroup Streams lists when to reset, and this is not among them | FIN: the subscriber asked for exactly that. A relay filling a cache should not pass filters upstream |
| A shared Track Alias: which subscription a data stream belongs to, for PUBLISH_DONE's Stream Count, is not said | Each stream counts for every subscription sharing the alias |
| An unknown token alias: "reject the message with UNKNOWN_AUTH_TOKEN_ALIAS", which is defined only as a session error | The request is refused with `MALFORMED_AUTH_TOKEN`; the session goes on |
| TRACK_STATUS_OK: the text says it carries what SUBSCRIBE_OK would (EXPIRES too); the list says LARGEST_OBJECT only | We send LARGEST_OBJECT; we accept EXPIRES |
| A known parameter in a message whose list does not include it: no rule given | `PROTOCOL_VIOLATION`, like an unknown one |
| Which parameters may repeat: an open TODO in the draft's IANA section | AUTHORIZATION_TOKEN and the Range Filters (their definitions allow it) |
| Malformed condition 7 ("delivered by both subgroup and datagram") reads as per track, but § Objects lets one track mix both | Read per object: the same object both ways is malformed, a track that mixes is not |
| A FETCH's End of Track compared with what a later request says | Not compared: each FETCH answers for itself |
| Whether a status object (END_OF_GROUP / END_OF_TRACK) is the Largest Object | It is not; only objects that exist count |
| A Mandatory Track Property sent before the peer's SETUP arrived | Treated as not understood; requests that depend on it wait (`changesControl`) |
| A Redirect with an empty Track Namespace and Track Name: the changelog says this was resolved (#1824), the text does not say how | The target of the original request (only the URI changes); `err.redirect` always holds the full target. A namespace with an empty name is an empty name |
| userinfo in a `moqt://` URI (`moqt://user:pw@host`): allowed by RFC 3986's syntax, which the draft follows | Refused: the URI becomes an https one, where RFC 9110 forbids it, and the authority travels in the AUTHORITY option |
| How long the timeouts are (`CONTROL_MESSAGE_TIMEOUT`, `DATA_STREAM_TIMEOUT`, the timer after PUBLISH_DONE): only codes and a lower bound are given | 10 s for an answer; the data stream timers off by default; at least 2 s after PUBLISH_DONE (see Timers) |
| An open subgroup stream with no new object: STOP_SENDING or end the subscription (MAY) | STOP_SENDING on that stream, when `idleSubgroupTimeout` is set |
| How large the resource limits are (§ Resource Exhaustion gives none) | See Resource limits: the memory guards are on by default, the request limit is the application's |
| What to do with an incoming object too large to hold: no maximum object size is defined | STOP_SENDING with `EXCESSIVE_LOAD` on that stream: "the endpoint is overloaded" |
| REQUEST_OK's Track Properties must be empty in PUBLISH_OK, REQUEST_UPDATE_OK, SUBSCRIBE_NAMESPACE_OK and PUBLISH_NAMESPACE_OK; SUBSCRIBE_TRACKS_OK is not in that list | Sent empty everywhere but TRACK_STATUS_OK; received, SUBSCRIBE_TRACKS_OK is not checked (the other four close the session) |
| Closing an established namespace subscription with NAMESPACE_TOO_LARGE / CONFLICTING_FILTERS (§ Relay Resource Protection) — a stream reset, whose table lists neither | Those two codes are kept on namespace request streams; everything else there reads as a stream code |
| Rule 4 (a fill object before a subscription object of the same group) under a descending order: the fill is one stream holding many groups | The fill ranks below the live groups then; only the group both carry is off |
| What the GOAWAY timer waits for: "open requests" in § GOAWAY, "open subscriptions or fetches" in § Graceful Session Migration | Every request still open, in both directions |
| A GOAWAY on a TRACK_STATUS stream: nothing to migrate | Taken silently |
| REDIRECT in answer to a REQUEST_UPDATE: not in the list of requests it answers | `PROTOCOL_VIOLATION` |
| A SUBSCRIBE_NAMESPACE prefix update: what happens to namespaces already announced is not said, and those outside a narrower prefix cannot be named in a NAMESPACE_DONE | What still matches stays; the rest ends on both sides with no message (our subscriber reports it as `'done'`) |

Interop notes (moq-dev/moq, tested against its JS server in `tests/interop/`):
- It encodes `LOCATION_FILTER` in the draft-20 form under `moqt-22`, so a fill that carries a filter (`fill: 1`) is refused by its server; `fill: {}` works.
- Its subscriber accepts only subgroup 0.
- Its JS server answers FETCH, TRACK_STATUS and SUBSCRIBE_TRACKS with `NOT_SUPPORTED`; our requests are well-formed and the session continues. Its Rust server supports FETCH, and will be tested once a native QUIC binding exists.

quico (`tests/interop/quico.test.js`, with `QUICO=/path/to/quico`): a quico server with `QuicoWebTransportBinding` and a quico client with `WebTransportBinding`, over real UDP. The test covers:
- SETUP with WT-Protocol;
- objects by stream and by datagram, in both directions;
- an object aborted midway, whose subgroup header still arrives before the reset (RESET_STREAM_AT);
- a subscriber that cancels;
- a burst that holds the session back and still arrives whole;
- SUBGROUP_DELIVERY_TIMEOUT through a relay with 50 ms each way: with 20% loss the subgroup is reset after its FIN; without loss it commits in time and arrives whole;
- the session closed from either side, with its code.
- PUBLISH_NAMESPACE and SUBSCRIBE_NAMESPACE work in both directions.
- Its fetch stream always says Publisher Priority 0, whatever the track's priority. Where the same object also arrives live with another priority, our subscriber treats the track as malformed, as § Caching Relays requires; the interop test gives the moq-dev track priority 255 (0 on the wire) so both copies agree.
- It offers no token cache (`MAX_AUTH_TOKEN_CACHE_SIZE` 0), so tokens go to it by value. Every message it sent in these tests was within the draft's parameter lists.

## In the browser: one file

```sh
npm run build:browser      # node build-browser.js
```

It writes `dist/moqt.js`, a classic script that sets `window.moqt` (`globalThis.moqt`, so it also works in a service worker), `dist/moqt.mjs`, an ES module with the same exports as `index.js`, and `dist/moqt.cjs`, the same bundle for CommonJS. `require('moq-transport')` gets `dist/moqt.cjs` on any Node version, through the `require` condition in `package.json`, while `import` still gets the sources. The build has no bundler dependency. It runs each source module in its own scope and checks that the sources use only the import and export forms it knows. Nothing from media-processing goes into the bundle, because the browser has its own WebCodecs. The whole test suite also passes when run against `dist/moqt.mjs`.

## Demo: media through MOQT, in the browser

`demo/` streams video between a browser and a Node server over WebTransport. The server uses [quico](https://github.com/colocohen/quico) for QUIC and WebTransport, and [media-processing](https://github.com/colocohen/media-processing) for encoding.

`demo/package.json` takes quico and media-processing from sibling folders (`file:../../quico`, `file:../../media-processing`). npm links those folders rather than copying them, so changes there show up at once.

```sh
cd demo && npm install
node server.js             # then open http://localhost:8080 in Chrome or Edge
```

Every track exists in the three Delivery Modes, side by side on the page: `subgroup` (every frame on its group's stream), `deltas` (keyframes on streams, the other frames as datagrams, as WebRTC would), and `datagram` (every frame as a datagram). A frame too large for a datagram on that transport goes on a stream (`datagram: 'fit'`).

| Track | Path |
|---|---|
| `demo/clock-<mode>` | A test pattern with the time on it, encoded once on the server (VP8, 320×180) and published in each mode. The page shows its latency, using the server's wall clock carried in the LOC timestamp. |
| `demo/camera-<mode>` | The browser's camera, encoded once in the browser and offered to the server with PUBLISH, in each mode. |
| `demo/echo-<mode>` | The camera again, back to the same browser in the same mode. The server unpacks each object with `LocSubscriber` and packs it again with `LocPublisher`. The page shows the round-trip time. |

Each tile counts objects by the way they came (stream, datagram, fill), gaps, and frames dropped and why. On the page:
- **Loss slider.** The server drops that share of datagrams, both ways. Streams cannot show loss, since QUIC repairs them.
- **NEW_GROUP_REQUEST.** On by default for the echo. When a frame is lost, the tile asks for a new group instead of waiting for the next keyframe. The server cannot make a keyframe, so it passes the request upstream to `camera-<mode>`, and the browser's encoder makes one. The server also asks on its own when a camera frame is lost on the way in. It is off by default for the clock, because in Node a keyframe on request restarts FFmpeg.
- **↻ button.** Subscribes again, with or without fill.

Pieces:
- `server.js`: the page, the bundle, the quico server, and one `MoqtSession` per browser. At every start it creates a self-signed ECDSA certificate valid for 10 days, using `node:crypto` only. Browsers accept such a certificate for WebTransport only through `serverCertificateHashes`, so its hash is placed in the page.
- The server uses `QuicoWebTransportBinding`. Its loss slider hands the binding a `req` / `res` with a share of the datagrams dropped. Everything else is quico's own behaviour.

The page connects to `127.0.0.1` rather than `localhost`. A browser may try `::1` first, and QUIC has no fallback to IPv4 the way TCP does.

## License

Apache-2.0
