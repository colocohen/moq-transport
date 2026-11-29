# moq-transport

Media over QUIC Transport (**MOQT**) for browsers and Node.js.
It tracks [draft-ietf-moq-transport-23](https://datatracker.ietf.org/doc/draft-ietf-moq-transport/) and negotiates with ALPN `moqt-23`.

- **No dependencies.** Ships as ESM and runs the same in the browser and in Node.
- **Sans-IO.** The library never opens a socket. You feed it bytes and it hands bytes back, so it can run over WebTransport, native QUIC, or any carrier you provide.
- **Callbacks and events, no Promises.**

```
npm install moq-transport
```

> Status: early. Implemented: the wire layer; the session (SUBSCRIBE with fill, PUBLISH, REQUEST_UPDATE, FETCH, TRACK_STATUS, PUBLISH_NAMESPACE, SUBSCRIBE_NAMESPACE, SUBSCRIBE_TRACKS, range filters, subgroup and fetch streams, datagrams); LOC packaging ([draft-ietf-moq-loc-05](https://datatracker.ietf.org/doc/draft-ietf-moq-loc/)); the MSF catalog ([draft-ietf-moq-msf-02](https://datatracker.ietf.org/doc/draft-ietf-moq-msf/)). Every message parameter of the draft, with its rules. Not yet: a relay.

Files: `wire.js` (bytes), `session.js` (the protocol), `publisher.js` (`TrackPublisher`, `TrackCache`), `reorder.js`, `loc.js`, `msf.js` (catalog and its gzip), `bindings/`.

## Wire layer

Every MOQT structure comes as a pure pair of functions:

```js
var bytes = buildX(obj);             // → Uint8Array
var res   = parseX(bytes, offset);   // → { value, bytesRead } | null
```

- `null` means *not enough bytes yet*. This is normal on a stream: keep the buffer and wait for more data.
- A complete but invalid structure throws `MoqtWireError`. Its `.code` is the session error the draft requires: draft-23 has a specific one for each kind of fault — `INVALID_STREAM_HEADER`, `MALFORMED_OBJECT`, `INVALID_OBJECT_STATUS`, `MALFORMED_MESSAGE`, `INVALID_TRACK_NAMESPACE`, `UNEXPECTED_MESSAGE`, `INVALID_PARAMETER`, `MALFORMED_KEY_VALUE`, `DELTA_ENCODING_OVERFLOW`, `FIELD_LENGTH_EXCEEDED` … — and keeps `PROTOCOL_VIOLATION` for an empty Track Name and a few others.
- A control message's Length is a varint (vi64). `parseMessage(bytes, offset, maxLength)` refuses one longer than `maxLength` (our MAX_CONTROL_MESSAGE_SIZE, default 65535) with `FIELD_LENGTH_EXCEEDED` as soon as the Length is in; `buildMessage(m, maxLength)` refuses to build one over the peer's.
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
    { type: PARAM.PAUSED, value: 0 },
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
  - answers the CONNECT: 200, with `WT-Protocol: "moqt-23"` when the client offered it, or 400 when the client offered only other versions;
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
  // track.update({ paused: true }, cb);   track.close();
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

**The peer's SETUP.** `on('setup', function (info, answer) { … })` sees it first — `info.path`, `info.authority`, `info.auth`, `info.implementation`, `info.options` — and may answer later (a lookup); until then nothing from the peer is processed. `answer()` goes on to `'ready'`; `answer(code, reason)` closes the session, e.g. `SESSION_ERROR.INVALID_PATH` for a path not served here (§ PATH, § AUTHORITY). With no listener the session goes on at once. Before the hook, the session checks what the draft fixes: PATH and AUTHORITY never from a server nor over WebTransport (`INVALID_PATH` / `INVALID_AUTHORITY`), and following RFC 3986 (`MALFORMED_PATH` / `MALFORMED_AUTHORITY`). An AUTHORITY that is valid RFC 3986 but that we do not take — userinfo, port 0 or above 65535 — is `INVALID_AUTHORITY`.

**Transport and URI.** The binding tells the session what it runs on: `session.useTransport('webtransport' | 'quic')` (the WebTransport binding does it itself), or the `transport` option. A client given `uri: 'moqt://…'` sends AUTHORITY and PATH from it over native QUIC — the draft requires both there, PATH even when empty (path-abempty) — and never over WebTransport, where the URI went in the CONNECT request; `session.uri` keeps it.

**Reserved namespaces.** A request under `.session` (the implementation's; none defined here) or under `.` (reserved for nothing, § Reserved Namespaces) is refused with `DOES_NOT_EXIST` before the application sees it — a prefix update to either too, which, as any failed update of a namespace request, ends the request. Other names starting with `.` reach the application, for future definitions. The session refuses to publish under either.

**Range Filters before the peer's SETUP.** Its MAX_FILTER_RANGES is unknown until then, and the default is 0 ("MUST NOT send any such filter"): a request with Range Filters made earlier waits for the SETUP, then goes — or fails here with `INVALID_FILTER`, never reaching the wire.

**Track Properties from options.** What `accept()` / `publish()` options declare (delivery timeouts, default priority, group order) replaces an application property of the same type, so what is announced is what the writer does. A DEFAULT_PUBLISHER_PRIORITY or DEFAULT_PUBLISHER_GROUP_ORDER the application gives only as a property is what the writer does too.

**Our update of our PUBLISH refused.** `writer.update(o, cb)` answered with REQUEST_ERROR: `cb(err)`, then the writer ends with PUBLISH_DONE `UPDATE_FAILED` (§ Updating Subscriptions). `track.update({ newGroup })` is refused like `requestNewGroup()` when the track's properties came without DYNAMIC_GROUPS. A pending `update()` callback is always called: with an error when its request ends first.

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

The requester's error carries the same: `err.retryAfter` (ms; `null` = do not retry) and, for `REDIRECT`, `err.redirect = { uri, namespace, name }` (`uri` `null` = this session's server; no `name` for namespace requests). Draft-23 carries the target in a REDIRECT Error Detail; `err.details` has every Error Detail as it came, unknown ones included (they are otherwise ignored, as is a known one with another code). `UNSUPPORTED_EXTENSION` comes with `err.unsupportedProperties`, the types of the Mandatory Track Properties not understood (one UNSUPPORTED_PROPERTY detail each); `reject(code, reason, { unsupportedProperties })` sends them, and the session does so itself when it refuses a track over one. Since Track Names may not be empty, what `redirect` leaves out of a track redirect is filled from the original request. On the wire the Retry Interval is ms + 1, with 0 for "never"; the session converts both ways. Following a redirect, retrying, and spreading retries out (the draft suggests randomizing the interval) are the application's: the session opens no connections.

What the peer would have to close the session over is refused before sending: `REDIRECT` without a target, a redirect with another code, a Connect URI from a client, a Track Name in a namespace request's redirect. Received: a Connect URI at a server is `ROLE_VIOLATION`; a Track Name in a namespace redirect, and a `REDIRECT` answering a REQUEST_UPDATE, `INVALID_FIELD`; an empty Track Name in a track redirect `PROTOCOL_VIOLATION`; `REDIRECT` without its detail `MALFORMED_MESSAGE`. `REQUEST_ERROR.UNAVAILABLE` (0xA) is what a relay without request stream credit answers (§ Request Stream Credit).

### GOAWAY and moving to another session

**The whole session.** `session.goaway(uri, timeoutMs)` tells the peer to move (only a server gives a URI, at most 8,192 bytes). After a GOAWAY from the peer, every new request (subscribe, fetch, trackStatus, publish, the namespace requests) fails at once with `GOING_AWAY` and never reaches the wire. `session.goawaySent` and `session.goawayReceived` (`{ uri, timeout }`, `uri` null = the same server) let the application refuse incoming requests itself (`reject(REQUEST_ERROR.GOING_AWAY)`); the session does not, since a relay may still want the subscriptions moving to it.

- **Timer.** With `timeoutMs` > 0 the sender closes the session when it runs out: `GOAWAY_TIMEOUT` if requests are still open, else `NO_ERROR`.
- **`'drained'`.** After a GOAWAY either way, each time no request is left open (`session.openRequests()`), so the application can close politely before the timer.

**One request.** "Only the receiver of a request can send GOAWAY on its request stream" (draft-23): `goaway(uri, timeoutMs)` is on the responder's objects — a TrackWriter answering a SUBSCRIBE, a Track the peer PUBLISHed, a FetchRequest, a namespace request from the peer — and throws on the requester's; the requester's object hears `'goaway'`. Only that request moves. A GOAWAY from a request's sender closes the session (`PROTOCOL_VIOLATION`); a second one on a stream is `UNEXPECTED_MESSAGE`, and a URI from a client `ROLE_VIOLATION`. When the timeout runs out the sender resets its stream with `GOING_AWAY`, and the request ends on both sides as if cancelled.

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

More data streams than PUBLISH_DONE's Stream Count close the session (`PROTOCOL_VIOLATION`, the draft's MAY), except for a shared alias, where the draft does not say which subscription a stream counts for, and for the "unknown" count (2^64 − 1). The check runs while the subscription's state is kept (until its streams are in, or the timer above runs out); a stream for its alias after that — Stream Count 0 included — is stopped quietly, as for any retired alias.

### Resource limits

QUIC's stream limits and flow control are the first line (§ Resource Exhaustion). On top, what the draft asks for, with the values left to the implementation. Session options (0 = none):

| Option | Default | When it is reached |
|---|---|---|
| `maxPeerRequests` | 10 000 | Requests the peer holds open here (§ 15.1 SHOULD; a counter, not a scan). One more is refused with `EXCESSIVE_LOAD` (with `maxPeerRequestsRetryAfter`) before the application sees it. 0 = no limit |
| `unknownAliasTimeout` | 2 000 ms | Data for a Track Alias no subscription has claimed is held "briefly" (§ Unknown Track Alias); then dropped, its streams stopped |
| `unknownAliasBytes` | 4 MB | All held data together; above it the oldest held objects go. Each held object counts 128 bytes plus its payload and properties (16 more per property), so empty objects are bounded too; payloads are copied, so a held object never pins the buffer it arrived in. Aliases held at once: 16 plus the subscriptions waiting for their answer plus the PUBLISHes we hold, so a burst of new subscriptions whose data overtakes the answers loses nothing |
| `maxObjectSize` | 64 MB | An incoming object announcing more — or more than that waiting on a stream not readable yet (a fill before SUBSCRIBE_OK, anything before the peer's SETUP), or a stream or object header still not complete after that many bytes (an endless Properties block) — costs its stream: STOP_SENDING, `EXCESSIVE_LOAD`. The subscription goes on |
| `maxBufferedBytes` | 64 MB | Bytes queued for sending on data streams. Above it the lowest-priority streams with queued data are reset (`EXCESSIVE_LOAD`) until it fits, as § Resource Exhaustion requires; a subgroup so reset is not reopened |

Per subscription, `accept({ maxBufferedBytes })` (or `publish()`): a subscriber whose own queue grows past it ends with PUBLISH_DONE `TOO_FAR_BEHIND`, and what was queued for it never goes. Rate limiting by time (requests per second) is relay policy and belongs there.

What the session remembers for its whole life is bounded too: the Request IDs seen (for the duplicate check, which draft-23 lets be partial: "Receivers are not required to detect every duplicate") and the retired Track Aliases keep the newest 512 each.

### How subgroup streams end

A FIN tells the subscriber it has every object of the subgroup, so the writer uses one only when that is true (§ Closing Subgroup Streams).

- **Reset instead of FIN.** Pausing resets the open subgroup streams. So does an update that moves the range past them, and so does `close()` with any status other than `TRACK_ENDED` — with the stream code matching the PUBLISH_DONE status where one exists (`GOING_AWAY`, `TOO_FAR_BEHIND`, `EXPIRED_AUTH_TOKEN`, `EXCESSIVE_LOAD`, `MALFORMED_TRACK`, `INTERNAL_ERROR`), else `CANCELLED`.
- **One stream per subgroup.** A subgroup never spans two streams. Once its stream has ended for any reason, writes to it return `false` (a `TrackPublisher` then continues that subscriber at the next group — unless the refused subgroup is above 0: see Layers).
- **Ending groups.** By default, writing a newer group ends the older ones with a FIN — also while the subscriber is paused. `endGroupsOnNewer` (the default) is the application's word that an older group is complete once a newer one starts; a later write to the older group returns `false`. `accept({ endGroupsOnNewer: false })` keeps several groups open until `endGroup(g)` or `close()`.
- **FIRST_OBJECT.** A stream carries FIRST_OBJECT only when it starts with the first object ever published in its subgroup. `TrackPublisher` marks those objects (`obj.first`, whatever their Object ID, `'fit'` ones that went on a stream included); otherwise only object 0 of a group counts. Receivers see it as `obj.first`.
- **A subgroup's delivery timeout overrides** (OBJECT_DELIVERY_TIMEOUT / SUBGROUP_DELIVERY_TIMEOUT as object properties) come from its first object only ("ignored on any other object"). A writer joining mid-subgroup gets them from `TrackPublisher` as `obj.subgroupFirstProperties`.

### Delivery Mode, and objects in parts

**Delivery Mode is the object's** (§ Objects): `write({ …, datagram: true })` sends that object as a datagram, `datagram: false` on a stream; `accept({ delivery })` is only the default for objects that do not say. A track may mix both, even within a group. `TrackPublisher({ delivery })` gives every object one mode for all subscribers (and its cache keeps it, so fills match); `LocPublisher({ delivery: 'deltas' })` sends keyframes on streams and the other frames as datagrams, and `'datagram'` everything. A datagram is one packet: the binding tells `session.setMaxDatagramSize(n)` (WebTransport's `maxDatagramSize`), and a datagram larger than that is dropped ("MUST NOT … send it on a stream instead"), counted in `writer.droppedDatagrams`; `write()` returns true. `datagram: 'fit'` is the original publisher's choice: "The Original Publisher establishes an Object's Delivery Mode by how it first transmits", so `TrackPublisher` decides it once per object — a datagram when the whole OBJECT_DATAGRAM, with the largest header any subscription could give it (an 8-byte alias), fits in `fitDatagramSize` (option, default 1100 bytes, the safe QUIC minimum), the subgroup's stream otherwise — and every subscriber and the cache get that answer. A subscriber whose transport cannot carry such a datagram does not get it (dropped, counted). A `TrackWriter` used directly decides `'fit'` by its own transport (1100 bytes when the binding has not said). `LocPublisher` uses `'fit'`; `maxDatagramPayload` can lower the bar further. A datagram's Publisher Priority is left out when it equals the track's (the `priority` option, or a DEFAULT_PUBLISHER_PRIORITY Track Property).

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

### Layers: less for one subscriber

A track in layers (temporal SVC: each layer built on the ones below) can go whole to some subscribers and only its lower layers to others — a subscriber whose path cannot carry it all keeps the base, and nothing is re-encoded.

```js
tp.publish({ payload, properties, layer: tid });   // layer: this object's (not sent)
tp.limitLayers(writer, 0);                         // this subscriber: layer 0 only, from the next object
tp.limitLayers(writer, null);                      // all again
tp.addWriter(writer, { maxLayer: 0 });             // or from the start
```

- **An object's layer** is `obj.layer`, else its subgroup. `LocPublisher` sets `obj.layer` and, per MSF-02 §4.1.1, puts every layer in Subgroup 0 (`streamMapping: 'object'` puts each object in its own subgroup), so the subgroup tells the layer only for senders that map layers to subgroups. `layer` is not on the wire: the receiver learns it from the payload's own marking (LOC frame marking, RFC 9626), and `LocSubscriber` already passes over a missing upper-layer frame without waiting for a keyframe.
- **One subgroup or one per layer.** In one subgroup the layers keep their order on the way (one stream), and a subscriber limited to the base simply does not get the others. In a subgroup each, the streams may overtake each other: a frame above the base can arrive before its base, or before its group's keyframe, so the receiver has to wait or pass it over. Measured on a simulated mesh of lossy, jittery links (forwarders passing a live stream on), a subgroup per layer stalled the picture about twice as long as one subgroup with the layers skipped per subscriber. On real QUIC, where a sender can give the base stream priority, that may differ.
- **A refused higher subgroup** (its stream timed out or was stopped) leaves out only that subgroup and those above it, for the rest of the group; the base goes on. A refused write in subgroup 0 moves the subscriber to the next group, as before.
- Skipping objects is the publisher's to do (§ Objects); a relay passing objects on (`relay: true`) can limit its own subscribers the same way.

### Object statuses, gaps, and what the subscriber hears

- **Statuses.** An object is normal (0), `END_OF_GROUP` (3) or `END_OF_TRACK` (4); anything else is `INVALID_OBJECT_STATUS`, and is never built. After `END_OF_GROUP` the writer sends nothing more of that group; after `END_OF_TRACK`, nothing at all. Neither counts toward Largest Object. An object after either status on the same stream closes the session.
- **Skipped IDs, and passing objects on.** A `TrackPublisher` adds Prior Object ID Gap and Prior Group ID Gap where its IDs skip (§ Objects): what it skipped does not exist. `new TrackPublisher({ relay: true })` is for objects that are someone else's — a relay or a forwarder: an ID skipped there may have been lost on the way, so nothing is added, and the gaps the original publisher declared ride in `obj.properties` as they came. Give the IDs as they came, `startGroup(groupId)` and `obj.objectId`; its first group ID defaults to 0, not the wall clock.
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

A Track Property in 0x4000–0x7FFF must be understood — except the grease values there (0x7f·N+0x9D), which draft-23 says are not Mandatory. One we do not know: an incoming PUBLISH is refused, a SUBSCRIBE_OK or FETCH_OK is cancelled, both with `UNSUPPORTED_EXTENSION`, and a TRACK_STATUS_OK is not processed (its callback gets that error). A TRACK_STATUS, FETCH or SUBSCRIBE we would answer with one the peer does not support is refused with `UNSUPPORTED_EXTENSION` instead. Sending, the session refuses to put one in front of a peer that did not negotiate it (`accept()` and `publish()` throw, `SubscribeTracksRequest.publish()` returns `null`). Before the peer's SETUP arrives nothing counts as negotiated. One as an Object Property is a malformed track.

### Malformed tracks

The session checks every object it receives against the rules of § Malformed Tracks and § Caching Relays: a subgroup with two Publisher Priorities, an object after a subgroup's final object or after the end of a group or track, two FINs with different finals, a status below an object already received, the same object again with another payload, Immutable Properties, delivery mode, subgroup or priority, gap properties that contradict what arrived, nested or repeated 0xB; and, new in draft-23, a Mandatory property with Immutable Properties (as an object property: 0xB on the object itself; as a Track Property: anything nested in 0xB), and an object at a Location an earlier Object Status, End of Group/Track, or a range marked nonexistent (in a fetch too) said does not exist (condition 10). The subscription then ends with `MALFORMED_TRACK`: the track hears `'error'` (`err.code === PUBLISH_DONE.MALFORMED_TRACK`, the reason in `err.message`) and closes; a FETCH's callback gets the error. Every other subscription and fetch of that track in the session is cancelled the same way (§ Malformed Tracks: "any corresponding subscriptions or fetches"). Objects held before SUBSCRIBE_OK (unknown alias) go through every check when they are delivered, in the order they came. A PUBLISH whose Track Properties are malformed is refused with `INTERNAL_ERROR`. The writers (`TrackWriter`, `FetchWriter`) refuse to send an object whose own properties would be malformed.

State is kept per track for the newest `malformedWindow` groups (session option, default 16; at most that many plus one, also for a descending fetch or late datagrams of old groups), and per group for the 4096 objects seen last (with the group's largest Object ID); a conflict with anything older goes unnoticed. Payloads are compared by a 32-bit-word hash.

Several subscriptions to one track may share a Track Alias (§ Track Alias). The session then sorts each object by every subscription's own filters and delivers it once per subscription. An alias the publisher reuses after an earlier subscription ended works again, even when its data overtakes the SUBSCRIBE_OK.

### Priorities and flow control

- **Send order.** Every stream the session opens comes with a `sendOrder` number in `stream_open(sid, kind, sendOrder)`; higher is sent first. It encodes the draft's scheduling rules: control, then requests, then data by subscriber priority, publisher priority, group order (groups ranked by Group ID, 65536 open at once) and subgroup (2^18 distinct IDs). When a subscriber changes its priority, `stream_priority(sid, sendOrder)` re-ranks the open streams. The WebTransport binding passes it straight to `createUnidirectionalStream({ sendOrder })`.
- **Request streams** rank above every data stream, by subscriber priority among themselves — including those the peer opened (our answers on them), and both ends follow a priority update.
- **The fill** (§ Scheduling Algorithm, rules 3–4): with the subscription's group order, ascending, it goes above every group of the subscription; with another order, or descending, below. It follows a priority update unless FILL_PARAMETERS gave it its own. A publisher with no cache marks a fill's range Gone (draft-23 dropped the `UNKNOWN_OBJECT_STATUS` reset).
- **Backpressure.** The binding reports `receiveStreamBlocked(sid)` and `receiveStreamWritable(sid)`. While a data stream is blocked, objects wait inside the session rather than in the transport. `writer.bufferedAmount` counts the queued bytes, and `'drain'` fires when the queue empties.
- **Delivery timeouts.** Set `objectDeliveryTimeout` and/or `subgroupDeliveryTimeout` (in ms) on `accept()`, `publish()`, `subscribe()` or `update()`. When both the publisher and the subscriber set a value, the smaller one is used. Queued objects that expire are dropped by resetting the stream with `DELIVERY_TIMEOUT`, and that subgroup is not reopened; a timer per blocked stream does it even while nothing moves. For live media this is how stale groups get skipped. A subgroup may override the track's values (see below).

- **RESET_STREAM_AT.** `stream_reset(sid, code, reliableSize)`: for a data stream, the bytes of its header already handed to the binding (§ Closing Subgroup Streams: the reliable size "SHOULD include the stream header", so the receiver knows the subscription and counts the stream for PUBLISH_DONE); 0 otherwise. A binding with RESET_STREAM_AT (draft-ietf-quic-reliable-stream-reset, in the RFC Editor queue) uses it: the quico binding does; the WebTransport binding cannot ask the browser for it and sends a plain reset. Receiving needs nothing: bytes before a reset are read as usual.
- **Padding.** Padding streams and datagrams received are discarded, as required. Sending them (a MAY, for probing bandwidth) is not implemented: a subscription at priority 255 does the same job.

Stream ids belong to the session in both directions. The binding maps them to its own streams, so the session doesn't depend on how any particular transport numbers streams.

### Joining mid-group: fill

A subscription normally gets what is published from now on. With `fill` it also gets what is already there, on a separate fetch stream (§ Fill Semantics; this replaces the "Joining FETCH" of earlier drafts).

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

`'fill'(err)` ends the fill: `null` when it is complete, or an error carrying the reset code when the publisher gave up, in which case what did not arrive was first reported as `unknown`. Range kinds are `nonexistent`, `unknown`, `timedout` and `gone` (draft-23's Gone: the original publisher cannot deliver it and does not know whether it exists). The same holds for a FETCH whose data stream is reset (`'error'`, then `'close'`). On the publishing side:
- An empty fill range opens no stream.
- A `TrackPublisher` without a cache marks the whole fill range Gone (a relay: Unknown) and closes the stream.
- Closing a subscription resets a fill that is still being written, rather than calling it complete. `FetchWriter` (write objects as they become available, `markRange()`, `markEndOfGroup()`, `markEndOfTrack()`, `close()`) is the same class a FETCH response uses, and `TrackCache` is what a relay will serve from.

A fill can also be asked for later, on an existing subscription: `track.update({ fill: 1 }, cb)`. And a publisher can offer one with its PUBLISH (draft-23): `session.publish({ …, fill: {} })` puts FILL_PARAMETERS in it, and `writer.openFill()` serves the fill on a stream named by the PUBLISH's Request ID; the subscriber reads it like any fill. A paused subscription opens no fill stream. On the publisher the writer emits `'update'(u)` with `u.fill` and `u.openFill()`; `TrackPublisher` answers it from its cache by itself.

`LocPublisher` keeps the current GOP in a cache by default, so with `pub.accept(sub)` a viewer who subscribes with `fill: 1` gets a picture at once instead of waiting for the next keyframe.

### FETCH: past objects, without subscribing

```js
// Subscriber
var f = session.fetch({ namespace: ns, name: 'video',
                        filter: { filterType: LOCATION_FILTER.START_END_GROUP, startGroup: 10, startObject: 0, endGroupDelta: 2 },
                        groupOrder: GROUP_ORDER.DESCENDING },   // optional (default Ascending); priority, timeout, rangeFilters
  function (err, fetch) { /* FETCH_OK: fetch.largest, fetch.end, fetch.properties, fetch.expires */ });
f.on('object', function (obj) {});
f.on('range',  function (r) { /* objects the publisher says it will not send, and why */ });
f.on('end',    function () { /* everything delivered; fetch.endOfTrack if the stream said End of Track */ });
// f.update({ priority: 10 }, cb);  f.close();     // close = cancel

// Publisher
session.on('fetch', function (fr) {      // fr.filter, fr.groupOrder, fr.rangeFilters …
  // fr.accept({ largest, properties, expires }) → FETCH_OK, then fr.write() / markRange() /
  //   markEndOfGroup() / markEndOfTrack() / close()
  // or fr.write() first and fr.ok({ largest }) once it knows whether Largest Object is in the range
  // fr.reject(code, reason) (default INVALID_RANGE)
  publisher.fetch(fr);                    // a TrackPublisher serves it from its TrackCache
});
```

Draft-23 answers a FETCH with a REQUEST_OK (FETCH_OK), not the old FETCH_OK message (0x18 is gone): no End Location, no End of Track. "If Largest Object is within the requested range, the FETCH response ends at Largest Object and the publisher MUST include the LARGEST_OBJECT parameter"; otherwise it ends at the requested End Location. `fetch.end` is whichever applies (object `Infinity` = to the end of that group). FETCH_OK carries the Track Properties. End of Track now travels on the data stream (0x81, after the track's last object), and End of Group (0x80) after a group's last object when the group is known complete; `TrackCache` writes both. A relative Location filter (Relative Start 0x01, Next Object 0x05) is refused with `INVALID_RANGE` — by `session.fetch()` before sending, and by the session receiving one. Without `groupOrder` a FETCH is Ascending (§ GROUP_ORDER: the receiver "MUST use Ascending"), whatever the track's default, so its objects are read before FETCH_OK. `fr.ok({ priority })` (or a DEFAULT_PUBLISHER_PRIORITY Track Property) is the priority the fetch's objects inherit, so a cached copy matches the live one. A STOP_SENDING on the data stream ends the fetch: both its streams are reset and `fr` hears `'cancel'`.

Objects can arrive before the callback: the draft lets a publisher start sending before FETCH_OK. The data stream is a fetch stream in the order asked for; groups the cache no longer has are marked `GONE` (a relay's cache, `new TrackCache({ relay: true })`: `UNKNOWN` for every Location it does not hold), never silently skipped. `maxBytes` holds within a group too: one that grows past it alone loses its oldest objects (at least one stays), and those are marked the same way. With no `'fetch'` listener the session answers `NOT_SUPPORTED`.

### TRACK_STATUS

```js
session.trackStatus({ namespace: ns, name: 'video' }, function (err, st) { /* st.largest, st.properties */ });
session.on('trackStatus', function (ts) {
  publisher.trackStatus(ts);              // or ts.accept({ largest, properties, expires }) / ts.reject(code)
});
```

Answers what a SUBSCRIBE would, without subscribing. No listener → `NOT_SUPPORTED`.

### Range filters

A subscription, a fill or a fetch can narrow what it receives with the draft's range filters: `SUBGROUP_FILTER`, `OBJECTID_FILTER`, `PRIORITY_FILTER`, `OBJECT_PROPERTY_FILTER` (0x25–0x28). Filters with the same `setId` are AND-ed and different sets are OR-ed; an object is sent when the subscription is not paused and it passes the location filter and the range filters.

```js
session.subscribe({ namespace: ns, name: 'video',
  rangeFilters: [{ type: PARAM.SUBGROUP_FILTER, setId: 0, ranges: [{ start: 0, end: 1 }] }] }, cb);   // base layers only
track.update({ rangeFilters: [...] });             // replaces the filters of those types
track.update({ removeFilters: [PARAM.SUBGROUP_FILTER] });
```

- The publisher's session applies them: `writer.write()` returns `true` for an object that was filtered out (it was handled, not refused), so a `TrackPublisher` keeps going.
- Each side announces `MAX_FILTER_RANGES` in SETUP (session option `maxFilterRanges`, default 64). A request over the peer's limit fails locally; one over ours is refused with `INVALID_FILTER` (on an update, the subscription ends with `UPDATE_FAILED`). The ranges inside FILL_PARAMETERS count too, both ways and for holding a request until the peer's SETUP.
- With filters present, an unmarked gap on a fetch stream may just be filtered out, so it is reported as unknown rather than non-existent.
- `TRACK_PROPERTY_FILTER` (0x29) applies to whole tracks: SUBSCRIBE_TRACKS uses it to pick which tracks a subscriber gets (`SubscribeTracksRequest.publish()` returns `null` for a track that fails it — see Namespaces).

### Namespaces

Three requests let peers find each other's tracks by namespace prefix (§ Publisher and Namespace Discovery). Prefixes match field by field, so `['room1']` covers `['room1', 'alice']` but not `['room10']`; `[]` covers everything.

```js
// PUBLISH_NAMESPACE: "I have tracks under this prefix"
var ann = session.publishNamespace({ namespace: ['room1'] }, function (err, ann) { /* ann.expires */ });
ann.close();                                       // withdraw
session.on('publishNamespace', function (r) { r.accept(); /* r.close(code) revokes */ });

// SUBSCRIBE_NAMESPACE: "tell me what is under this prefix, and what changes"
session.subscribeNamespace({ namespace: ['room1'] }, function (err, w) {
  w.on('namespace', function (ns, params) {});    // full namespaces: ['room1', 'alice']; NAMESPACE's Parameters
  w.on('namespaceUpdate', function (ns, params) {});   // the same NAMESPACE again (its Parameters changed)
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
- **Overlapping prefixes are allowed** (draft-23 dropped `PREFIX_OVERLAP`): two SUBSCRIBE_NAMESPACEs, or two SUBSCRIBE_TRACKSs, may cover the same namespaces, and a prefix update may overlap another. A prefix update of a SUBSCRIBE_NAMESPACE implies NAMESPACE_DONE for what no longer matches (`'done'` on our side, dropped on the publisher's); one of a SUBSCRIBE_TRACKS leaves existing subscriptions alone. Duplicate PUBLISH_NAMESPACEs are fine.
- **Refusing an update.** Every namespace request's `'update'` handler may call `u.reject(code, reason)` (default `INTERNAL_ERROR`): the update is answered with REQUEST_ERROR and the request stream closes (§ Updating Namespace Subscriptions). Only inside the handler; later it throws.
- **NAMESPACE Parameters.** Draft-23 gives NAMESPACE a parameter list (none is defined yet; one received is `INVALID_PARAMETER`). A repeated NAMESPACE — the draft resends it when its parameters change — is `'namespaceUpdate'`. NAMESPACE_DONE before its NAMESPACE is `UNEXPECTED_MESSAGE`.
- **SUBSCRIBE_TRACKS.** It takes the explicit list of draft-23 (not `rendezvousTimeout` or `newGroup`, which throw). AUTHORIZATION_TOKEN and TRACK_PROPERTY_FILTER apply to the request itself; the other options become every resulting subscription's initial parameters: PAUSED, priority, group order, Location filter, delivery timeouts and FILL_PARAMETERS are written into each PUBLISH; range filters and `includeProperties`, which a PUBLISH cannot carry, are applied by the publisher. `TRACK_PROPERTY_FILTER` picks the tracks, and a track the subscriber itself published is never offered back. Each PUBLISH carries SUBSCRIBE_TRACKS_ID, the request's ID: the session routes it to that watch (`track.subscribeTracksId`); a track under two overlapping SUBSCRIBE_TRACKS gets a PUBLISH for each. One naming no SUBSCRIBE_TRACKS of ours closes the session (`INVALID_FIELD`); one for a watch already closed, or without the parameter, goes to `on('publish')`. `SubscribeTracksRequest.publish()` throws for a track already PUBLISHed for that request. Cancelling the request leaves the subscriptions it made.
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

**PAUSED.** Draft-23 replaced FORWARD (0x10) with PAUSED (0x11, 1 = paused, default 0). Every option that took `forward` takes `paused` too (`paused: true` = `forward: false`; both contradicting throws); writers and tracks have `paused` and `forward`, and `writer.notify({ paused })` sends it in PUBLISH_STATE_NOTIFY — after `accept()` only (SUBSCRIBE_OK comes first; before, it throws), and it pauses or resumes the writer itself, as the subscriber's PAUSED would. After the writer closed it does nothing. A PUBLISH_STATE_NOTIFY reaching the publisher is `ROLE_VIOLATION`.

**MAX_CONTROL_MESSAGE_SIZE.** Session option `maxControlMessageSize` (at least 65535, the default): sent in SETUP when larger, and the limit on what we accept (`FIELD_LENGTH_EXCEEDED`). The peer's value (65535 until its SETUP) caps what the session sends: `_send` throws rather than put a longer message on the wire.

**Rules.** A parameter a message may not carry, a repeated one (other than tokens and range filters), or a value out of range (`PAUSED`, `GROUP_ORDER`, `INCLUDE_PROPERTIES`) is `INVALID_PARAMETER` when received, and an error before sending; a Track Property value out of range (`DYNAMIC_GROUPS`, `DEFAULT_PUBLISHER_GROUP_ORDER`, `DEFAULT_PUBLISHER_PRIORITY`) is `MALFORMED_KEY_VALUE`. Updates and answers are checked against the list for their own request. `track.requestNewGroup()` also goes when the Track Properties were not received (`includeProperties: false`), as draft-23 allows.

## LOC: WebCodecs chunks as MOQT objects

`LocPublisher` takes what a WebCodecs encoder outputs and writes it to every subscriber of the track. `LocSubscriber` turns a track's objects back into input for a decoder. The payload is the chunk's bytes, untouched; the metadata travels as object properties that a relay can read ([draft-ietf-moq-loc-05](https://datatracker.ietf.org/doc/draft-ietf-moq-loc/)).

```js
// Publisher
var pub = new LocPublisher({ kind: 'video', scalabilityMode: 'L1T3' });   // mode optional; codec, streamMapping, previousGroupId too
encoder = new VideoEncoder({ output: function (chunk, md) { pub.write(chunk, md); }, error: onError });
session.on('subscribe', function (sub) { pub.accept(sub); });   // properties, Largest Object, fill

// Subscriber
var sub = new LocSubscriber({ kind: 'video', track: track });
sub.on('config', function (c) { decoder.configure({ codec: c.codec, description: c.description }); });
sub.on('chunk',  function (c) { decoder.decode(new EncodedVideoChunk(c)); });
```

Where the draft allows a choice (it lists TIMESCALE, both configs and CODEC_STRING as "Track, Object"), this is what is sent. A receiver accepts every placement, and an object's value wins over the track's.

| Property | Sent |
|---|---|
| `TIMESTAMP` 0x10 | on every object (WebCodecs µs) |
| `TIMESCALE` 0x08 | once, on the track (1 000 000). Without it the draft reads timestamps as wall-clock time |
| `CODEC_STRING` 0x11 | on the track once known (`codec` option, else the encoder's first `decoderConfig`). Video subscribers can be accepted before the encoder's first output, so video also carries it on every keyframe, unless `codec` was given up front (then only on a keyframe where it changes). Audio carries it on an object only if it changes |
| `VIDEO_CONFIG` 0x0D | on every keyframe that has a description, so a late joiner and a resolution change both get it |
| `AUDIO_CONFIG` 0x0F | `audioConfigOn: 'track'` (default): once, on the track (`pub.ready()` waits for the encoder's first output). MSF § Initialization properties makes a Track property a promise that the data is immutable, so a config that changes mid-track is refused: `write()` throws and writes nothing. `audioConfigOn: 'object'`: on every object (each audio chunk is its group's first object) and never on the track; it may change |
| `AUDIO_LEVEL` 0x0C | when `write(chunk, md, { audioLevel: { level, voice } })` is given (RFC 6464) |
| `VIDEO_FRAME_MARKING` 0x09 | with SVC: TID, I, D, B and TL0PICIDX (RFC 9626) |

Object model: a video keyframe opens a group and object IDs count frames from 0. Every audio chunk is its own group. A writer added mid-stream, or one that refused a write (paused), starts again at the next group.

Group IDs start at `firstGroupId` (default: the wall clock in ms) and go up by 1 per group (MSF § Group numbering). After a restart, pass the last Group ID published before it as `previousGroupId`: the first group starts above it, and its first object carries `PRIOR_GROUP_ID_GAP` with the number of IDs skipped (a SHOULD in MSF). The tracks of one alternate group MUST start at the same Group ID (MSF § Packaging for multi-variant track switching). `LocPublisher({ altGroup })` is refused without a `firstGroupId`, and `AlternateGroup` (MSF section below) hands the same one to every track of the group.

Streams: LOC does not say how objects map to streams; MSF does (§ LOC to MOQT Stream mapping), and only two mappings are allowed. `streamMapping: 'group'` (the default) puts every object of a group in Subgroup 0, in order, so each group is one stream. `'object'` puts each object in its own subgroup, and the Subgroup ID is the Object ID. Temporal layers share the group's subgroup: the TID is the object's layer, which `limitLayers` uses (see Layers), so a subscriber limited to the base still gets only the base. The catalog says which mapping is used (`locTrack({ streamMapping })`, or `locTrack({ publisher })`, which reads it from the publisher).

`delivery: 'datagram'` (every object a datagram where it fits) and `'deltas'` (video: keyframes on streams, other frames as datagrams) stay available for plain LOC over MOQT. MSF defines no mapping for datagrams, so such a track cannot appear in an MSF catalog: `locTrack()` refuses a track whose `delivery` (given, or read from its `publisher`) is not `'subgroup'`.

On the receiving side:

- **Order.** With one stream per object, objects arrive on different streams. `Reorderer` merges them back into (group, object) order. It never waits for an object the publisher said does not exist (Prior Object ID Gap, END_OF_GROUP). It waits up to `maxWait` ms (default 50) for one whose fate is unknown, which is the one policy the draft leaves open. A layer that stops costs one wait per group, not one per frame.
- **Dependencies.** Video starts at a keyframe. Without frame marking, any loss waits for the next keyframe. With marking, a missing base frame shows up as a jump in TL0PICIDX and waits for a keyframe; a missing upper-layer frame drops only the frames that depend on it, until a base frame or a frame marked B. Audio chunks are independent and are never dropped for dependencies.
- **`'config'`** gives `{ codec, description }`, either one alone if that is all the track has, before the first chunk and again when one changes. VP8, VP9 and Annex-B have no description, so they get `{ codec }`. A publisher that sends no `CODEC_STRING` leaves the codec to the MSF catalog.

## MSF: the catalog

The catalog is a track that tells a subscriber which tracks exist and how to decode them ([draft-ietf-moq-msf-02](https://datatracker.ietf.org/doc/draft-ietf-moq-msf/), catalog version `"draft-02"`). The top-level one is named `catalog`; it may list other catalogs (packaging `"catalog"`). Object 0 of each group is a complete catalog; later objects in that group are delta updates, all in Subgroup 0.

```js
// Publisher
var catalog = new CatalogPublisher({ namespace: ['room', 'alice'] });   // { compress: 'track' | 'object', maxDeltas, keysProtected }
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
  sub.on('catalog', function (catalog, info) {
    var t = fullTrackName(catalog.tracks[0], sub.namespace);   // { namespace, name } to subscribe to
  });
});

// Catalogs that list catalogs: followed, a cycle reported and not followed
followCatalogs(session, ['example.com', 'live']).on('catalog', function (catalog, info) { /* info.namespace, info.name, info.depth */ });
```

- `locTrack()` builds a track entry from what the encoder already reports: codec, size, sample rate and channels, plus bitrate and frame rate from the encoder config. Give it the track's `publisher` (a `LocPublisher`) and it takes `kind`, `streamMapping`, `delivery`, `audioConfigOn` and `altGroup` from there; anything also given directly must agree. It refuses a datagram-delivered track (see LOC). It points the track at LOC's init data exactly where `LocPublisher` sends it, following § Initialization properties (init data that may change MUST be an object property, init data that is immutable MUST be a track property): `VIDEO_CONFIG` as an object property, on every keyframe (`loc-video`); `AUDIO_CONFIG` as a track property (`loc-audio`), or as an object property with `audioConfigOn: 'object'` (`loc-audio-object`). A decoder config without a description (VP8, VP9, Annex B) carries no init data, so it gets no `initRef`. `buildCatalog()` adds the matching `initDataList` entries and writes them after `tracks`. An update that would need a new entry goes out as a complete catalog, because a delta carries no root field but `generatedAt`.
- **Alternate groups.** `new AlternateGroup(altGroup, { firstGroupId, previousGroupId })` gives every track of the group the same starting Group ID: `alt.publisher(opts)` makes its `LocPublisher`s, and `alt.track(opts)` makes their catalog entries. The encoders still have to put their keyframes at the same instants (§ Time-alignment).
- **Names and namespaces.** A track's `namespace` is a `/`-delimited string of 1 to 32 non-empty fields (`parseNamespace`, `formatNamespace`). It replaces the catalog's own namespace; it does not extend it. A track without one inherits the catalog's (`trackNamespace`). Names are compared as UTF-8 bytes, with no normalization and no case folding, and a Full Track Name is unique within the catalog. `matchesTrack()` compares raw MOQT bytes against a catalog entry.
- **Invalid, or only a warning.** § Catalog integrity says a catalog that violates the document's constraints MUST be treated as invalid. So every requirement the draft states rejects the catalog object (`'error'`), and the subscriber keeps the state it had. This covers every MUST and MUST NOT and every required field: `packaging`, `isLive`, the (packaging, role) table, and the stricter field definitions it defers to (see the table below). It covers a field's JSON type, and "integer" where the definition says so (`renderGroup`, `altGroup`, `trackDuration`, `buffers.target`). It covers the allowed values: `streamMapping`, `initDataList` types, a cipher suite of `moq-secure-objects`, `lang` as a BCP 47 tag (well-formed per RFC 5646; whether the subtags are registered is not checked), Base64 where Base64 is required, the `template` shape, a `connectionURI` that is a MOQT URI. It also covers the pairing rules (`targetLatency` / `buffers`, what a render or alternate group shares, `eventType`, `trackDuration`, `parentName` outside a delta), U+0000 in a name, namespace or `depends` entry, a `%` outside a variable, `isComplete: false`, and the transitions: `isLive` true after false, `isComplete` removed, whether by a complete catalog or by a delta. It covers the transport rules too: a catalog object outside Subgroup 0, and `MSF_COMPRESSION` on both the track and an object. Also rejected, as before: a malformed namespace, a name with no UTF-8, a `depends` entry that does not resolve, an illogical or failing delta, a Full Track Name used twice, a delta with another root field, a byte order mark, and bytes that are not UTF-8. Only a `'warning'`, with the catalog still used: a variable without a value, and `keyframeSpacing` given for some tracks of an alternate group only (§ 4.3 requires it on every one only when their intervals differ, which the catalog cannot show; two different values do show it, and are invalid). Building is strict: nothing with either kind of fault is sent. An unknown `version` is never parsed, and only `"draft-02"` is known. Names from the catalog, such as `"constructor"` or `"__proto__"`, are plain strings: they never match anything inherited.
- **Deltas.** `add`, `remove`, `clone` and `update` (tracks are no longer immutable) are applied in order, all or nothing. After a rejected delta, the rest of its group is ignored until the next complete catalog.
- **Variables and URLs.** `parseMsfUrl()` reads `moqt://…#msf:<namespace>--<name>&k=v`: the track, `connection`, the `*-range` parameters (every one given; process their union) and `cat`. `buildMsfUrl()` writes one. Pass `url` (or `variables`) to the subscriber: `%name%` is replaced before the catalog is validated. A value outside the draft's characters is refused, and `connectionURI` is left alone unless `trustEndpoints` is set.
- **Authorization (§ Presenting Authorization).** A token associated with a track MUST be in every control message for that track. `subscribeCatalog(session, ns, cb, { auth, url })` sends `auth` (anything `subscribe()` takes) with the SUBSCRIBE. If the URL has a `cat` parameter, it also sends that token as a CAT: `catToken()`, Auth Token Type 0x01 from draft-ietf-moq-c4m, the Base64 decoded. `sub.update(o)` (a REQUEST_UPDATE) sends the same tokens again. `followCatalogs` presents `auth` on every catalog it subscribes to (`auth` may also be a function of `{ namespace, name, depth }`). It presents the URL's `cat` on the top-level catalog, and a referencing entry's `authInfo.cat` on the catalog that entry names. An `authInfo.cat` that is not Base64 is reported as a `'warning'` and not sent. Other `authInfo` schemes are up to the application.
- **Bounds (§ Security).** Decompression stops at `maxObjectBytes` (default 4 MB), which also caps plain objects. JSON nesting stops at 64 levels and a catalog at 10 000 tracks. `followCatalogs` follows references 8 deep.
- **Priorities.** The catalog is published at priority 0 and subscribed at 0, the highest, above every media track.
- **Switching.** `switchTarget(S, T, G, N, base)` and `nextSwitchPoint(S, T, G, N, base)` give the § Multi-Variant Fast Track Switching points between tracks whose `keyframeSpacing` differs. `base` is the alternate group's common starting Group ID (default 0; see the table below).
- `trackBaseKey` is refused unless `keysProtected: true` is set, which says the catalog is encrypted end to end (§ Key material).
- `CatalogPublisher` and `LocPublisher` are both `TrackPublisher`s: one track, many subscribers, fills from a cache, group IDs from the wall clock. Both take `previousGroupId` for a restart (see LOC). Future JSON tracks (timelines, events, logs, metrics) are built the same way.
- GZIP (`MSF_COMPRESSION`, which every implementation must read) uses `CompressionStream` / `DecompressionStream`, available in browsers and in Node 18+. That is the only Promise in the library; callers get callbacks, and objects are processed strictly in order. If the track's compression is unsupported, nothing is processed and the subscription is closed.

### Where the drafts are unclear, and what we did

| Issue | Choice |
|---|---|
| MSF § LOC to MOQT Stream mapping allows only `group` (one subgroup per group) and `object` (one per object), and objects SHOULD be in Subgroup 0 unless the mode says otherwise; LOC's examples and our earlier choice used one subgroup per temporal layer | `group` by default: the whole group, all layers, in Subgroup 0. `object`: Subgroup ID = Object ID. Layers are each object's `layer` (for `limitLayers`), not subgroups. This is decided in one place, `LocPublisher._subgroupFor()`. Receivers handle every mapping |
| LOC `CODEC_STRING` may go on the track or on objects, and which one wins over the catalog's `codec` is not said | Sent as in the LOC table above; `LocSubscriber` reports LOC's value in `'config'`, and the application chooses between it and the catalog |
| MSF § 13.1: "A catalog that violates those constraints … MUST be treated as invalid", while the rest of the text says "invalid" only for some rules | Every requirement of the draft counts: any MUST / MUST NOT, a required field, a JSON type, an allowed value, a forbidden transition. Any of these rejects the catalog object, and the subscriber keeps its last good state. A warning only for what the catalog cannot show to be wrong, and for an unresolved variable. Building refuses both kinds. See "Invalid, or only a warning" above |
| What a subscriber does after rejecting a delta: the deltas after it build on a state it never applied | Keeps the last good state and ignores the rest of that group until the next complete catalog |
| Catalog `version`: draft-02 says only "draft-XX" | `"draft-02"` sent and the only one parsed. draft-01 catalogs (other namespace, identity and delta rules) are not parsed |
| `update` may override "attributes declared in the track object": name and namespace too? | Yes; the result must stay unique. `parentName` is required (the -02 example uses it); without `parentNamespace`, the catalog's namespace, as stated for `clone` |
| `isLive` "MUST NOT" go from false back to true "in a catalog update" | Any later catalog object that does it is invalid: a complete catalog, an `update` operation, or a `remove` followed by an `add` of the same track. A removed `isComplete` is treated the same way. `CatalogPublisher` refuses all of them |
| Full Track Name uniqueness "within a catalog", and `depends` resolving to "exactly one other track object in the catalog": `tracks` and `publishTracks` are not distinguished | Both arrays together, for both rules |
| `bitrate` "MUST be specified for audio and video tracks", but Table 6 leaves it out for `audiodescription` and `signlanguage` | § 5.2.4.1 settles it: "Where an individual field definition sets a stricter constraint …, that constraint wins". `bitrate` is required for every audio or video track: roles `audio`, `audiodescription`, `video` and `signlanguage`, or an audio or video codec (WebCodecs registry) with any role. `samplerate` and `channelConfig` are required wherever the codec is an audio codec. `codec` is required on every LOC track |
| § 4.3: alternate-group tracks MUST start at the identical Group ID, while § 6.3's switch formula `(G * S + N) / T` counts groups from 0, and § 6.1 suggests the wall clock as a starting Group ID | `AlternateGroup` gives every track the same `firstGroupId`. `switchTarget` / `nextSwitchPoint` take that common start as `base` and count from it: `(G - base) * S + N` must be a multiple of T, and the target is `base` + that / T. With `base` 0 this is the draft's formula exactly |
| MSF § LOC to MOQT Stream mapping knows only subgroup streams (`group`, `object`); MSF-02 never mentions datagrams | `LocPublisher`'s `'datagram'` / `'deltas'` delivery is kept for plain LOC, but `locTrack()` refuses to describe such a track in a catalog: it would declare a mapping that is not true |
| § Initialization properties: immutable init data MUST be a Track property, init data that might change MUST be an Object property; AUDIO_CONFIG changing mid-track used to go on an object while the catalog said `track-property` | `audioConfigOn: 'track'` (default) refuses a mid-track change (`write()` throws); `audioConfigOn: 'object'` sends it on every object, and the catalog entry says `object-property` (`loc-audio-object`). Without a description no `initRef` is written |
| The MSF URL's `cat` is "a base64 encoded C4M token", but the draft's own examples have no Base64 padding | `catToken()` takes it with or without padding, nothing else; the token goes out as Auth Token Type 0x01 (C4M), the decoded bytes as its value |
| `lang` "MUST be one of the standard Tags for Identifying Languages" (BCP 47) | Checked for well-formedness (the RFC 5646 grammar, including the grandfathered tags). Whether the subtags are registered is not checked, since no registry is bundled |
| MSF § Catalog: subscribe "with a Joining FETCH (offset = 0)"; MOQT draft-23 replaced Joining FETCH with fill | `subscribeCatalog` subscribes with `fill: 1`: the current group (complete catalog + deltas), then live |
| A catalog can name the namespace it inherits explicitly: is that the same track? | Yes, once the catalog's own namespace is known (`namespace` option, else the subscribed track's): Full Track Names compare as bytes |
| `trackBaseKey` MUST NOT appear in a catalog that relays can read, and a catalog cannot show that it is encrypted | The builder refuses it unless the caller sets `keysProtected: true`; parsers accept it |
| A variable with no value in the URL fragment, and percent-encoding in fragment values | Left as `%name%` (a warning); values are taken as written, so a `%` in one is refused by the allowed characters |
| Objects a subscriber's own Range Filters leave out of a subgroup: § Closing Subgroup Streams lists when to reset, and this is not among them | FIN: the subscriber asked for exactly that. A relay filling a cache should not pass filters upstream |
| A shared Track Alias: which subscription a data stream belongs to, for PUBLISH_DONE's Stream Count, is not said | Each stream counts for every subscription sharing the alias |
| An unknown token alias: "reject the message with UNKNOWN_AUTH_TOKEN_ALIAS", which is defined only as a session error | In a request: refused with `MALFORMED_AUTH_TOKEN`, the session goes on. DELETE / USE_ALIAS in a SETUP: a client receiving it closes with `UNKNOWN_AUTH_TOKEN_ALIAS`, a server with `ROLE_VIOLATION` (only clients send tokens in SETUP) |
| Which parameters may repeat: an open TODO in the draft's IANA section | AUTHORIZATION_TOKEN and the Range Filters (their definitions allow it) |
| Malformed condition 7 ("delivered by both subgroup and datagram") reads as per track, but § Objects lets one track mix both | Read per object: the same object both ways is malformed, a track that mixes is not |
| Whether a status object (END_OF_GROUP / END_OF_TRACK) is the Largest Object | It is not; only objects that exist count |
| A Mandatory Track Property sent before the peer's SETUP arrived | Treated as not understood; requests that depend on it wait (`changesControl`) |
| A Redirect for a track request with an empty Track Name: draft-23 drops the "empty target = same target" rule (#1824) and says only that the target is the one to use | Track Names may not be empty, so it is a `PROTOCOL_VIOLATION`; on send, what the application leaves out is filled from the original request. `err.redirect` always holds the full target |
| userinfo in a `moqt://` URI (`moqt://user:pw@host`): allowed by RFC 3986's syntax, which the draft follows | Refused: the URI becomes an https one, where RFC 9110 forbids it, and the authority travels in the AUTHORITY option. Received in AUTHORITY (like port 0 or one above 65535) it is well-formed, so `INVALID_AUTHORITY`, not `MALFORMED_AUTHORITY` |
| How long the timeouts are (`CONTROL_MESSAGE_TIMEOUT`, `DATA_STREAM_TIMEOUT`, the timer after PUBLISH_DONE): only codes and a lower bound are given | 10 s for an answer; the data stream timers off by default; at least 2 s after PUBLISH_DONE (see Timers) |
| An open subgroup stream with no new object: STOP_SENDING or end the subscription (MAY) | STOP_SENDING on that stream, when `idleSubgroupTimeout` is set |
| How large the resource limits are (§ Resource Exhaustion gives none) | See Resource limits: the memory guards are on by default, the request limit is the application's |
| What to do with an incoming object too large to hold: no maximum object size is defined | STOP_SENDING with `EXCESSIVE_LOAD` on that stream: "the endpoint is overloaded" |
| REQUEST_OK's Track Properties must be empty in PUBLISH_OK, REQUEST_UPDATE_OK, SUBSCRIBE_NAMESPACE_OK and PUBLISH_NAMESPACE_OK; SUBSCRIBE_TRACKS_OK is not in that list | Sent empty everywhere but TRACK_STATUS_OK; received, SUBSCRIBE_TRACKS_OK is not checked (the other four close the session) |
| Closing an established namespace subscription with NAMESPACE_TOO_LARGE / CONFLICTING_FILTERS (§ Relay Resource Protection) — a stream reset, whose table lists neither | Those two codes are kept on namespace request streams; everything else there reads as a stream code |
| Rule 4 (a fill object before a subscription object of the same group) under a descending order: the fill is one stream holding many groups | The fill ranks below the live groups then; only the group both carry is off |
| MAX_CONTROL_MESSAGE_SIZE below its 65535 minimum, or a value that is not exactly one varint: no code given | `MALFORMED_KEY_VALUE` |
| A PUBLISH resulting from SUBSCRIBE_TRACKS carries the request's parameters, but PUBLISH's list has no Range Filters and no INCLUDE_PROPERTIES | Not written: the publisher applies them itself (and leaves the Track Properties out of the PUBLISH when `includeProperties` is false) |
| "A publisher MUST NOT send more than one PUBLISH for the same track in response to a SUBSCRIBE_TRACKS": for how long is not said | For the request's whole life, even after that subscription ended |
| A SUBSCRIBE_TRACKS_ID that names no SUBSCRIBE_TRACKS of ours | `INVALID_FIELD`. One naming a SUBSCRIBE_TRACKS we already closed is taken as a plain PUBLISH (`on('publish')`) |
| Malformed condition 10 in a FETCH: an open group's tail with no End of Group marker | Not recorded as nonexistent: condition 4 lets a later object extend a group whose end was not marked |
| End of Group (0x80) / End of Track (0x81) as the first entry of a fetch stream: no previous object to refer to | `MALFORMED_OBJECT` |
| The control stream ending in the middle of SETUP | `CLOSED_CONTROL_STREAM`, like any other end of that stream |
| When a publisher sends End of Group on a fetch stream (MAY) | `TrackCache` does it for every group it knows is complete: a new group started by `TrackPublisher`, or an END_OF_GROUP / END_OF_TRACK object |
| A descending FETCH over an open group: its objects after the largest one cannot be marked nonexistent | Marked `UNKNOWN` up to the end of the group |
| Gone ("the original publisher cannot provide") versus Unknown for a cache that evicted a group | An original publisher's cache (`TrackCache`) marks evicted groups Gone; a relay's (`relay: true`) marks every Location it does not hold Unknown |
| Errors draft-23 names no code for (data on a stream we only send on, a second stream for one fetch, a request stream closed without a response) | `PROTOCOL_VIOLATION`, the general code |
| What the GOAWAY timer waits for: "open requests" in § GOAWAY, "open subscriptions or fetches" in § Graceful Session Migration | Every request still open, in both directions |
| A GOAWAY on a TRACK_STATUS stream: nothing to migrate | Taken silently |
| REDIRECT in answer to a REQUEST_UPDATE: not in the list of requests it answers, no code given | `INVALID_FIELD`, the code draft-23 uses for the other misplaced Redirect fields |
| An empty datagram, or one cut inside its Type: is that a malformed object or a bad header? | `INVALID_STREAM_HEADER` while the Type is unread (the datagram's header), `MALFORMED_OBJECT` after |
| `endGroupsOnNewer` FINs an older group's streams when a newer group starts; § Closing Subgroup Streams wants a reset when objects may still come | Kept as a FIN: the option is the application's statement that a group is complete once a newer one starts (live media). A later write to that group returns `false`. Applications that interleave groups set `endGroupsOnNewer: false` |
| A PUBLISH with malformed Track Properties: REQUEST_ERROR's `MALFORMED_TRACK` is defined only as a FETCH answer | `INTERNAL_ERROR` |
| A datagram larger than the transport carries, asked for with `datagram: true` | Dropped and counted (`droppedDatagrams`), never sent on a stream (§ Datagrams); `write()` returns true |
| `datagram: 'fit'`: an object's Delivery Mode is set by how the original publisher first transmits it, but each subscriber's transport has its own datagram limit | `TrackPublisher` decides once per object against `fitDatagramSize` (default 1100) with an 8-byte alias; every subscriber gets that mode, and one whose transport cannot carry the datagram goes without it |
| The validator's memory (§ Malformed Tracks gives no bound) | The newest `malformedWindow` groups (at most one more), 4096 objects per group; older conflicts go unnoticed |
| Duplicate Request IDs and retired Track Aliases: how long to remember them (draft-23: "Receivers are not required to detect every duplicate") | The newest 512 of each |
| How long to hold data for an unknown alias, and for how many aliases (§ Unknown Track Alias: "briefly") | `unknownAliasTimeout` 2 s, `unknownAliasBytes` 4 MB with 128 bytes counted per object, and 16 aliases plus one for each answer we await |
| § 15.1: an endpoint SHOULD limit the subscriptions a peer may hold | `maxPeerRequests` 10 000 by default |
| PUBLISH_DONE's Stream Count when the subscription's state is already gone (Stream Count 0, a late stream) | Stopped quietly, as for a retired alias; a stream over the count closes the session only while the state is kept |

Interop notes (moq-dev/moq at commit 541c083, where draft-23 is opt-in; tested against its JS `@moq/net` in `tests/interop/moq-dev.test.ts`, 10/10, both directions, over its MockTransport with ALPN `moqt-23`):
- SUBSCRIBE both ways, a fill with a Location Filter (`fill: 1`) and without (`fill: {}`), PUBLISH_NAMESPACE both ways, SUBSCRIBE_NAMESPACE, TRACK_STATUS (answered with LARGEST_OBJECT) and authorization tokens all work. Under moqt-22 it encoded `LOCATION_FILTER` in the draft-20 form; at 541c083 under moqt-23 it uses the draft's.
- Its subscriber accepts only subgroup 0.
- Its JS server answers FETCH and SUBSCRIBE_TRACKS with `NOT_SUPPORTED`; our requests are well-formed and the session continues. Its Rust server supports FETCH, and will be tested once a native QUIC binding exists.
- Its fetch stream always says Publisher Priority 0, whatever the track's priority. Where the same object also arrives live with another priority, our subscriber treats the track as malformed, as § Caching Relays requires; the interop test gives the moq-dev track priority 127 (it sends 127 − priority, so 0 on the wire) so both copies agree.
- It offers no token cache (`MAX_AUTH_TOKEN_CACHE_SIZE` 0), so tokens go to it by value. Every message it sent in these tests was within the draft's parameter lists.
- By its own documentation its draft-23 port is partial: it closes with `PROTOCOL_VIOLATION` where draft-23 names a narrower code, does not follow `REDIRECT`, and keeps control messages within 65535 bytes whatever a peer offers. None of these came up in the tests.

quico (`tests/interop/quico.test.js`, with `QUICO=/path/to/quico`): a quico server with `QuicoWebTransportBinding` and a quico client with `WebTransportBinding`, over real UDP. The test covers:
- SETUP with WT-Protocol;
- objects by stream and by datagram, in both directions;
- an object aborted midway, whose subgroup header still arrives before the reset (RESET_STREAM_AT);
- a subscriber that cancels;
- a burst that holds the session back and still arrives whole;
- SUBGROUP_DELIVERY_TIMEOUT through a relay with 50 ms each way: with 20% loss the subgroup is reset after its FIN; without loss it commits in time and arrives whole;
- the session closed from either side, with its code.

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
