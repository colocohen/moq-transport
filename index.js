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

export * from './src/wire.js';
export { MoqtSession } from './src/session.js';
export { WebTransportBinding } from './src/bindings/webtransport.js';
export { QuicoWebTransportBinding } from './src/bindings/quico.js';
export { Reorderer } from './src/reorder.js';
export { TrackPublisher, TrackCache } from './src/publisher.js';
export {
  CatalogPublisher, CatalogSubscriber, subscribeCatalog, parseCatalogObject, buildCatalog, buildDelta,
  applyDelta, validateCatalog, locTrack, MSF_VERSION, MSF_PROPERTY, MSF_COMPRESSION, PACKAGING,
  LOC_INIT_DATA, CATALOG_TRACK, gzip, gunzip, gzipSupported,
} from './src/msf.js';
export {
  LocPublisher, LocSubscriber, buildLocProperties, parseLocProperties,
  buildFrameMarking, parseFrameMarking, buildAudioLevel, parseAudioLevel,
} from './src/loc.js';
