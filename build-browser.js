/**
 * build-browser.js — bundles moqt into one file for the browser.
 *
 *   node build-browser.js
 *
 * Writes:
 *   dist/moqt.js    classic script: <script src="moqt.js"> → window.moqt
 *   dist/moqt.mjs   ES module:      import { MoqtSession } from './moqt.mjs'
 *   dist/moqt.cjs   CommonJS:       require('moq-transport') on any Node (package.json
 *                                   "exports" → "require"); import gets the sources
 *
 * No bundler dependency. The sources follow a few fixed forms, and this
 * script handles exactly those (anything else stops the build):
 *
 *   import X from './a.js';            import { a, b as c } from './a.js';
 *   export function f() {}             export var v = …;
 *   export { a, b as c };              export default X;
 *   export * from './a.js';            export { a, b } from './a.js';   (index.js)
 *
 * Each module becomes a function scope run once, in dependency order;
 * its exports are an object, and an import reads from it. There are no
 * import cycles, so every import is complete when it is read.
 *
 * Nothing from media-processing goes in: moqt does not import it, and a
 * browser has WebCodecs of its own.
 */

import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

var ROOT = path.dirname(fileURLToPath(import.meta.url));
var ENTRY = path.join(ROOT, 'index.js');
var OUT = path.join(ROOT, 'dist');
var pkg = JSON.parse(fs.readFileSync(path.join(ROOT, 'package.json'), 'utf8'));

var modules = [];        // in evaluation order
var byFile = {};

function fail(file, msg) {
  throw new Error('build-browser: ' + path.relative(ROOT, file) + ': ' + msg);
}

function names(list, file) {
  // "a, b as c" → [{ from: 'a', as: 'a' }, { from: 'b', as: 'c' }]
  return list.split(',').map(function (s) { return s.trim(); }).filter(Boolean).map(function (s) {
    var m = /^([A-Za-z_$][\w$]*)(?:\s+as\s+([A-Za-z_$][\w$]*))?$/.exec(s);
    if (!m) fail(file, 'cannot read "' + s + '"');
    return { from: m[1], as: m[2] || m[1] };
  });
}

function load(file) {
  if (byFile[file]) {
    if (!byFile[file].done) fail(file, 'import cycle');
    return byFile[file];
  }
  var mod = { file: file, id: '__m' + Object.keys(byFile).length, done: false,
              exports: [], reexportAll: [], deps: [] };
  byFile[file] = mod;
  var src = fs.readFileSync(file, 'utf8');
  var dir = path.dirname(file);
  function dep(spec) {
    if (spec.charAt(0) !== '.') fail(file, 'only relative imports can be bundled: ' + spec);
    return load(path.resolve(dir, spec));
  }
  var prologue = [];

  // import X from './a.js';
  src = src.replace(/^import\s+([A-Za-z_$][\w$]*)\s+from\s+'([^']+)';?[ \t]*$/mg, function (_, name, spec) {
    prologue.push('var ' + name + ' = ' + dep(spec).id + '["default"];');
    return '';
  });
  // import { a, b as c } from './a.js';   (may span lines)
  src = src.replace(/^import\s*\{([^}]*)\}\s*from\s*'([^']+)';?[ \t]*$/mg, function (_, list, spec) {
    var d = dep(spec);
    names(list, file).forEach(function (n) { prologue.push('var ' + n.as + ' = ' + d.id + '.' + n.from + ';'); });
    return '';
  });
  // export * from './a.js';
  src = src.replace(/^export\s*\*\s*from\s*'([^']+)';?[ \t]*$/mg, function (_, spec) {
    mod.reexportAll.push(dep(spec));
    return '';
  });
  // export { a, b } from './a.js';
  src = src.replace(/^export\s*\{([^}]*)\}\s*from\s*'([^']+)';?[ \t]*$/mg, function (_, list, spec) {
    var d = dep(spec);
    names(list, file).forEach(function (n) { mod.exports.push({ as: n.as, expr: d.id + '.' + n.from }); });
    return '';
  });
  // export { a, b as c };
  src = src.replace(/^export\s*\{([^}]*)\};?[ \t]*$/mg, function (_, list) {
    names(list, file).forEach(function (n) { mod.exports.push({ as: n.as, expr: n.from }); });
    return '';
  });
  // export default X;
  src = src.replace(/^export\s+default\s+([A-Za-z_$][\w$]*);?[ \t]*$/mg, function (_, name) {
    mod.exports.push({ as: 'default', expr: name });
    return '';
  });
  // export function f / export var v
  src = src.replace(/^export\s+(function|var)\s+([A-Za-z_$][\w$]*)/mg, function (_, kw, name) {
    mod.exports.push({ as: name, expr: name });
    return kw + ' ' + name;
  });

  var left = /^\s*(import|export)\b.*$/m.exec(src);
  if (left) fail(file, 'unsupported module syntax: ' + left[0].trim());

  mod.code = prologue.join('\n') + '\n' + src;
  mod.done = true;
  modules.push(mod);
  return mod;
}

var entry = load(ENTRY);

// One module → one scope. Exports are copied onto its object once the
// body has run (functions and vars are final by then).
function emit(mod) {
  var rel = path.relative(ROOT, mod.file).split(path.sep).join('/');
  var out = [];
  out.push('// ── ' + rel + ' ' + new Array(Math.max(3, 66 - rel.length)).join('─'));
  out.push('var ' + mod.id + ' = (function () {');
  out.push(mod.code.replace(/\s+$/, ''));
  out.push('var __e = {};');
  mod.reexportAll.forEach(function (d) {
    out.push('for (var __k in ' + d.id + ') if (__k !== "default") __e[__k] = ' + d.id + '[__k];');
  });
  mod.exports.forEach(function (e) { out.push('__e["' + e.as + '"] = ' + e.expr + ';'); });
  out.push('return __e;');
  out.push('})();');
  return out.join('\n');
}

// The public names, in order, for the ES module's named exports.
function publicNames(mod, seen) {
  var list = [];
  mod.reexportAll.forEach(function (d) {
    publicNames(d, {}).forEach(function (n) { if (n !== 'default') list.push(n); });
  });
  mod.exports.forEach(function (e) { list.push(e.as); });
  return list.filter(function (n) { if (seen[n]) return false; seen[n] = true; return true; });
}
var exported = publicNames(entry, {}).filter(function (n) { return n !== 'default'; });

var header = '/*! ' + pkg.name + ' ' + pkg.version + ' — Media over QUIC Transport (draft-ietf-moq-transport-22)'
  + ' | ' + (pkg.license || '') + ' | built by build-browser.js — do not edit */';
var body = modules.map(emit).join('\n\n');

var classic = [
  header,
  '(function (root) {',
  '"use strict";',
  body,
  '',
  'root.moqt = ' + entry.id + ';',
  '})(typeof globalThis !== "undefined" ? globalThis : typeof self !== "undefined" ? self : this);',
  '',
].join('\n');

var esm = [
  header,
  'var moqt = (function () {',
  '"use strict";',
  body,
  '',
  'return ' + entry.id + ';',
  '})();',
  'export default moqt;',
  'export var ' + exported.map(function (n) { return n + ' = moqt.' + n; }).join(',\n  ') + ';',
  '',
].join('\n');

// CommonJS, for require('moq-transport') on any Node (package.json "exports" → require):
// the same body, handed to module.exports.
var cjs = [
  header,
  '"use strict";',
  'module.exports = (function () {',
  body,
  '',
  'return ' + entry.id + ';',
  '})();',
  '',
].join('\n');

fs.mkdirSync(OUT, { recursive: true });
fs.writeFileSync(path.join(OUT, 'moqt.js'), classic);
fs.writeFileSync(path.join(OUT, 'moqt.cjs'), cjs);
fs.writeFileSync(path.join(OUT, 'moqt.mjs'), esm);

console.log('build-browser: ' + modules.length + ' modules, ' + exported.length + ' exports');
console.log('  dist/moqt.js   ' + (Buffer.byteLength(classic) / 1024).toFixed(1) + ' KB  (window.moqt)');
console.log('  dist/moqt.cjs  ' + (Buffer.byteLength(cjs) / 1024).toFixed(1) + ' KB  (require)');
console.log('  dist/moqt.mjs  ' + (Buffer.byteLength(esm) / 1024).toFixed(1) + ' KB  (import)');
