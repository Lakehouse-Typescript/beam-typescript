import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import {
  Pipeline,
  kv,
  fixedWindows,
  slidingWindows,
  sessionWindows,
  afterCount,
  TestStream,
  sum,
  GLOBAL_WINDOW,
} from 'beam-typescript';
import * as c from 'beam-typescript/coders';

let seed = 0x9f3b;
const random = (n) => {
  seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
  return Math.floor((seed / 2 ** 32) * n);
};
const rows = Array.from({ length: 800 }, () => ['k' + random(25), random(99) - 45, random(411) - 205]);
const stream = [
  ['add', 'blue', 2, 1],
  ['add', 'blue', 3, 3],
  ['clock', 1],
  ['add', 'blue', 7, 2],
  ['add', 'red', 4, 10],
  ['watermark', 10],
  ['add', 'blue', 11, 0],
  ['watermark', 16],
  ['add', 'blue', 100, 5],
  ['add', 'red', 9, 15],
  ['add', 'red', 8, 19],
  ['watermark', 20],
  ['add', 'red', -3, 12],
];
// Exercise local timestamp holds independently of other keys' output watermarks.
const corrections = [
  ['add', 'order', 2, 1],
  ['add', 'order', 4, 3],
  ['watermark', 10],
  ['add', 'order', 3, 2],
  ['watermark', 18],
  ['add', 'order', 7, 13],
  ['add', 'order', 9, 18],
  ['watermark', 20],
  ['add', 'order', 5, 13],
];

const localPython = fileURLToPath(
  new URL(
    process.platform === 'win32' ? '../.venv/Scripts/python.exe' : '../.venv/bin/python',
    import.meta.url,
  ),
);
const oracle = spawnSync(
  process.env.BEAM_PYTHON ?? (existsSync(localPython) ? localPython : 'python3'),
  [fileURLToPath(new URL('oracle.py', import.meta.url))],
  {
    input: JSON.stringify({ rows, stream, corrections }),
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
    timeout: 120_000,
  },
);
if (oracle.error) throw oracle.error;
if (oracle.status !== 0) throw new Error(oracle.stderr);
const { results, version, vectors } = JSON.parse(oracle.stdout);
console.log('Apache Beam ' + version + ' · local DirectRunner');
const p = new Pipeline();
const inputs = p
  .create(rows)
  .withTimestamps((row) => row[2] * 1000)
  .map(([key, value]) => kv(key, value));
function replay(sequence) {
  const events = new TestStream().advanceWatermarkTo(0);
  for (const [kind, a, b, t] of sequence) {
    if (kind === 'watermark') events.advanceWatermarkTo(a * 1000);
    else if (kind === 'clock') events.advanceProcessingTimeBy(a * 1000);
    else events.add(kv(a, b), t * 1000);
  }
  return p.stream(events);
}
const source = replay(stream);
const corrected = replay(corrections);
const plans = {
  fixed: inputs.windowInto(fixedWindows(17000, -3000)),
  sliding: inputs.windowInto(slidingWindows(23000, 7000, 2000)),
  sessions: inputs.windowInto(sessionWindows(8000)),
  ...Object.fromEntries(
    ['discarding', 'accumulating'].map((accumulation) => [
      accumulation,
      source.windowInto(fixedWindows(10000), {
        allowedLateness: 5000,
        early: afterCount(2),
        late: afterCount(1),
        accumulation,
      }),
    ]),
  ),
  ...Object.fromEntries(
    ['earliest', 'latest'].map((timestampCombiner) => [
      timestampCombiner,
      corrected.windowInto(fixedWindows(10000), {
        allowedLateness: 5000,
        accumulation: 'accumulating',
        timestampCombiner,
      }),
    ]),
  ),
};
const names = { early: 'EARLY', onTime: 'ON_TIME', late: 'LATE', unknown: 'UNKNOWN' };
function sorted(items) {
  return items.sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b)));
}
for (const [name, plan] of Object.entries(plans)) {
  const expected = sorted(results.filter(([label]) => label === name).map(([, row]) => row));
  const actual = sorted(
    (await Array.fromAsync(plan.combinePerKey(sum()).iterateWindowed())).map(
      ({ value, window, timestamp, pane }) => [
        ...value,
        window.start,
        window.end,
        timestamp,
        ...(plan.bounded ? [] : [names[pane.timing], pane.index, pane.isFirst]),
      ],
    ),
  );
  assert.ok(expected.length);
  assert.deepEqual(actual, expected, name);
  console.log(name, actual.length, 'matching outputs');
}

const wire = {
  bytes: c.bytesCoder,
  bool: c.boolCoder,
  string_utf8: c.stringUtf8Coder,
  varint: c.varIntCoder,
  kv: c.kvCoder,
  nullable: c.nullableCoder,
  iterable: c.iterableCoder,
  double: c.doubleCoder,
  interval_window: c.intervalWindowCoder,
  global_window: c.globalWindowCoder,
  windowed_value: c.windowedValueCoder,
  timer: c.timerCoder,
  sharded_key: c.shardedKeyCoder,
};
const id = (spec) => spec.urn.split(':')[2];
function coder(spec) {
  const impl = wire[id(spec)];
  return typeof impl === 'function' ? impl(...spec.components.map(coder)) : impl;
}
function bytes(s) {
  return new TextEncoder().encode(s);
}
function pane(p) {
  return {
    timing: Object.keys(names).find((k) => names[k] === p.timing),
    index: BigInt(p.index),
    onTimeIndex: BigInt(p.on_time_index),
    isFirst: p.is_first,
    isLast: p.is_last,
  };
}
function parse(spec, v) {
  const [a, b] = spec.components ?? [];
  switch (id(spec)) {
    case 'bytes':
      return bytes(v);
    case 'double':
      return Number(v);
    case 'bool':
    case 'string_utf8':
      return v;
    case 'global_window':
      return GLOBAL_WINDOW;
    case 'interval_window':
      return { start: BigInt(v.end) - BigInt(v.span), end: BigInt(v.end) };
    case 'varint':
      return BigInt(v);
    case 'kv':
      return [parse(a, v.key), parse(b, v.value)];
    case 'nullable':
      return v === null ? null : parse(a, v);
    case 'iterable':
      return v.map((x) => parse(a, x));
    case 'sharded_key':
      return { shardId: bytes(v.shardId), key: parse(a, v.key) };
    case 'windowed_value':
      return {
        timestamp: BigInt(v.timestamp),
        windows: v.windows.map((x) => parse(b, x)),
        pane: pane(v.pane),
        value: parse(a, v.value),
      };
    case 'timer':
      return {
        userKey: parse(a, v.userKey),
        dynamicTimerTag: v.dynamicTimerTag,
        windows: v.windows.map((x) => parse(b, x)),
        clearBit: v.clearBit,
        ...(!v.clearBit && {
          fireTimestamp: BigInt(v.fireTimestamp),
          holdTimestamp: BigInt(v.holdTimestamp),
          pane: pane(v.pane),
        }),
      };
    default:
      throw new Error(spec.urn);
  }
}
const covered = new Set();
for (const [spec, hex, value, nested, decodeOnly] of vectors) {
  const item = coder(spec),
    expected = parse(spec, value),
    encoded = Buffer.from(hex, 'hex');
  assert.equal(item.urn, spec.urn);
  assert.deepEqual(item.decode(encoded, nested), expected, spec.urn + ' ' + hex);
  if (!decodeOnly)
    assert.deepEqual(Buffer.from(item.encode(expected, nested)), encoded, spec.urn + ' ' + hex);
  covered.add(id(spec));
}
assert.equal(covered.size, Object.keys(wire).length);
console.log(vectors.length, 'matching standard coder cases across', covered.size, 'coder types');
