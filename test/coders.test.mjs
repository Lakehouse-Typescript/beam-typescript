import test from 'node:test';
import assert from 'node:assert/strict';
import { GLOBAL_WINDOW } from 'beam-typescript';
import {
  boolCoder,
  bytesCoder,
  doubleCoder,
  globalWindowCoder,
  intervalWindowCoder,
  iterableCoder,
  kvCoder,
  lengthPrefixCoder,
  nullableCoder,
  shardedKeyCoder,
  stringUtf8Coder,
  timerCoder,
  varIntCoder,
  windowedValueCoder,
} from 'beam-typescript/coders';

function roundTrip(coder, value, nested = false) {
  const bytes = coder.encode(value, nested);
  assert.deepEqual(coder.decode(bytes, nested), value);
  return Buffer.from(bytes).toString('hex');
}
test('signed varints preserve both limits and reject truncation, overflow and trailing data', () => {
  assert.equal(roundTrip(varIntCoder, -1n), 'ffffffffffffffffff01');
  assert.equal(roundTrip(varIntCoder, 128n), '8001');
  assert.equal(roundTrip(varIntCoder, 0n), '00');
  for (const value of [-(2n ** 63n), -255n, 255n, 2n ** 53n + 1n, 2n ** 63n - 1n])
    roundTrip(varIntCoder, value);
  for (const value of [-1n - 2n ** 63n, 2n ** 63n, 100])
    assert.throws(() => varIntCoder.encode(value), /64-bit/);
  assert.throws(() => varIntCoder.decode(Buffer.alloc(10, 0xff)), /exceeds/);
  assert.throws(() => varIntCoder.decode(Buffer.of(128)), /truncated/);
  assert.throws(() => varIntCoder.decode(Buffer.of(0, 1)), /Trailing/);
});
test('primitive coders preserve UTF-8, binary and IEEE 754 values', () => {
  for (const value of [0, -0, Infinity, -Infinity, NaN, Number.MAX_VALUE, Number.MIN_VALUE, 1 / 3])
    roundTrip(doubleCoder, value);
  for (const text of ['', '\uFEFFtext', 'a\0b', 'é'.repeat(200), '雪😀'])
    for (const nested of [false, true]) roundTrip(stringUtf8Coder, text, nested);
  assert.equal(roundTrip(bytesCoder, new Uint8Array([0, 255, 0]), true), '0300ff00');
  assert.equal(roundTrip(boolCoder, true), '01');
  assert.throws(() => boolCoder.decode(Buffer.of(9)), /boolean/);
  assert.throws(() => boolCoder.encode(1), /boolean/);
  assert.throws(() => doubleCoder.encode('3'), /number/);
  assert.throws(() => stringUtf8Coder.encode('\ud800'), /Unicode/);
  assert.throws(() => stringUtf8Coder.decode(Buffer.of(255)), /encoded data/);
  assert.throws(() => bytesCoder.encode([1]), /bytes/);
  assert.throws(() => bytesCoder.decode(Buffer.of(6, 1), true), /length/);
});

test('nested and outer contexts frame the final KV component differently', () => {
  const pair = kvCoder(stringUtf8Coder, stringUtf8Coder);
  assert.equal(roundTrip(pair, ['a', 'b']), '016162');
  assert.equal(roundTrip(pair, ['a', 'b'], true), '01610162');
  assert.equal(roundTrip(lengthPrefixCoder(pair), ['a', 'b']), '03016162');
  const nullable = nullableCoder(pair);
  roundTrip(nullable, null);
  roundTrip(nullable, ['', 'a'], true);
  roundTrip(shardedKeyCoder(stringUtf8Coder), { key: 'α', shardId: new Uint8Array([7, 0]) });
  assert.equal(pair.components[0].urn, 'beam:coder:string_utf8:v1');
  assert.throws(() => pair.encode(['only key']), /pair/);
});

test('array and block-encoded iterables including zero-width global windows', () => {
  const coder = iterableCoder(varIntCoder);
  roundTrip(coder, [1n, 2n, 3n]);
  roundTrip(iterableCoder(globalWindowCoder), [GLOBAL_WINDOW]);
  const unknown = Buffer.from('ffffffff020102010300', 'hex');
  assert.deepEqual(coder.decode(unknown), [1n, 2n, 3n]);
  assert.throws(() => coder.decode(Buffer.from('fffffffe', 'hex')), /block/);
  assert.throws(() => iterableCoder(globalWindowCoder).decode(Buffer.from('7fffffff', 'hex')), /block/);
  assert.throws(() => coder.encode('abc'), /array/);
  assert.throws(() => globalWindowCoder.encode({ start: 0, end: 1 }), /global/);
});

test('interval and windowed value coders retain full-width timestamps and pane indices', () => {
  const interval = { start: -9223372036854775n, end: -9223372036854410n };
  roundTrip(intervalWindowCoder, interval);
  const codec = windowedValueCoder(stringUtf8Coder, intervalWindowCoder);
  for (const pane of [
    { timing: 'unknown', index: 0n, onTimeIndex: 0n, isFirst: true, isLast: true },
    { timing: 'early', index: 0n, onTimeIndex: -1n, isFirst: true, isLast: false },
    { timing: 'onTime', index: 1n, onTimeIndex: 0n, isFirst: false, isLast: false },
    { timing: 'late', index: 2n, onTimeIndex: 2n, isFirst: false, isLast: true },
  ])
    roundTrip(
      codec,
      { value: 'abc', timestamp: -3n, pane, windows: [interval, { start: 4n, end: 10n }] },
      true,
    );
  assert.throws(() => intervalWindowCoder.encode({ start: 2n, end: 1n }), /span/);
  assert.throws(
    () => intervalWindowCoder.decode(Buffer.concat([Buffer.alloc(8), varIntCoder.encode(-1n)])),
    /span/,
  );
  assert.throws(() => codec.decode(Buffer.concat([Buffer.alloc(12), Buffer.of(0xf0)])), /pane/);
  assert.throws(
    () => codec.encode({ timestamp: 0n, value: '', windows: [], pane: { timing: 'bad' } }),
    /pane/,
  );
});

test('timer coder separates cleared and scheduled timers', () => {
  const codec = timerCoder(stringUtf8Coder, globalWindowCoder);
  const base = { userKey: 'u', dynamicTimerTag: 'flush', windows: [GLOBAL_WINDOW] };
  roundTrip(codec, { ...base, clearBit: true });
  roundTrip(codec, {
    ...base,
    clearBit: false,
    fireTimestamp: 22n,
    holdTimestamp: 20n,
    pane: {
      timing: 'onTime',
      index: 0n,
      onTimeIndex: 0n,
      isFirst: true,
      isLast: false,
    },
  });
});

test('outer bytes respect view offsets and compact pane flags decode default indices', () => {
  const bytes = Uint8Array.from([7, 2, 3, 9]).subarray(1, 3);
  assert.equal(roundTrip(bytesCoder, bytes), '0203');
  const windowed = windowedValueCoder(varIntCoder, globalWindowCoder);
  const row = windowed.decode(Buffer.from('8000000000000000000000010e03', 'hex'));
  assert.deepEqual(row.pane, {
    timing: 'unknown',
    index: -1n,
    onTimeIndex: 0n,
    isFirst: false,
    isLast: true,
  });
});

test('numeric iterables preserve scalar encodings at every varint width', () => {
  const edges = Array.from({ length: 9 }, (_, i) => 1n << BigInt(7 * i));
  const ints = [...edges.flatMap((x) => [x - 1n, x, x + 1n, -x]), -(1n << 63n), (1n << 63n) - 1n];
  for (const [item, values] of [
    [varIntCoder, [...ints, ...Array(4096).fill(7n), ...ints]],
    [doubleCoder, [-0, 0, Number.MIN_VALUE, Math.PI, NaN, Infinity, -Infinity]],
    [boolCoder, [true, false, false, true]],
  ]) {
    const coder = iterableCoder(item);
    const header = Buffer.alloc(4);
    header.writeInt32BE(values.length);
    const bytes = Buffer.concat([header, ...values.map((v) => item.encode(v))]);
    assert.deepEqual(coder.encode(values), bytes);
    assert.deepEqual(coder.decode(bytes), values);
    assert.throws(() => coder.decode(bytes.subarray(0, -1)), /truncated/);
    assert.throws(() => coder.encode([...values, 'bad']), /Expected/);
    assert.equal(roundTrip(coder, []), '00000000');
  }
});
