import type { KV } from './events.js';
import { checkPair } from './keys.js';
import { GLOBAL_WINDOW, type Window } from './windows.js';

// Beam standard coder contexts: a nested variable-length value carries its own length.
class Reader {
  pos = 0;
  constructor(readonly data: Buffer) {}
  get remaining() {
    return this.data.length - this.pos;
  }
  take(size: number): Buffer {
    if (!Number.isSafeInteger(size) || size < 0 || size > this.remaining)
      throw new RangeError('Invalid length or truncated encoded value');
    this.pos += size;
    return this.data.subarray(this.pos - size, this.pos);
  }
  byte() {
    return this.take(1)[0]!;
  }
  int(): bigint {
    let byte = this.byte();
    let bits = BigInt(byte & 127);
    for (let shift = 7n; byte >= 128; shift += 7n) {
      byte = this.byte();
      if (shift === 63n && byte > 1) throw new RangeError('Varint exceeds 64 bits');
      bits |= BigInt(byte & 127) << shift;
    }
    return BigInt.asIntN(64, bits);
  }
  time() {
    return this.take(8).readBigUInt64BE() - SHIFT;
  }
}

const read = Symbol('decodeFrom');
export interface Coder<T> {
  readonly urn: string;
  readonly components: readonly Coder<unknown>[];
  encode(value: T, nested?: boolean): Uint8Array;
  decode(value: Uint8Array, nested?: boolean): T;
  [read](input: Reader, nested: boolean): T;
}

function coder<T>(
  name: string,
  encode: (value: T, nested: boolean) => Uint8Array,
  decode: (reader: Reader, nested: boolean) => T,
  components: Coder<unknown>[] = [],
): Coder<T> {
  return Object.freeze({
    urn: 'beam:coder:' + name + ':v1',
    components: Object.freeze(components),
    encode: (value: T, nested = false) => encode(value, nested),
    decode(value: Uint8Array, nested = false) {
      const input = new Reader(Buffer.from(value.buffer, value.byteOffset, value.byteLength));
      const result = decode(input, nested);
      if (input.remaining) throw new RangeError('Trailing bytes after encoded value');
      return result;
    },
    [read]: decode,
  });
}

const SHIFT = 1n << 63n;
function int(value: bigint): Buffer {
  if (typeof value !== 'bigint' || value < -SHIFT || value >= SHIFT)
    throw new RangeError('Expected a signed 64-bit bigint');
  let bits = BigInt.asUintN(64, value);
  const parts: number[] = [];
  while (bits >= 128n) {
    parts.push(128 | Number(bits & 127n));
    bits >>= 7n;
  }
  parts.push(Number(bits));
  return Buffer.from(parts);
}
function time(value: bigint): Buffer {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(value + SHIFT);
  return bytes;
}
function framed(value: Uint8Array) {
  return Buffer.concat([int(BigInt(value.length)), value]);
}

export const varIntCoder = coder<bigint>('varint', int, (r) => r.int());
export const boolCoder = coder<boolean>(
  'bool',
  (value) => {
    if (typeof value !== 'boolean') throw new TypeError('Expected a boolean');
    return Buffer.from([Number(value)]);
  },
  (r) => {
    const b = r.byte();
    if (b > 1) throw new TypeError('Invalid boolean byte');
    return Boolean(b);
  },
);
export const doubleCoder = coder<number>(
  'double',
  (value) => {
    if (typeof value !== 'number') throw new TypeError('Expected a number');
    const bytes = Buffer.alloc(8);
    bytes.writeDoubleBE(value);
    return bytes;
  },
  (r) => r.take(8).readDoubleBE(),
);

export const bytesCoder = coder<Uint8Array>(
  'bytes',
  (value, nested) => {
    if (!(value instanceof Uint8Array)) throw new TypeError('Expected bytes');
    return nested ? framed(value) : Buffer.from(value);
  },
  (r, nested) => new Uint8Array(r.take(nested ? Number(r.int()) : r.remaining)),
);

const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
export const stringUtf8Coder = coder<string>(
  'string_utf8',
  (value, nested) => {
    if (typeof value !== 'string' || !value.isWellFormed())
      throw new TypeError('Expected well-formed Unicode text');
    const encoded = Buffer.from(value, 'utf8');
    return nested ? framed(encoded) : encoded;
  },
  (r, nested) => utf8.decode(r.take(nested ? Number(r.int()) : r.remaining)),
);

export function kvCoder<K, V>(key: Coder<K>, value: Coder<V>): Coder<KV<K, V>> {
  return coder<KV<K, V>>(
    'kv',
    (pair, nested) => {
      checkPair(pair);
      return Buffer.concat([key.encode(pair[0], true), value.encode(pair[1], nested)]);
    },
    (r, nested) => [key[read](r, true), value[read](r, nested)],
    [key, value],
  );
}

export function nullableCoder<T>(item: Coder<T>): Coder<T | null> {
  return coder<T | null>(
    'nullable',
    (value, nested) =>
      value === null ? Buffer.from([0]) : Buffer.concat([Buffer.from([1]), item.encode(value, nested)]),
    (r, nested) => (boolCoder[read](r, true) ? item[read](r, nested) : null),
    [item],
  );
}

export function lengthPrefixCoder<T>(item: Coder<T>): Coder<T> {
  return coder(
    'length_prefix',
    (value: T) => framed(item.encode(value)),
    (r) => item.decode(r.take(Number(r.int()))),
    [item],
  );
}

const maxItems = 1_000_000;
export function iterableCoder<T>(item: Coder<T>): Coder<readonly T[]> {
  return coder<readonly T[]>(
    'iterable',
    (values) => {
      if (!Array.isArray(values) || values.length > maxItems)
        throw new RangeError('Expected an array of at most 1000000 items');
      const prefix = Buffer.alloc(4);
      prefix.writeInt32BE(values.length);
      const chunks: Uint8Array[] = [prefix];
      for (const value of values) chunks.push(item.encode(value, true));
      return Buffer.concat(chunks);
    },
    (r) => {
      const values: T[] = [];
      const count = r.take(4).readInt32BE();
      function block(size: number) {
        if (size < 0 || size > maxItems - values.length)
          throw new RangeError('Invalid iterable block size');
        for (let i = 0; i < size; i++) values.push(item[read](r, true));
      }
      if (count === -1) {
        for (let size = r.int(); size !== 0n; size = r.int()) block(Number(size));
      } else block(count);
      return values;
    },
    [item],
  );
}

export const globalWindowCoder = coder<Window>(
  'global_window',
  (window) => {
    if (window.start !== -Infinity || window.end !== Infinity)
      throw new TypeError('Expected the global window');
    return Buffer.alloc(0);
  },
  () => GLOBAL_WINDOW,
);

export interface WireInterval {
  readonly start: bigint;
  readonly end: bigint;
}
export const intervalWindowCoder = coder<WireInterval>(
  'interval_window',
  ({ start, end }) => {
    if (end < start) throw new RangeError('Negative window span');
    return Buffer.concat([time(end), int(end - start)]);
  },
  (r) => {
    const end = r.time(),
      span = r.int();
    if (span < 0n) throw new RangeError('Negative window span');
    return { start: end - span, end };
  },
);

export interface ShardedKey<K> {
  readonly shardId: Uint8Array;
  readonly key: K;
}
export function shardedKeyCoder<K>(item: Coder<K>): Coder<ShardedKey<K>> {
  return coder<ShardedKey<K>>(
    'sharded_key',
    (s) => Buffer.concat([bytesCoder.encode(s.shardId, true), item.encode(s.key, true)]),
    (r) => ({ shardId: bytesCoder[read](r, true), key: item[read](r, true) }),
    [item],
  );
}

const timings = ['early', 'onTime', 'late', 'unknown'] as const;
export interface WirePane {
  readonly timing: (typeof timings)[number];
  readonly isFirst: boolean;
  readonly isLast: boolean;
  readonly index: bigint;
  readonly onTimeIndex: bigint;
}

function encodePane(pane: WirePane): Buffer {
  const timing = timings.indexOf(pane.timing);
  if (timing < 0) throw new TypeError('Invalid pane timing');
  const encoding =
    (pane.index === 0n && pane.onTimeIndex === 0n) || timing === 3
      ? 0
      : pane.index === pane.onTimeIndex || timing === 0
        ? 1
        : 2;
  const flags = Number(pane.isFirst) + 2 * Number(pane.isLast) + timing * 4 + encoding * 16;
  const parts: Uint8Array[] = [Buffer.from([flags])];
  if (encoding) parts.push(int(pane.index));
  if (encoding === 2) parts.push(int(pane.onTimeIndex));
  return Buffer.concat(parts);
}

function decodePane(r: Reader): WirePane {
  const header = r.byte(),
    encoding = header >> 4;
  if (encoding > 2) throw new RangeError('Invalid pane encoding');
  const timing = timings[(header >> 2) & 3]!;
  const isFirst = !!(header & 1),
    isLast = !!(header & 2);
  const index = encoding ? r.int() : isFirst ? 0n : -1n;
  const onTimeIndex = encoding === 2 ? r.int() : timing === 'early' ? -1n : encoding ? index : 0n;
  return { timing, isFirst, isLast, index, onTimeIndex };
}

export interface WireValue<T, W> {
  readonly value: T;
  readonly windows: readonly W[];
  readonly timestamp: bigint;
  readonly pane: WirePane;
}
export function windowedValueCoder<T, W>(item: Coder<T>, window: Coder<W>): Coder<WireValue<T, W>> {
  const windows = iterableCoder(window);
  return coder<WireValue<T, W>>(
    'windowed_value',
    (v, nested) =>
      Buffer.concat([
        time(v.timestamp),
        windows.encode(v.windows, true),
        encodePane(v.pane),
        item.encode(v.value, nested),
      ]),
    (r, nested) => ({
      timestamp: r.time(),
      windows: windows[read](r, true),
      pane: decodePane(r),
      value: item[read](r, nested),
    }),
    [item, window],
  );
}

export type WireTimer<K, W> = {
  readonly userKey: K;
  readonly dynamicTimerTag: string;
  readonly windows: readonly W[];
} & (
  | { readonly clearBit: true }
  | {
      readonly clearBit: false;
      readonly fireTimestamp: bigint;
      readonly holdTimestamp: bigint;
      readonly pane: WirePane;
    }
);

export function timerCoder<K, W>(key: Coder<K>, window: Coder<W>): Coder<WireTimer<K, W>> {
  const windows = iterableCoder(window);
  return coder<WireTimer<K, W>>(
    'timer',
    (t) => {
      const parts = [
        key.encode(t.userKey, true),
        stringUtf8Coder.encode(t.dynamicTimerTag, true),
        windows.encode(t.windows, true),
        boolCoder.encode(t.clearBit),
      ];
      if (!t.clearBit) parts.push(time(t.fireTimestamp), time(t.holdTimestamp), encodePane(t.pane));
      return Buffer.concat(parts);
    },
    (r) => {
      const base = {
        userKey: key[read](r, true),
        dynamicTimerTag: stringUtf8Coder[read](r, true),
        windows: windows[read](r, true),
      };
      if (boolCoder[read](r, true)) return { ...base, clearBit: true };
      return {
        ...base,
        clearBit: false,
        fireTimestamp: r.time(),
        holdTimestamp: r.time(),
        pane: decodePane(r),
      };
    },
    [key, window],
  );
}
