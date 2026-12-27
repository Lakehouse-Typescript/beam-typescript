import {
  checkTimestamp,
  GLOBAL_WINDOW,
  integer,
  NO_FIRING,
  type PaneInfo,
  type Window,
} from './windows.js';

export type MaybePromise<T> = T | PromiseLike<T>;
export type Values<T> = Iterable<T> | AsyncIterable<T>;
export type KV<K, V> = readonly [K, V];
export function kv<K, V>(key: K, value: V): KV<K, V> {
  return [key, value];
}

export interface TimestampedValue<T> {
  readonly kind: 'element';
  readonly value: T;
  readonly timestamp: number;
}
export type Control =
  | { readonly kind: 'watermark'; readonly timestamp: number }
  | { readonly kind: 'processingTime'; readonly timestamp: number };
export type StreamEvent<T> = TimestampedValue<T> | Control;

export interface WindowedValue<T> {
  readonly value: T;
  readonly timestamp: number;
  readonly window: Window;
  readonly pane: PaneInfo;
}
export interface Element<T> extends TimestampedValue<T> {
  readonly windows: readonly Window[];
  readonly pane: PaneInfo;
}
export type Message<T> = Element<T> | Control;

export function timestamped<T>(value: T, timestamp: number): TimestampedValue<T> {
  return { kind: 'element', value, timestamp: checkTimestamp(timestamp) };
}
export function watermark(timestamp: number): Control {
  return { kind: 'watermark', timestamp: timestamp === Infinity ? Infinity : checkTimestamp(timestamp) };
}
export function processingTime(timestamp: number): Control {
  return { kind: 'processingTime', timestamp: integer(timestamp, 'Processing time') };
}

export function element<T>(value: T, timestamp: number): Element<T> {
  return { ...timestamped(value, timestamp), windows: [GLOBAL_WINDOW], pane: NO_FIRING };
}

export function windowed<T>(item: Element<T>, window: Window): WindowedValue<T> {
  return { value: item.value, timestamp: item.timestamp, window, pane: item.pane };
}

/** A replayable sequence with an explicit event clock and a virtual processing clock. */
export class TestStream<T> implements Iterable<StreamEvent<T>> {
  readonly #events: StreamEvent<T>[] = [];
  #watermark = -Infinity;
  #clock = 0;

  add(value: T, timestamp: number): this {
    if (this.#watermark === Infinity) throw new Error('TestStream already finished');
    this.#events.push(timestamped(value, timestamp));
    return this;
  }

  advanceWatermarkTo(timestamp: number): this {
    if (timestamp <= this.#watermark) throw new RangeError('Watermarks must strictly increase');
    this.#events.push(watermark(timestamp));
    this.#watermark = timestamp;
    return this;
  }

  advanceProcessingTimeBy(duration: number): this {
    if (this.#watermark === Infinity) throw new Error('TestStream already finished');
    const next = this.#clock + integer(duration, 'Duration', 1);
    this.#events.push(processingTime(next));
    this.#clock = next;
    return this;
  }

  advanceWatermarkToInfinity(): this {
    return this.advanceWatermarkTo(Infinity);
  }
  [Symbol.iterator](): Iterator<StreamEvent<T>> {
    return this.#events[Symbol.iterator]();
  }
}
