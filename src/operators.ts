import {
  type Element,
  type MaybePromise,
  type Message,
  type Values,
  type WindowedValue,
  processingTime,
  watermark,
  windowed,
} from './events.js';
import { type Context, type Operator, type Step } from './runtime.js';
import { assignNormalized, maxTimestamp, type Window, type PaneInfo } from './windows.js';
import { structuralKey } from './keys.js';

export interface ProcessContext extends Context {
  readonly timestamp: number;
  readonly window: Window;
  readonly pane: PaneInfo;
}
export type ProcessFn<I, O> = (value: I, context: ProcessContext) => MaybePromise<Values<O> | void>;
export interface DoFn<I, O> {
  setup?(context: Context): MaybePromise<void>;
  process: ProcessFn<I, O>;
  teardown?(): MaybePromise<void>;
}

export function processElements<I, O>(factory: () => DoFn<I, O>): Operator<I, O> {
  return async (emit, context) => {
    const fn = factory();
    await fn.setup?.(context);
    return {
      async receive(msg) {
        if (msg.kind !== 'element') return emit(msg);
        for (const window of msg.windows) {
          const values = await fn.process(msg.value, {
            ...context,
            window,
            timestamp: msg.timestamp,
            pane: msg.pane,
          });
          if (values !== undefined)
            for await (const value of values) await emit({ ...msg, value, windows: [window] });
        }
      },
      async close() {
        await fn.teardown?.();
      },
    };
  };
}

export function mergeInputs<T>(size: number): Operator<T, T> {
  return (emit) => {
    const watermarks = Array<number>(size).fill(-Infinity);
    let previous = -Infinity,
      clock = 0;
    return {
      async receive(msg, port) {
        if (msg.kind === 'element') return emit(msg);
        if (msg.kind === 'processingTime') {
          if (msg.timestamp > clock) {
            clock = msg.timestamp;
            await emit(processingTime(clock));
          }
          return;
        }
        watermarks[port] = msg.timestamp;
        const next = watermarks.reduce((a, b) => Math.min(a, b));
        if (next > previous) {
          previous = next;
          await emit(watermark(next));
        }
      },
    };
  };
}

export interface KeyedView<K, V> extends Iterable<readonly [K, V]> {
  readonly size: number;
  get(key: K): V | undefined;
  has(key: K): boolean;
}

export function keyedView<K, V>(pairs: readonly (readonly [K, V])[]): KeyedView<K, V> {
  const map = new Map<string, readonly [K, V]>();
  for (const pair of pairs) {
    const code = structuralKey(pair[0]);
    if (map.has(code)) throw new Error('Map side input has duplicate keys');
    map.set(code, pair);
  }
  return {
    size: map.size,
    get: (key) => map.get(structuralKey(key))?.[1],
    has: (key) => map.has(structuralKey(key)),
    [Symbol.iterator]: () => map.values(),
  };
}

declare const sideType: unique symbol;
export class SideInput<T> {
  declare readonly [sideType]: T;
  /** @internal */
  readonly step: Step;
  /** @internal */
  readonly build: (items: readonly unknown[]) => T;
  /** @internal */
  readonly owner: object;
  /** @internal */
  constructor(owner: object, step: Step, build: (items: readonly unknown[]) => T) {
    if (!step.bounded) throw new Error('Side inputs must be bounded');
    if (step.windowing.spec.kind === 'session')
      throw new Error('Side inputs require non-merging windows');
    this.owner = owner;
    this.step = step;
    this.build = build;
  }
}

export function withSide<I, S, O>(
  view: SideInput<S>,
  fn: (value: I, side: S) => MaybePromise<O>,
): Operator<unknown, O> {
  return (emit) => {
    const buckets = new Map<number, unknown[]>();
    const ready = new Map<number, S>();
    const pending: Message<I>[] = [];
    let missing: { value: S } | undefined;
    const spec = view.step.windowing.spec;
    let complete = false;
    function lookup(window: Window): S {
      const mapped = assignNormalized(spec, maxTimestamp(window)).at(-1);
      if (!mapped) throw new Error('Main window has no matching side window');
      const id = mapped.start;
      if (!ready.has(id)) {
        const items = buckets.get(id);
        if (!items) return (missing ??= { value: view.build([]) }).value;
        ready.set(id, view.build(items));
        buckets.delete(id);
      }
      return ready.get(id)!;
    }
    async function main(msg: Message<I>) {
      if (msg.kind !== 'element') return emit(msg);
      if (spec.kind === 'global')
        return emit({ ...msg, value: await fn(msg.value, lookup(msg.windows[0]!)) });
      for (const window of msg.windows)
        await emit({ ...msg, value: await fn(msg.value, lookup(window)), windows: [window] });
    }
    return {
      sidePort: 1,
      async receive(msg, port) {
        if (port === 0) {
          if (complete) await main(msg as Message<I>);
          else pending.push(msg as Message<I>);
        } else if (msg.kind === 'element') {
          for (const { start } of msg.windows) {
            let items = buckets.get(start);
            if (!items) {
              items = [];
              buckets.set(start, items);
            }
            items.push(msg.value);
          }
        } else if (msg.kind === 'watermark' && msg.timestamp === Infinity) {
          complete = true;
          for (const item of pending) await main(item);
          pending.length = 0;
        }
      },
    };
  };
}

export async function eachWindow<T>(
  msg: Element<T>,
  receive: (item: WindowedValue<T>) => MaybePromise<void>,
): Promise<void> {
  for (const window of msg.windows) await receive(windowed(msg, window));
}
