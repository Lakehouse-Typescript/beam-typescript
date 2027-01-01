import { count, toList, type CombineFn } from './combine.js';
import {
  kv,
  timestamped,
  watermark,
  TestStream,
  windowed,
  type KV,
  type StreamEvent,
  type MaybePromise,
  type Values,
  type WindowedValue,
} from './events.js';
import { iterate } from './iterate.js';
import { aggregate } from './group.js';
import { checkPair } from './keys.js';
import {
  keyedView,
  mergeInputs,
  processElements,
  SideInput,
  withSide,
  type DoFn,
  type KeyedView,
  type ProcessFn,
} from './operators.js';
import {
  eachWindow,
  execute,
  explain,
  type Operator,
  type PlanStep,
  type Receiver,
  type RunMetrics,
  type RunOptions,
  type Source,
  type SourceSnapshot,
  type Step,
} from './runtime.js';
import { stateful, type StatefulFn } from './state.js';
import {
  assignNormalized,
  checkTimestamp,
  globalWindows,
  integer,
  MAX_TIMESTAMP,
  windowing,
  type Windowing,
  type WindowOptions,
  type WindowSpec,
} from './windows.js';

export type { Source };
export type Transform<I, O> = (input: PCollection<I>) => O;
export type SourceFactory<T> = (signal: AbortSignal) => Values<T>;
export interface LiveOptions<T> {
  readonly timestamp: (value: T) => number;
  /** Delay the event watermark behind the highest timestamp seen. */
  readonly watermarkLag?: number;
  /** How often to advance real processing time, including while the source is idle. */
  readonly tickInterval?: number;
}
type ElementOf<C> = C extends PCollection<infer T> ? T : never;
export type Collected<C> = { [P in keyof C]: C[P] extends PCollection<infer T> ? T[] : never };
export interface RunResult<C> {
  readonly values: Collected<C>;
  readonly metrics: RunMetrics;
}
export interface Failure<T> {
  readonly input: T;
  readonly error: unknown;
}
export interface CoGroup<L, R> {
  readonly left: L[];
  readonly right: R[];
}

function validateGrouping(step: Step) {
  if (!step.bounded && step.windowing.spec.kind === 'global' && !step.windowing.early)
    throw new Error('Unbounded global grouping requires a window or early trigger');
}
function compatible(left: Step, right: Step) {
  if (JSON.stringify(left.windowing) !== JSON.stringify(right.windowing))
    throw new Error('Inputs require compatible windowing strategies');
}

export class Pipeline {
  #next = 0;
  #source<T>(
    name: string,
    source: Source<T> | SourceSnapshot<T>,
    bounded: boolean,
    tickInterval?: number,
  ): PCollection<T> {
    return PCollection.build<T>(this, {
      id: this.#next++,
      name,
      inputs: [],
      source,
      bounded,
      ...(tickInterval !== undefined && { tickInterval }),
      windowing: windowing(globalWindows()),
    });
  }

  /** Snapshot the input sequence now. User values are treated as immutable. */
  create<T>(values: Iterable<T>): PCollection<T> {
    return this.#source('Create', { values: Array.from(values) }, true);
  }

  /** Open a fresh finite iterable on each execution. */
  from<T>(factory: SourceFactory<T>, name = 'Read'): PCollection<T> {
    return this.#source(
      name,
      async function* (signal) {
        for await (const value of factory(signal)) yield timestamped(value, 0);
      },
      true,
    );
  }

  /** Replay an event sequence or open a fresh source on each run. Completion sends a final watermark. */
  stream<T>(
    source: Source<T> | TestStream<T> | readonly StreamEvent<T>[],
    name = 'Stream',
  ): PCollection<T> {
    if (typeof source === 'function') return this.#source(name, source, false);
    if (!(source instanceof TestStream || Array.isArray(source)))
      throw new TypeError('Invalid stream source');
    return this.#source<T>(name, { events: [...source] }, false);
  }

  live<T>(factory: SourceFactory<T>, options: LiveOptions<T>): PCollection<T> {
    const { timestamp, watermarkLag = 0, tickInterval = 100 } = options;
    integer(watermarkLag, 'Watermark lag');
    integer(tickInterval, 'Tick interval', 1);
    if (tickInterval > 2147483647) throw new RangeError('Tick interval exceeds the timer range');
    return this.#source(
      'Live',
      async function* (signal) {
        let previous = -Infinity;
        for await (const value of factory(signal)) {
          const event = timestamped(value, timestamp(value));
          yield event;
          const next = Math.max(-MAX_TIMESTAMP, event.timestamp - watermarkLag);
          if (next > previous) {
            previous = next;
            yield watermark(next);
          }
        }
      },
      false,
      tickInterval,
    );
  }

  apply<R>(transform: (pipeline: Pipeline) => R): R {
    return transform(this);
  }

  /** @internal */
  derive<I, O>(
    name: string,
    inputs: readonly Step[],
    open: Operator<I, O>,
    strategy: Windowing = inputs[0]!.windowing,
  ): PCollection<O> {
    const step: Step = {
      id: this.#next++,
      name,
      inputs,
      open: open as Operator<unknown, unknown>,
      bounded: inputs.every((i) => i.bounded),
      windowing: strategy,
    };
    return PCollection.build<O>(this, step);
  }

  flatten<T>(inputs: readonly PCollection<T>[]): PCollection<T>;
  flatten<C extends readonly PCollection<unknown>[]>(inputs: C): PCollection<ElementOf<C[number]>>;
  flatten<T>(inputs: readonly PCollection<T>[]): PCollection<T> {
    if (!inputs.length) return this.create<T>([]);
    const steps = inputs.map((input) => this.owned(input));
    for (const step of steps) compatible(steps[0]!, step);
    return this.derive('Flatten', steps, mergeInputs<T>(steps.length));
  }

  /** @internal */
  owned<T>(input: PCollection<T>): Step {
    if (input.pipeline !== this) throw new Error('All inputs must belong to the same pipeline');
    return input.step;
  }

  /** Collect several branches in one traversal. Only their dependencies run. */
  async run<C extends Record<string, PCollection<unknown>>>(
    outputs: C,
    options: RunOptions = {},
  ): Promise<RunResult<C>> {
    const values = Object.create(null) as Record<string, unknown[]>;
    const targets = Object.entries(outputs).map(([name, input]) => {
      const bucket: unknown[] = (values[name] = []);
      const receive: Receiver<unknown> = (msg) => {
        if (msg.kind === 'element') bucket.push(msg.value);
      };
      return [this.owned(input), receive] as const;
    });
    const metrics = await execute(targets, options);
    return { values: values as Collected<C>, metrics };
  }
}

export class PCollection<T> implements AsyncIterable<T> {
  readonly pipeline: Pipeline;
  /** @internal */
  readonly step: Step;
  private constructor(pipeline: Pipeline, step: Step) {
    this.pipeline = pipeline;
    this.step = step;
  }
  /** @internal */
  static build<T>(pipeline: Pipeline, step: Step): PCollection<T> {
    return new PCollection<T>(pipeline, step);
  }
  get bounded(): boolean {
    return this.step.bounded;
  }
  get windowing(): Windowing {
    return this.step.windowing;
  }
  explain(): PlanStep[] {
    return explain([this.step]);
  }
  apply<R>(transform: Transform<T, R>): R {
    return transform(this);
  }

  #next<O>(name: string, operator: Operator<T, O>, strategy = this.windowing): PCollection<O> {
    return this.pipeline.derive(name, [this.step], operator, strategy);
  }

  map<O>(fn: (value: T) => MaybePromise<O>, name = 'Map'): PCollection<O> {
    return this.#next<O>(name, (emit) => ({
      async receive(msg) {
        if (msg.kind !== 'element') return emit(msg);
        await emit({ ...msg, value: await fn(msg.value) });
      },
    }));
  }

  flatMap<O>(fn: (value: T) => MaybePromise<Values<O>>, name = 'FlatMap'): PCollection<O> {
    return this.#next<O>(name, (emit) => ({
      async receive(msg) {
        if (msg.kind !== 'element') return emit(msg);
        for await (const value of await fn(msg.value)) await emit({ ...msg, value });
      },
    }));
  }

  filter<S extends T>(test: (value: T) => value is S, name?: string): PCollection<S>;
  filter(test: (value: T) => MaybePromise<boolean>, name?: string): PCollection<T>;
  filter(test: (value: T) => MaybePromise<boolean>, name = 'Filter'): PCollection<T> {
    return this.#next<T>(name, (emit) => ({
      async receive(msg) {
        if (msg.kind !== 'element' || (await test(msg.value))) await emit(msg);
      },
    }));
  }

  parDo<O>(process: ProcessFn<T, O>, name = 'ParDo'): PCollection<O> {
    return this.doFn(() => ({ process }), name);
  }

  doFn<O>(factory: () => DoFn<T, O>, name = 'ParDo'): PCollection<O> {
    return this.#next(name, processElements(factory));
  }

  tryMap<O>(
    fn: (value: T) => MaybePromise<O>,
    name = 'TryMap',
  ): { output: PCollection<O>; errors: PCollection<Failure<T>> } {
    type Attempt = { ok: true; value: O } | { ok: false; failure: Failure<T> };
    const attempts = this.map<Attempt>(async (input) => {
      try {
        return { ok: true, value: await fn(input) };
      } catch (error) {
        return { ok: false, failure: { input, error } };
      }
    }, name);
    return {
      output: attempts.flatMap<O>((a) => (a.ok ? [a.value] : []), 'Success'),
      errors: attempts.flatMap((a) => (a.ok ? [] : [a.failure]), 'Failures'),
    };
  }

  partition(size: number, select: (value: T, partitions: number) => number): PCollection<T>[] {
    integer(size, 'Partition count', 1);
    const routed = this.map((value) => {
      const index = integer(select(value, size), 'Partition index');
      if (index >= size) throw new RangeError('Partition index out of range');
      return { value, index };
    }, 'Partition');
    return Array.from({ length: size }, (_, i) =>
      routed.flatMap<T>((a) => (a.index === i ? [a.value] : []), 'Partition ' + i),
    );
  }

  flatten<C extends readonly PCollection<unknown>[]>(
    ...others: C
  ): PCollection<T | ElementOf<C[number]>>;
  flatten(...others: PCollection<unknown>[]): PCollection<unknown> {
    return this.pipeline.flatten([this, ...others]);
  }

  withTimestamps(fn: (value: T) => number): PCollection<T> {
    return this.#next<T>('WithTimestamps', (emit) => ({
      async receive(msg) {
        if (msg.kind !== 'element') return emit(msg);
        await emit({ ...msg, timestamp: checkTimestamp(fn(msg.value)) });
      },
    }));
  }

  windowInto(spec: WindowSpec, options: WindowOptions = {}): PCollection<T> {
    const strategy = windowing(spec, { allowedLateness: this.windowing.allowedLateness, ...options });
    return this.#next<T>(
      'WindowInto',
      (emit) => ({
        async receive(msg) {
          if (msg.kind !== 'element') return emit(msg);
          const windows = assignNormalized(strategy.spec, msg.timestamp);
          if (windows.length) await emit({ ...msg, windows });
        },
      }),
      strategy,
    );
  }

  withWindow(): PCollection<WindowedValue<T>> {
    return this.#next<WindowedValue<T>>('ReifyWindow', (emit) => ({
      async receive(msg) {
        if (msg.kind !== 'element') return emit(msg);
        for (const window of msg.windows)
          await emit({ ...msg, value: windowed(msg, window), windows: [window] });
      },
    }));
  }

  keyBy<K>(select: (value: T) => K): PCollection<KV<K, T>> {
    return this.map((v) => kv(select(v), v), 'KeyBy');
  }
  keys<K, V>(this: PCollection<KV<K, V>>): PCollection<K> {
    return this.map((pair) => {
      checkPair(pair);
      return pair[0];
    }, 'Keys');
  }
  values<K, V>(this: PCollection<KV<K, V>>): PCollection<V> {
    return this.map((pair) => {
      checkPair(pair);
      return pair[1];
    }, 'Values');
  }
  mapValues<K, V, O>(
    this: PCollection<KV<K, V>>,
    fn: (value: V, key: K) => MaybePromise<O>,
  ): PCollection<KV<K, O>> {
    return this.map(async (pair) => {
      checkPair(pair);
      return kv(pair[0], await fn(pair[1], pair[0]));
    }, 'MapValues');
  }

  groupBy<F extends keyof T>(field: F): PCollection<KV<T[F], T[]>>;
  groupBy<K>(select: (value: T) => K): PCollection<KV<K, T[]>>;
  groupBy<K>(select: keyof T | ((value: T) => K)): PCollection<KV<unknown, T[]>> {
    return this.keyBy((value) =>
      typeof select === 'function' ? select(value) : value[select],
    ).groupByKey();
  }

  groupByKey<K, V>(this: PCollection<KV<K, V>>): PCollection<KV<K, V[]>> {
    validateGrouping(this.step);
    return this.#next('GroupByKey', aggregate<K, V, V[], V[]>(this.windowing, toList<V>()));
  }

  combinePerKey<K, V, A, O>(
    this: PCollection<KV<K, V>>,
    fn: CombineFn<NoInfer<V>, A, O>,
  ): PCollection<KV<K, O>> {
    validateGrouping(this.step);
    return this.#next('CombinePerKey', aggregate<K, V, A, O>(this.windowing, fn));
  }

  combineGlobally<A, O>(
    fn: CombineFn<T, A, O>,
    options: { emitDefault?: boolean } = {},
  ): PCollection<O> {
    validateGrouping(this.step);
    const global = this.windowing.spec.kind === 'global';
    const withDefault = options.emitDefault ?? (global && this.bounded);
    if (withDefault && !global) throw new Error('A default result requires global windows');
    const keyed = this.map((value) => kv(null, value), 'GlobalKey');
    return keyed
      .#next(
        'CombineGlobally',
        aggregate<null, T, A, O>(this.windowing, fn, withDefault ? { key: null } : undefined),
      )
      .values();
  }
  count(): PCollection<number> {
    return this.combineGlobally(count());
  }
  countPerElement(): PCollection<KV<T, number>> {
    return this.keyBy((v) => v).combinePerKey(count());
  }
  distinct(): PCollection<T> {
    const counts = this.countPerElement();
    // An early firing can leave an empty discarding pane at the window boundary.
    const mayBeEmpty = this.windowing.early && this.windowing.accumulation === 'discarding';
    return (mayBeEmpty ? counts.filter(([, n]) => n > 0) : counts).keys();
  }

  coGroupByKey<K, L, R>(
    this: PCollection<KV<K, L>>,
    other: PCollection<KV<NoInfer<K>, R>>,
  ): PCollection<KV<K, CoGroup<L, R>>> {
    this.pipeline.owned(other);
    compatible(this.step, other.step);
    type Tagged = { side: 'left'; value: L } | { side: 'right'; value: R };
    const left = this.mapValues<K, L, Tagged>((value) => ({ side: 'left', value }));
    const right = other.mapValues<K, R, Tagged>((value) => ({ side: 'right', value }));
    return left
      .flatten(right)
      .groupByKey()
      .mapValues((items) => {
        const result: CoGroup<L, R> = { left: [], right: [] };
        for (const item of items) {
          if (item.side === 'left') result.left.push(item.value);
          else result.right.push(item.value);
        }
        return result;
      });
  }

  join<K, L, R>(
    this: PCollection<KV<K, L>>,
    other: PCollection<KV<NoInfer<K>, R>>,
    mode?: 'inner',
  ): PCollection<KV<K, readonly [L, R]>>;
  join<K, L, R>(
    this: PCollection<KV<K, L>>,
    other: PCollection<KV<NoInfer<K>, R>>,
    mode: 'left' | 'right' | 'full',
  ): PCollection<KV<K, readonly [L | undefined, R | undefined]>>;
  join<K, L, R>(
    this: PCollection<KV<K, L>>,
    other: PCollection<KV<NoInfer<K>, R>>,
    mode: 'inner' | 'left' | 'right' | 'full' = 'inner',
  ): PCollection<KV<K, readonly [L | undefined, R | undefined]>> {
    if (!['inner', 'left', 'right', 'full'].includes(mode)) throw new TypeError('Invalid join mode');
    return this.coGroupByKey(other).flatMap(function* ([key, { left, right }]) {
      if (left.length && right.length) {
        for (const l of left) for (const r of right) yield kv(key, [l, r] as const);
      } else if (mode === 'left' || mode === 'full') {
        for (const l of left) yield kv(key, [l, undefined] as const);
      }
      if (!left.length && (mode === 'right' || mode === 'full'))
        for (const r of right) yield kv(key, [undefined, r] as const);
    }, 'Join');
  }

  asList(): SideInput<readonly T[]> {
    return new SideInput(this.pipeline, this.step, (items) => Object.freeze(items) as readonly T[]);
  }

  asSingleton(...fallback: [] | [T]): SideInput<T> {
    return new SideInput(this.pipeline, this.step, (items) => {
      if (!items.length && fallback.length) return fallback[0];
      if (items.length !== 1)
        throw new Error('Singleton side input expected one element, got ' + items.length);
      return items[0] as T;
    });
  }

  asMap<K, V>(this: PCollection<KV<K, V>>): SideInput<KeyedView<K, V>> {
    return new SideInput(this.pipeline, this.step, (items) => {
      for (const pair of items) checkPair(pair);
      return keyedView(items as readonly KV<K, V>[]);
    });
  }

  mapWithSideInput<S, O>(
    side: SideInput<S>,
    fn: (value: T, side: S) => MaybePromise<O>,
  ): PCollection<O> {
    if (this.pipeline !== side.owner) throw new Error('Side input must belong to the same pipeline');
    return this.pipeline.derive('SideInput', [this.step, side.step], withSide(side, fn));
  }

  stateful<K, V, S, O>(
    this: PCollection<KV<K, V>>,
    fn: StatefulFn<K, V, S, O>,
    name = 'StatefulParDo',
  ): PCollection<O> {
    return this.#next(name, stateful(this.windowing, fn));
  }

  iterate(options: RunOptions = {}): AsyncGenerator<T, RunMetrics, void> {
    return iterate((receive, run) => this.forEach(receive, run), options);
  }

  /** Pull each element once, alongside the output watermarks and processing clock. */
  iterateEvents(options: RunOptions = {}): AsyncGenerator<StreamEvent<T>, RunMetrics, void> {
    return iterate((receive, run) => {
      const forward: Receiver<T> = (msg) =>
        receive(msg.kind === 'element' ? timestamped(msg.value, msg.timestamp) : { ...msg });
      return execute([[this.step, forward as Receiver<unknown>]], run);
    }, options);
  }

  /** Pull one pane at a time with its event-time window, timestamp and trigger metadata. */
  iterateWindowed(options: RunOptions = {}): AsyncGenerator<WindowedValue<T>, RunMetrics, void> {
    return iterate((receive, run) => this.forEachWindowed(receive, run), options);
  }

  [Symbol.asyncIterator](): AsyncGenerator<T, RunMetrics, void> {
    return this.iterate();
  }

  async collect(options: RunOptions = {}): Promise<T[]> {
    const result: T[] = [];
    await this.forEach((value) => {
      result.push(value);
    }, options);
    return result;
  }

  async collectWindowed(options: RunOptions = {}): Promise<WindowedValue<T>[]> {
    const result: WindowedValue<T>[] = [];
    await this.forEachWindowed((value) => {
      result.push(value);
    }, options);
    return result;
  }

  forEach(fn: (value: T) => MaybePromise<void>, options: RunOptions = {}): Promise<RunMetrics> {
    const receive: Receiver<T> = (msg) => {
      if (msg.kind === 'element') return fn(msg.value);
    };
    return execute([[this.step, receive as Receiver<unknown>]], options);
  }

  forEachWindowed(
    fn: (value: WindowedValue<T>) => MaybePromise<void>,
    options: RunOptions = {},
  ): Promise<RunMetrics> {
    const receive: Receiver<T> = (msg) =>
      msg.kind === 'element'
        ? eachWindow(msg.windows, options.signal, (window) => fn(windowed(msg, window)))
        : undefined;
    return execute([[this.step, receive as Receiver<unknown>]], options);
  }
}
