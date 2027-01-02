import { addAbortListener } from 'node:events';
import { setImmediate as yieldTurn } from 'node:timers/promises';
import {
  element,
  processingTime,
  timestamped,
  watermark,
  type Message,
  type StreamEvent,
  type Values,
  type MaybePromise,
} from './events.js';
import type { Window, Windowing } from './windows.js';

export interface RunOptions {
  readonly signal?: AbortSignal;
}
export interface Distribution {
  readonly count: number;
  readonly sum: number;
  readonly min: number;
  readonly max: number;
}
export interface StepMetrics {
  readonly id: number;
  readonly name: string;
  elementsIn: number;
  elementsOut: number;
  readonly counters: Record<string, number>;
  readonly distributions: Record<string, Distribution>;
  readonly gauges: Record<string, number>;
}
export interface RunMetrics {
  readonly steps: readonly StepMetrics[];
}
export interface Context {
  readonly signal: AbortSignal;
  counter(name: string, amount?: number): void;
  distribution(name: string, sample: number): void;
  gauge(name: string, value: number): void;
}

function context(stats: StepMetrics, signal: AbortSignal): Context {
  function validate(name: string, value: number) {
    if (!name || !Number.isFinite(value))
      throw new TypeError('Metrics require a name and a finite value');
  }
  return {
    signal,
    counter(name, amount = 1) {
      validate(name, amount);
      stats.counters[name] = (stats.counters[name] ?? 0) + amount;
    },
    distribution(name, sample) {
      validate(name, sample);
      const old = stats.distributions[name];
      stats.distributions[name] = old
        ? {
            count: old.count + 1,
            sum: old.sum + sample,
            min: Math.min(old.min, sample),
            max: Math.max(old.max, sample),
          }
        : { count: 1, sum: sample, min: sample, max: sample };
    },
    gauge(name, value) {
      validate(name, value);
      stats.gauges[name] = value;
    },
  };
}

export type Source<T> = (signal: AbortSignal) => Values<StreamEvent<T>>;
export type SourceSnapshot<T> = { values: readonly T[] } | { events: readonly StreamEvent<T>[] };
export type Emit<T> = (message: Message<T>) => Promise<void>;
export interface Processor<I> {
  receive(message: Message<I>, port: number): MaybePromise<void>;
  /** Complete this bounded input before starting independent main sources. */
  readonly sidePort?: number;
  close?(): MaybePromise<void>;
}
export type Operator<I, O> = (emit: Emit<O>, context: Context) => MaybePromise<Processor<I>>;
export interface Step {
  readonly id: number;
  readonly name: string;
  readonly inputs: readonly Step[];
  readonly bounded: boolean;
  readonly windowing: Windowing;
  readonly source?: Source<unknown> | SourceSnapshot<unknown>;
  readonly tickInterval?: number;
  readonly open?: Operator<unknown, unknown>;
}
export interface PlanStep {
  readonly id: number;
  readonly name: string;
  readonly inputs: readonly number[];
  readonly bounded: boolean;
  readonly windowing: Windowing;
}

export function ancestors(roots: readonly Step[]): Step[] {
  // Set iteration includes newly added steps, even when many edges share a source.
  const visited = new Set(roots);
  for (const step of visited) {
    for (const input of step.inputs) visited.add(input);
  }
  return [...visited].sort((a, b) => a.id - b.id);
}

export function explain(roots: readonly Step[]): PlanStep[] {
  return ancestors(roots).map(({ id, name, inputs, bounded, windowing }) => ({
    id,
    name,
    inputs: inputs.map((s) => s.id),
    bounded,
    windowing,
  }));
}

export class PipelineError extends Error {
  constructor(
    readonly step: string,
    readonly stepId: number,
    cause: unknown,
  ) {
    super(
      'Step ' +
        stepId +
        ' (' +
        step +
        ') failed: ' +
        (cause instanceof Error ? cause.message : String(cause)),
      { cause },
    );
    this.name = 'PipelineError';
  }
}

function wrap(step: Step, error: unknown, signal: AbortSignal): unknown {
  if (signal.aborted) return signal.reason;
  return error instanceof PipelineError ? error : new PipelineError(step.name, step.id, error);
}

interface RunningStep {
  emit: Emit<unknown>;
  children: Array<(msg: Message<unknown>) => Promise<void>>;
}
export type Receiver<T> = (msg: Message<T>) => MaybePromise<void>;

// A single element can visit 100,000 windows without emitting anything. Give timers
// a turn even when neither the source nor the output advances during that work.
export async function eachWindow(
  windows: readonly Window[],
  signal: AbortSignal | undefined,
  visit: (window: Window) => MaybePromise<void>,
): Promise<void> {
  for (let i = 0; i < windows.length; i++) {
    if (i > 0 && i % 1024 === 0) {
      await yieldTurn();
    }
    signal?.throwIfAborted();
    await visit(windows[i]!);
  }
}

function advance(
  reader: { watermark: number; clock: number },
  event: StreamEvent<unknown>,
): Message<unknown> {
  if (reader.watermark === Infinity) throw new RangeError('Event after final watermark');
  switch (event.kind) {
    case 'element':
      return element(event.value, event.timestamp);
    case 'watermark':
      if (event.timestamp <= reader.watermark) throw new RangeError('Watermarks must strictly increase');
      reader.watermark = event.timestamp;
      return watermark(event.timestamp);
    case 'processingTime':
      if (event.timestamp < reader.clock) throw new RangeError('Processing time cannot move backwards');
      reader.clock = event.timestamp;
      return processingTime(event.timestamp);
    default:
      throw new TypeError('Invalid stream event');
  }
}

// One pending read per source. A single completion queue avoids growing a chain of
// Promise.race callbacks on an idle source while another keeps producing.
async function pump(
  sources: Map<Step, RunningStep>,
  signal: AbortSignal,
  controller: AbortController,
): Promise<void> {
  signal.throwIfAborted();
  // A single snapshot has no competing readers or wall-clock ticks to multiplex.
  if (sources.size === 1) {
    const [step, live] = sources.entries().next().value!;
    const source = step.source!;
    if (typeof source !== 'function') {
      try {
        const reader = { watermark: -Infinity, clock: 0 };
        const size = 'events' in source ? source.events.length : source.values.length;
        for (let i = 0; i < size; ++i) {
          if ((i + 1) % 1024 === 0) await yieldTurn();
          signal.throwIfAborted();
          await live.emit(
            'events' in source ? advance(reader, source.events[i]!) : element(source.values[i], 0),
          );
        }
        signal.throwIfAborted();
        if (reader.watermark !== Infinity) await live.emit(watermark(Infinity));
      } catch (error) {
        throw wrap(step, error, signal);
      }
      return;
    }
  }
  type Reader = {
    step: Step;
    emit: Emit<unknown>;
    iterator: AsyncIterator<StreamEvent<unknown>>;
    watermark: number;
    clock: number;
    pending: boolean;
    done: boolean;
    tickPending: boolean;
    interval?: NodeJS.Timeout;
  };
  type Completion = { reader: Reader } & (
    { result: IteratorResult<StreamEvent<unknown>> } | { error: unknown } | { tick: true }
  );
  const started = performance.now();
  const readers: Reader[] = [];
  const queue: Completion[] = [];
  let wake: (() => void) | undefined;
  const notify = () => wake?.();
  const enqueue = (item: Completion) => {
    queue.push(item);
    notify();
  };
  function pull(reader: Reader) {
    reader.pending = true;
    void reader.iterator.next().then(
      (result) => enqueue({ reader, result }),
      (error) => enqueue({ reader, error }),
    );
  }
  function* snapshot(items: readonly unknown[]) {
    for (const value of items) yield timestamped(value, 0);
  }
  async function* iterate(step: Step) {
    const source = step.source!;
    yield* typeof source === 'function'
      ? source(signal)
      : 'events' in source
        ? source.events
        : snapshot(source.values);
  }
  signal.addEventListener('abort', notify, { once: true });
  try {
    for (const [step, { emit }] of sources) {
      const reader: Reader = {
        step,
        emit,
        iterator: iterate(step),
        watermark: -Infinity,
        clock: 0,
        pending: false,
        done: false,
        tickPending: false,
      };
      if (step.tickInterval !== undefined) {
        reader.interval = setInterval(() => {
          if (!reader.tickPending) {
            reader.tickPending = true;
            enqueue({ reader, tick: true });
          }
        }, step.tickInterval);
      }
      readers.push(reader);
      pull(reader);
    }
    let active = readers.length,
      turn = 0;
    while (active > 0) {
      // Give I/O and AbortSignal timers a turn even with a synchronous infinite iterable.
      if (++turn % 1024 === 0) await yieldTurn();
      signal.throwIfAborted();
      if (!queue.length)
        await new Promise<void>((resolve) => {
          wake = resolve;
        });
      wake = undefined;
      signal.throwIfAborted();
      const item = queue.shift()!;
      const { reader } = item;
      try {
        if ('tick' in item) {
          reader.tickPending = false;
          if (!reader.done) {
            const now = Math.floor(performance.now() - started);
            if (now > reader.clock) {
              reader.clock = now;
              await reader.emit(processingTime(now));
            }
          }
          continue;
        }
        reader.pending = false;
        if ('error' in item) throw item.error;
        if (item.result.done) {
          reader.done = true;
          clearInterval(reader.interval);
          active--;
          if (reader.watermark !== Infinity) await reader.emit(watermark(Infinity));
          continue;
        }
        await reader.emit(advance(reader, item.result.value));
        signal.throwIfAborted();
        pull(reader);
      } catch (error) {
        throw wrap(reader.step, error, signal);
      }
    }
  } catch (error) {
    // Source finalizers can depend on this signal to release a pending read.
    controller.abort(error);
    throw error;
  } finally {
    signal.removeEventListener('abort', notify);
    for (const r of readers)
      if (!r.done) {
        clearInterval(r.interval);
        const closed = r.iterator.return?.().catch(() => undefined);
        if (!r.pending) await closed;
      }
  }
}

export async function execute(
  targets: readonly (readonly [Step, Receiver<unknown>])[],
  options: RunOptions,
): Promise<RunMetrics> {
  const parent = options.signal;
  parent?.throwIfAborted();
  const controller = new AbortController();
  // Forward cancellation once. Every input, operator and receiver checks this local signal.
  const signal = controller.signal;
  const subscription = parent && addAbortListener(parent, () => controller.abort(parent.reason));
  const graph = new Map<Step, RunningStep>();
  const sources = new Map<Step, RunningStep>();
  const opened: Array<[Step, Processor<unknown>]> = [];
  const steps: StepMetrics[] = [];
  let failure: { error: unknown } | undefined;
  try {
    for (const step of ancestors(targets.map(([s]) => s))) {
      const stats: StepMetrics = {
        id: step.id,
        name: step.name,
        elementsIn: 0,
        elementsOut: 0,
        counters: Object.create(null),
        distributions: Object.create(null),
        gauges: Object.create(null),
      };
      steps.push(stats);
      const live: RunningStep = {
        children: [],
        async emit(msg) {
          signal.throwIfAborted();
          if (msg.kind === 'element' && ++stats.elementsOut % 4096 === 0 && !step.source) {
            await yieldTurn();
            signal.throwIfAborted();
          }
          for (const send of live.children) await send(msg);
        },
      };
      graph.set(step, live);
      if (step.source) sources.set(step, live);
      else {
        try {
          const processor = await step.open!(live.emit, context(stats, signal));
          opened.push([step, processor]);
          step.inputs.forEach((input, port) => {
            graph.get(input)!.children.push(async (msg) => {
              signal.throwIfAborted();
              if (msg.kind === 'element') stats.elementsIn++;
              try {
                await processor.receive(msg, port);
              } catch (error) {
                throw wrap(step, error, signal);
              }
            });
          });
        } catch (error) {
          throw wrap(step, error, signal);
        }
      }
    }
    for (const [step, receive] of targets)
      graph.get(step)!.children.push(async (msg) => {
        await receive(msg);
      });
    const sideRoots: Step[] = [];
    for (const [step, op] of opened)
      if (op.sidePort !== undefined) sideRoots.push(step.inputs[op.sidePort]!);
    if (sideRoots.length) {
      const first = new Map<Step, RunningStep>();
      for (const source of ancestors(sideRoots))
        if (sources.has(source)) {
          first.set(source, sources.get(source)!);
          sources.delete(source);
        }
      await pump(first, signal, controller);
    }
    await pump(sources, signal, controller);
    signal.throwIfAborted();
  } catch (error) {
    failure = { error };
    controller.abort(error);
  } finally {
    for (const [step, processor] of opened.reverse()) {
      try {
        await processor.close?.();
      } catch (error) {
        failure ??= { error: wrap(step, error, signal) };
      }
    }
    subscription?.[Symbol.dispose]();
  }
  if (failure) throw failure.error;
  return { steps };
}

export function isPipelineError(error: unknown): error is PipelineError {
  return error instanceof PipelineError;
}
