import type { PCollection } from './pipeline.js';
import type { RunMetrics, RunOptions } from './runtime.js';

export type Run<T> = (receive: (value: T) => Promise<void>, options: RunOptions) => Promise<RunMetrics>;

export function iterate<T>(run: Run<T>, options: RunOptions): AsyncGenerator<T, RunMetrics, void> {
  const controller = new AbortController();
  const stream = handoffs(run, controller, options);
  // A generator queues return and throw behind a pending next. Wake an idle source first.
  const close = stream.return.bind(stream);
  const fail = stream.throw.bind(stream);
  stream.return = (value) => {
    controller.abort();
    return close(value);
  };
  stream.throw = (reason) => {
    controller.abort(reason);
    return fail(reason);
  };
  return stream;
}

/** Acknowledge each item only when the consumer asks for another one. */
async function* handoffs<T>(
  run: Run<T>,
  controller: AbortController,
  options: RunOptions,
): AsyncGenerator<T, RunMetrics, void> {
  type Handoff = { value: T } | { metrics: RunMetrics } | { error: unknown };
  const signal = options.signal
    ? AbortSignal.any([controller.signal, options.signal])
    : controller.signal;
  let next = Promise.withResolvers<Handoff>();
  let resume: (() => void) | undefined;
  const release = () => resume?.();
  signal.addEventListener('abort', release, { once: true });
  const finished = run(
    (value) => {
      signal.throwIfAborted();
      return new Promise<void>((ack) => {
        resume = ack;
        next.resolve({ value });
      });
    },
    { signal },
  ).then(
    (metrics) => next.resolve({ metrics }),
    (error) => next.resolve({ error }),
  );
  try {
    while (true) {
      const current = await next.promise;
      if ('error' in current) throw current.error;
      if ('metrics' in current) return current.metrics;
      signal.throwIfAborted();
      yield current.value;
      signal.throwIfAborted();
      next = Promise.withResolvers<Handoff>();
      release();
      resume = undefined;
    }
  } finally {
    controller.abort();
    signal.removeEventListener('abort', release);
    await finished;
  }
}

/** Bridge a pull-based writer to the runner, including cancellation when the writer exits early. */
export async function consume<T, R>(
  input: PCollection<T> | Run<T>,
  options: RunOptions,
  write: (rows: AsyncIterable<T>) => Promise<R>,
): Promise<{ result: R; metrics: RunMetrics }> {
  let metrics: RunMetrics | undefined;
  async function* rows() {
    metrics = yield* typeof input === 'function' ? iterate(input, options) : input.iterate(options);
  }
  const stream = rows();
  try {
    const result = await write(stream);
    if (!metrics) throw new Error('The writer returned before consuming the pipeline');
    return { result, metrics };
  } finally {
    await stream.return(undefined);
  }
}
