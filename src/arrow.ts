import { addAbortListener } from 'node:events';
import { createReadStream } from 'node:fs';
import * as arrow from 'arrow-typescript';
import { atomicWrite, type WriteOptions } from './atomic.js';
import { consume, type Run } from './iterate.js';
import type { PCollection, Pipeline, Transform } from './pipeline.js';
import { localRanges, type RangeSource } from './range.js';
import type { RunMetrics } from './runtime.js';

export type { RangeSource } from './range.js';
export type ArrowRow = arrow.Row;
type Bytes = Uint8Array | ArrayBuffer;
type Stream = AsyncIterable<Uint8Array> | Iterable<Uint8Array> | ReadableStream<Uint8Array>;
type File =
  | RangeSource
  | {
      readonly size: number;
      readAt(offset: number, length: number, signal?: AbortSignal): Uint8Array | Promise<Uint8Array>;
    };
type Source<T> = T | ((signal: AbortSignal) => T | Promise<T>);
type StreamOptions = arrow.IPCReadOptions & { requireEndMarker?: boolean };
type ReadOptions = Omit<arrow.IPCFileReadOptions, 'signal'> &
  StreamOptions & { format: 'stream' | 'file' };

export interface ArrowWriteOptions extends arrow.IPCWriteOptions, WriteOptions {
  /** Maximum rows per IPC record batch. Defaults to 1024. */
  readonly batchSize?: number;
}

async function* fileBatches(
  input: File | Bytes,
  options: ReadOptions,
  signal: AbortSignal,
): AsyncGenerator<arrow.RecordBatch> {
  const source = input instanceof ArrayBuffer ? new Uint8Array(input) : input;
  const settings = { ...options, signal };
  const file = await arrow.openIPCFileAsync(
    {
      size: source instanceof Uint8Array ? source.byteLength : source.size,
      async readAt(offset, length) {
        signal.throwIfAborted();
        if (source instanceof Uint8Array) return source.subarray(offset, offset + length);
        try {
          if ('readRange' in source) return await source.readRange(offset, length, signal);
          return await source.readAt(offset, length, signal);
        } finally {
          signal.throwIfAborted();
        }
      },
    },
    settings,
  );
  for (let i = 0; i < file.numRecordBatches; i++) {
    signal.throwIfAborted();
    yield await file.readBatch(i);
  }
}

interface StreamReader {
  batches: AsyncGenerator<arrow.RecordBatch>;
  close(): Promise<void>;
}

const openFiniteStream = (
  arrow as {
    openIPCStream?: (
      input: AsyncIterable<Uint8Array>,
      settings: StreamOptions & { signal: AbortSignal },
    ) => Promise<StreamReader>;
  }
).openIPCStream;

// Own only this iteration. Snapshots can be opened again on the next Beam run.
async function* streamChunks(
  input: Stream | Bytes | string,
  signal: AbortSignal,
): AsyncGenerator<Uint8Array> {
  if (typeof input === 'string') {
    yield* createReadStream(input, { signal });
    return;
  }
  if (input instanceof Uint8Array || input instanceof ArrayBuffer) {
    yield input instanceof Uint8Array ? input : new Uint8Array(input);
    return;
  }
  const reader = 'getReader' in input ? input.getReader() : undefined;
  const iterator =
    'getReader' in input
      ? undefined
      : Symbol.asyncIterator in input
        ? input[Symbol.asyncIterator]()
        : input[Symbol.iterator]();
  let finished = false;
  async function close() {
    if (finished) return;
    finished = true;
    if (reader) await reader.cancel(signal.reason);
    else await iterator?.return?.();
  }
  const subscription = addAbortListener(signal, () => {
    void close().catch(() => {});
  });
  try {
    while (true) {
      signal.throwIfAborted();
      const part = await (reader ? reader.read() : iterator!.next());
      signal.throwIfAborted();
      if (part.done) {
        finished = true;
        return;
      }
      if (!(part.value instanceof Uint8Array)) throw new TypeError('Expected Arrow IPC byte chunks');
      // The finite reader owns selected buffers. Older readers borrow input
      // chunks that a producer may refill while dictionaries are still live.
      if (part.value.byteLength) yield openFiniteStream ? part.value : Uint8Array.from(part.value);
    }
  } finally {
    subscription[Symbol.dispose]();
    try {
      await close();
    } finally {
      reader?.releaseLock();
    }
  }
}

async function* streamBatches(
  source: AsyncGenerator<Uint8Array>,
  options: StreamOptions,
  signal: AbortSignal,
): AsyncGenerator<arrow.RecordBatch> {
  if (openFiniteStream) {
    const stream = await openFiniteStream(source, { ...options, signal });
    try {
      yield* stream.batches;
    } finally {
      await stream.close();
    }
    return;
  }

  // The older decoder stops inside the chunk that contains the end marker.
  // Keep its last byte separate so even a one-byte suffix remains observable.
  async function* split() {
    for await (const chunk of source) {
      if (chunk.length > 1) yield chunk.subarray(0, -1);
      if (chunk.length) yield chunk.subarray(-1);
    }
  }
  const input = split();
  const borrowed = {
    [Symbol.asyncIterator]() {
      return {
        async next() {
          const next = await input.next();
          if (next.done && options.requireEndMarker)
            throw new Error('Missing Arrow IPC stream end marker');
          return next;
        },
      };
    },
  };
  try {
    yield* arrow.readIPCStream(borrowed, options);
    if (!(await input.next()).done) throw new Error('Trailing bytes after Arrow IPC stream');
  } finally {
    await input.return(undefined);
  }
}

export function readArrow<const C extends readonly string[] = readonly string[]>(
  input: Source<string | Bytes | File>,
  options: Omit<arrow.IPCFileReadOptions, 'signal'> & { format: 'file'; columns?: C },
): (pipeline: Pipeline) => PCollection<Record<C[number], unknown>>;
export function readArrow<const C extends readonly string[] = readonly string[]>(
  input: Source<string | Bytes | Stream>,
  options: StreamOptions & { format: 'stream'; columns?: C },
): (pipeline: Pipeline) => PCollection<Record<C[number], unknown>>;
export function readArrow(
  input: Source<string | Bytes | File | Stream>,
  options: ReadOptions,
): (pipeline: Pipeline) => PCollection<ArrowRow> {
  if (options.format !== 'file' && options.format !== 'stream')
    throw new TypeError('Expected Arrow file or stream format');
  if (options.requireEndMarker !== undefined && typeof options.requireEndMarker !== 'boolean')
    throw new TypeError('Expected a boolean requireEndMarker');
  return (pipeline) =>
    pipeline.from(async function* (signal) {
      const source = typeof input === 'function' ? await input(signal) : input;
      signal.throwIfAborted();
      let batches: AsyncIterable<arrow.RecordBatch>;
      if (options.format === 'file') {
        const scan = (file: File | Bytes) => fileBatches(file, options, signal);
        batches =
          typeof source === 'string'
            ? localRanges(source, 'Arrow', signal, scan)
            : scan(source as File | Bytes);
      } else {
        batches = streamBatches(
          streamChunks(source as Stream | Bytes | string, signal),
          options,
          signal,
        );
      }
      for await (const batch of batches) yield* batch;
    }, 'ReadArrow');
}

// Hand off batches to the pull-based encoder. The runner can process individual
// rows directly, and waits for the previous write before filling another batch.
function recordBatches<Row extends object>(
  input: PCollection<Row>,
  schema: arrow.Schema,
  size: number,
): Run<arrow.RecordBatch> {
  return async (emit, options) => {
    const pending: ArrowRow[] = [];
    function flush() {
      const batch = arrow.tableFromRows(pending, schema).batches[0]!;
      pending.length = 0;
      return emit(batch);
    }
    const metrics = await input.forEach((row) => {
      // Named TypeScript interfaces may omit a string index signature.
      pending.push(row as ArrowRow);
      return pending.length === size ? flush() : undefined;
    }, options);
    if (pending.length) await flush();
    return metrics;
  };
}

/** Publish a single Arrow IPC stream after a bounded pipeline completes. */
export function writeArrow<Row extends object>(
  path: string,
  schema: arrow.Schema,
  options: ArrowWriteOptions = {},
): Transform<Row, Promise<RunMetrics>> {
  const { batchSize = 1024, signal, overwrite: _overwrite, ...encoding } = options;
  if (!Number.isSafeInteger(batchSize) || batchSize < 1 || batchSize > 0x7fffffff) {
    throw new RangeError('Arrow batchSize must be a positive 32-bit integer');
  }
  return async (input) => {
    if (!input.bounded) throw new Error('An Arrow output requires a bounded collection');
    return atomicWrite(path, options, async (file) => {
      const { metrics } = await consume(
        recordBatches(input, schema, batchSize),
        options,
        async (batches) => {
          try {
            await file.writeFile(arrow.writeIPCStream(schema, batches, encoding), { signal });
          } finally {
            signal?.throwIfAborted();
          }
        },
      );
      return metrics;
    });
  };
}
