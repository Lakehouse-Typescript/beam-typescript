import { open } from 'node:fs/promises';
import {
  streamParquet,
  writeParquetStream,
  type RangeFile,
  type ParquetReadOptions,
  type ParquetSchema,
  type ParquetStreamWriteOptions,
} from 'parquet-typescript';
import { atomicWrite, type WriteOptions } from './atomic.js';
import { consume } from './iterate.js';
import type { Pipeline, PCollection, Transform } from './pipeline.js';
import type { RunMetrics } from './runtime.js';

export type ParquetRow = Record<string, unknown>;

export interface RangeSource {
  readonly size: number;
  readRange(offset: number, length: number, signal?: AbortSignal): Uint8Array | Promise<Uint8Array>;
}

type ParquetInput = RangeFile | RangeSource | Uint8Array | ArrayBuffer;

// Older Parquet peers use read() for every source, including in-memory bytes.
function asRangeFile(input: ParquetInput, scope: AbortSignal): RangeFile {
  if (input instanceof Uint8Array || input instanceof ArrayBuffer) {
    const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
    return {
      size: bytes.byteLength,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
  }
  const size = input.size;
  if (!Number.isSafeInteger(size) || size < 0) throw new RangeError('Invalid Parquet source size');
  return {
    size,
    async read(offset, length, signal = scope) {
      signal.throwIfAborted();
      try {
        const bytes =
          'readRange' in input
            ? await input.readRange(offset, length, signal)
            : await input.read(offset, length, signal);
        if (!(bytes instanceof Uint8Array) || bytes.byteLength !== length) {
          throw new Error(`Expected ${length} bytes from Parquet source at ${offset}`);
        }
        return bytes;
      } finally {
        signal.throwIfAborted();
      }
    },
  };
}

export function readParquet(
  input: string | ParquetInput,
  options: Omit<ParquetReadOptions, 'signal'> = {},
): (p: Pipeline) => PCollection<ParquetRow> {
  return (p) =>
    p.from(async function* (signal) {
      if (typeof input !== 'string') {
        yield* streamParquet(asRangeFile(input, signal), { ...options, signal });
        return;
      }
      const file = await open(input, 'r');
      try {
        const { size } = await file.stat();
        yield* streamParquet(
          {
            size,
            async read(offset, length) {
              const result = Buffer.alloc(length);
              let position = 0;
              while (position < length) {
                signal.throwIfAborted();
                const { bytesRead } = await file.read(
                  result,
                  position,
                  length - position,
                  offset + position,
                );
                if (!bytesRead) throw new Error('Unexpected end of Parquet file');
                position += bytesRead;
              }
              return result;
            },
          },
          { ...options, signal },
        );
      } finally {
        await file.close();
      }
    }, 'ReadParquet');
}

export function writeParquet(
  path: string,
  schema: ParquetSchema,
  options: ParquetStreamWriteOptions & WriteOptions = {},
): Transform<ParquetRow, Promise<RunMetrics>> {
  const { overwrite: _overwrite, ...writerOptions } = options;
  return (input) =>
    atomicWrite(path, options, async (file) => {
      const { metrics } = await consume(input, options, async (rows) => {
        for await (const chunk of writeParquetStream(schema, rows, writerOptions))
          await file.writeFile(chunk);
      });
      return metrics;
    });
}
