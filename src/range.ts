import { open } from 'node:fs/promises';

export interface RangeSource {
  readonly size: number;
  readRange(offset: number, length: number, signal?: AbortSignal): Uint8Array | Promise<Uint8Array>;
}

/** Hold one file handle for the full scan, including concurrent column reads. */
export async function* localRanges<T>(
  path: string,
  format: string,
  signal: AbortSignal,
  scan: (source: RangeSource) => AsyncIterable<T>,
): AsyncGenerator<T> {
  const file = await open(path, 'r');
  try {
    const { size } = await file.stat();
    yield* scan({
      size,
      async readRange(offset, length) {
        const result = Buffer.alloc(length);
        let position = 0;
        while (position < length) {
          signal.throwIfAborted();
          const { bytesRead } = await file.read(result, position, length - position, offset + position);
          if (!bytesRead) throw new Error('Unexpected end of ' + format + ' file');
          position += bytesRead;
        }
        return result;
      },
    });
  } finally {
    await file.close();
  }
}
