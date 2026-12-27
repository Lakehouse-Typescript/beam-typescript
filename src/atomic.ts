import { link, mkdtemp, open, rename, rm, type FileHandle } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import type { RunOptions } from './runtime.js';

export interface WriteOptions extends RunOptions {
  /** Replace the destination only after a successful run. Defaults to false. */
  readonly overwrite?: boolean;
}

export async function atomicWrite<T>(
  path: string,
  options: WriteOptions,
  produce: (file: FileHandle) => Promise<T>,
): Promise<T> {
  options.signal?.throwIfAborted();
  const directory = await mkdtemp(join(dirname(path), '.beam-'));
  const temporary = join(directory, 'output');
  try {
    const file = await open(temporary, 'wx');
    let result: T;
    try {
      result = await produce(file);
      await file.sync();
    } finally {
      await file.close();
    }
    options.signal?.throwIfAborted();
    // A same-filesystem hard link gives atomic create-if-absent even with competing writers.
    if (options.overwrite) await rename(temporary, path);
    else await link(temporary, path);
    return result;
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}
