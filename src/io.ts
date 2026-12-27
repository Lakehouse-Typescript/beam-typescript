import { createReadStream } from 'node:fs';
import { atomicWrite, type WriteOptions } from './atomic.js';
export type { WriteOptions };
import { createInterface } from 'node:readline';
import type { MaybePromise } from './events.js';
import type { PCollection, Pipeline, Transform } from './pipeline.js';
import type { RunMetrics } from './runtime.js';
import { integer } from './windows.js';

export interface ReadOptions {
  /** Applied independently to each file. */
  readonly skipHeaderLines?: number;
  readonly skipBlankLines?: boolean;
}
export type Paths = string | readonly string[];
export interface Line {
  readonly path: string;
  readonly line: number;
  readonly text: string;
}

function readLines(paths: Paths, options: ReadOptions) {
  const files = typeof paths === 'string' ? [paths] : Array.from(paths);
  const skip = integer(options.skipHeaderLines ?? 0, 'Header line count');
  const skipBlank = options.skipBlankLines ?? false;
  return async function* (signal: AbortSignal): AsyncGenerator<Line> {
    for (const path of files) {
      signal.throwIfAborted();
      const input = createReadStream(path, { encoding: 'utf8', signal });
      const lines = createInterface({ input, crlfDelay: Infinity, terminal: false });
      let line = 0;
      try {
        for await (const raw of lines) {
          line++;
          const text = line === 1 ? raw.replace(/^\uFEFF/, '') : raw;
          if (line <= skip || (skipBlank && !text.trim())) continue;
          yield { path, line, text };
        }
      } finally {
        lines.close();
        input.destroy();
      }
    }
  };
}

export function readText(paths: Paths, options: ReadOptions = {}): (p: Pipeline) => PCollection<string> {
  const lines = readLines(paths, options);
  return (p) => p.from(lines, 'ReadText').map((row) => row.text, 'Text');
}

export function readJsonLines<T = unknown>(
  paths: Paths,
  options: ReadOptions & {
    readonly parse?: (json: unknown, source: Line) => MaybePromise<T>;
  } = {},
): (p: Pipeline) => PCollection<T> {
  const lines = readLines(paths, { skipBlankLines: true, ...options });
  const parse = options.parse;
  return (p) =>
    p.from(lines, 'ReadJsonLines').map(async (source) => {
      try {
        const value: unknown = JSON.parse(source.text);
        return parse ? await parse(value, source) : (value as T);
      } catch (cause) {
        throw new Error(
          source.path +
            ':' +
            source.line +
            ': ' +
            (cause instanceof Error ? cause.message : String(cause)),
          { cause },
        );
      }
    }, 'ParseJson');
}

function writeLines<T>(
  path: string,
  encode: (value: T) => string,
  options: WriteOptions,
): Transform<T, Promise<RunMetrics>> {
  return (input) =>
    atomicWrite(path, options, async (file) => {
      let buffer = '';
      const metrics = await input.forEach(async (value) => {
        buffer += encode(value) + '\n';
        if (buffer.length >= 65536) {
          await file.writeFile(buffer);
          buffer = '';
        }
      }, options);
      if (buffer) await file.writeFile(buffer);
      return metrics;
    });
}

export function writeText(
  path: string,
  options: WriteOptions = {},
): Transform<string, Promise<RunMetrics>> {
  return writeLines(
    path,
    (value) => {
      if (typeof value !== 'string') throw new TypeError('Text output requires strings');
      return value;
    },
    options,
  );
}

export function writeJsonLines(
  path: string,
  options: WriteOptions = {},
): Transform<unknown, Promise<RunMetrics>> {
  return writeLines(
    path,
    (value) => {
      const encoded = JSON.stringify(value);
      if (encoded === undefined) throw new TypeError('Expected a JSON value');
      return encoded;
    },
    options,
  );
}
