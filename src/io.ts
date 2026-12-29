import { isUtf8 } from 'node:buffer';
import { createReadStream } from 'node:fs';
import { isBigIntObject, isNumberObject } from 'node:util/types';
import { atomicWrite, type WriteOptions } from './atomic.js';
export type { WriteOptions };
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

// Delimit bytes first so a split UTF-8 character stays intact and errors identify the physical line.
function* splitLines(chunk: Buffer, parts: Buffer[], start: number) {
  for (let i = start; i < chunk.length; i++) {
    if (chunk[i] !== 10 && chunk[i] !== 13) continue;
    const piece = chunk.subarray(start, i);
    if (parts.length) {
      parts.push(piece);
      yield Buffer.concat(parts);
      parts.length = 0;
    } else yield piece;
    if (chunk[i] === 13 && chunk[i + 1] === 10) i++;
    start = i + 1;
  }
  if (start < chunk.length) parts.push(chunk.subarray(start));
}

function readLines(paths: Paths, options: ReadOptions) {
  const files = typeof paths === 'string' ? [paths] : Array.from(paths);
  const skip = integer(options.skipHeaderLines ?? 0, 'Header line count');
  const skipBlank = options.skipBlankLines ?? false;
  return async function* (signal: AbortSignal): AsyncGenerator<Line> {
    for (const path of files) {
      signal.throwIfAborted();
      const parts: Buffer[] = [];
      let line = 0;
      let afterCR = false;
      function decode(bytes: Buffer): Line | undefined {
        line++;
        if (!isUtf8(bytes)) throw new Error(`${path}:${line}: Invalid UTF-8`);
        if (line <= skip) return;
        let text = bytes.toString('utf8');
        if (line === 1) text = text.replace(/^\uFEFF/, '');
        if (skipBlank && !text.trim()) return;
        return { path, line, text };
      }
      for await (const chunk of createReadStream(path, { signal })) {
        const start = afterCR && chunk[0] === 10 ? 1 : 0;
        afterCR = chunk[chunk.length - 1] === 13;
        for (const bytes of splitLines(chunk, parts, start)) {
          const row = decode(bytes);
          if (row) yield row;
        }
      }
      if (parts.length) {
        const row = decode(Buffer.concat(parts));
        if (row) yield row;
      }
    }
  };
}

export function readText(paths: Paths, options: ReadOptions = {}): (p: Pipeline) => PCollection<string> {
  const lines = readLines(paths, options);
  return (p) => p.from(lines, 'ReadText').map((row) => row.text, 'Text');
}

type LargeIntegers = 'bigint' | 'string' | 'number';

function jsonParser(largeIntegers: LargeIntegers = 'bigint') {
  if (!['bigint', 'string', 'number'].includes(largeIntegers))
    throw new TypeError('Expected largeIntegers to be bigint, string or number');
  function revive(_key: string, value: unknown, context?: { source?: string }) {
    if (typeof value !== 'number' || Number.isSafeInteger(value)) return value;
    if (largeIntegers !== 'number' && (Number.isInteger(value) || !Number.isFinite(value))) {
      const token = context?.source;
      if (token === undefined) throw new Error('JSON number source is unavailable');
      if (/^-?\d+$/.test(token)) return largeIntegers === 'string' ? token : BigInt(token);
    }
    if (!Number.isFinite(value)) throw new RangeError('Expected a finite JSON number');
    return value;
  }
  // Only long digit runs and large positive exponents can need a reviver.
  return (text: string): unknown =>
    /\d{16}|[eE]\+?\d{3}/.test(text) ? JSON.parse(text, revive) : JSON.parse(text);
}

export function readJsonLines<T = unknown>(
  paths: Paths,
  options: ReadOptions & {
    /** Plain integer tokens outside the safe number range default to bigint. */
    readonly largeIntegers?: LargeIntegers;
    readonly parse?: (json: unknown, source: Line) => MaybePromise<T>;
  } = {},
): (p: Pipeline) => PCollection<T> {
  const lines = readLines(paths, { skipBlankLines: true, ...options });
  const decode = jsonParser(options.largeIntegers);
  const parse = options.parse;
  return (p) =>
    p.from(lines, 'ReadJsonLines').map(async (source) => {
      try {
        const value = decode(source.text);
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

// Node 22 supports raw JSON tokens. Keep full integer digits in the file for other readers.
const { rawJSON, isRawJSON } = JSON as typeof JSON & {
  rawJSON(text: string): unknown;
  isRawJSON(value: unknown): value is { rawJSON: string };
};
const checkRawValue = jsonParser();

function jsonValue(_key: string, value: unknown) {
  // JSON.stringify unboxes numbers after calling the replacer. Apply the same
  // finite-value check here so a boxed NaN cannot silently become null.
  if (typeof value === 'object' && value !== null) {
    if (isNumberObject(value)) value = Number.prototype.valueOf.call(value);
    else if (isBigIntObject(value)) value = BigInt.prototype.valueOf.call(value);
    else if (isRawJSON(value)) checkRawValue(value.rawJSON);
  }
  if (typeof value === 'bigint') return rawJSON(value.toString());
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new RangeError('Expected a finite JSON number');
    if (Object.is(value, -0)) return rawJSON('-0');
    // Preserve the distinction between an existing floating-point value and an exact integer ID.
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) return rawJSON(value.toExponential());
  }
  return value;
}

export function writeJsonLines(
  path: string,
  options: WriteOptions = {},
): Transform<unknown, Promise<RunMetrics>> {
  return writeLines(
    path,
    (value) => {
      const encoded = JSON.stringify(value, jsonValue);
      if (encoded === undefined) throw new TypeError('Expected a JSON value');
      return encoded;
    },
    options,
  );
}
