import { integer } from './windows.js';

/** merge combines independent partials. extract must return a stable snapshot of the result. */
export interface CombineFn<Input, Accumulator, Output> {
  create(): Accumulator;
  add(accumulator: Accumulator, value: Input, timestamp: number): Accumulator;
  merge(left: Accumulator, right: Accumulator): Accumulator;
  extract(accumulator: Accumulator): Output;
}

export function count(): CombineFn<unknown, number, number> {
  return { create: () => 0, add: (n) => n + 1, merge: (a, b) => a + b, extract: (n) => n };
}
export function sum(): CombineFn<number, number, number> {
  return { create: () => 0, add: (n, v) => n + v, merge: (a, b) => a + b, extract: (n) => n };
}
export function min(): CombineFn<number, number, number> {
  return {
    create: () => Infinity,
    add: (n, v) => Math.min(n, v),
    merge: (a, b) => Math.min(a, b),
    extract: (n) => n,
  };
}
export function max(): CombineFn<number, number, number> {
  return {
    create: () => -Infinity,
    add: (n, v) => Math.max(n, v),
    merge: (a, b) => Math.max(a, b),
    extract: (n) => n,
  };
}
export function mean(): CombineFn<number, { sum: number; count: number }, number> {
  return {
    create: () => ({ sum: 0, count: 0 }),
    add: (acc, v) => {
      acc.sum += v;
      acc.count++;
      return acc;
    },
    merge: (a, b) => ({ sum: a.sum + b.sum, count: a.count + b.count }),
    extract: (acc) => acc.sum / acc.count,
  };
}
export function toList<T>(): CombineFn<T, T[], T[]> {
  return {
    create: () => [],
    add: (a, v) => {
      a.push(v);
      return a;
    },
    merge: (a, b) => {
      for (const v of b) a.push(v);
      return a;
    },
    extract: (a) => a.slice(),
  };
}
export function latest<T>(): CombineFn<T, { value: T; timestamp: number } | undefined, T | undefined> {
  return {
    create: () => undefined,
    add: (a, value, timestamp) => (!a || timestamp >= a.timestamp ? { value, timestamp } : a),
    merge: (a, b) => (!a || (b && b.timestamp >= a.timestamp) ? b : a),
    extract: (a) => a?.value,
  };
}
export function top<T = number>(
  size: number,
  compare: (a: T, b: T) => number = (a, b) => (a < b ? -1 : a > b ? 1 : 0),
): CombineFn<T, T[], T[]> {
  integer(size, 'Top size', 1);
  function add(a: T[], v: T): T[] {
    let lo = 0,
      hi = a.length;
    while (lo < hi) {
      const mid = Math.floor((lo + hi) / 2);
      if (compare(a[mid]!, v) >= 0) lo = mid + 1;
      else hi = mid;
    }
    if (lo < size) {
      a.splice(lo, 0, v);
      if (a.length > size) a.pop();
    }
    return a;
  }
  function merge(a: T[], b: T[]): T[] {
    // Both partials are already ranked. Prefer the left partial for equal values.
    const result: T[] = [];
    let i = 0,
      j = 0;
    while (result.length < size && (i < a.length || j < b.length)) {
      if (j === b.length || (i < a.length && compare(a[i]!, b[j]!) >= 0)) result.push(a[i++]!);
      else result.push(b[j++]!);
    }
    return result;
  }
  return { create: () => [], add, merge, extract: (a) => a.slice() };
}

/** Apply a projection before a combine without keeping input rows in memory. */
export function combineBy<T, V, A, O>(
  select: (row: T) => V,
  fn: CombineFn<V, A, O>,
): CombineFn<T, A, O> {
  return {
    create: () => fn.create(),
    add: (a, row, t) => fn.add(a, select(row), t),
    merge: (a, b) => fn.merge(a, b),
    extract: (a) => fn.extract(a),
  };
}
