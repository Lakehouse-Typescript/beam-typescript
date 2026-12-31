export type WindowSpec =
  | { readonly kind: 'global' }
  | { readonly kind: 'fixed'; readonly size: number; readonly offset: number }
  | { readonly kind: 'sliding'; readonly size: number; readonly period: number; readonly offset: number }
  | { readonly kind: 'session'; readonly gap: number };

export interface Window {
  readonly start: number;
  readonly end: number;
}

export type Firing =
  | { readonly kind: 'count'; readonly count: number }
  | { readonly kind: 'processingTime'; readonly delay: number }
  | { readonly kind: 'any' | 'all'; readonly triggers: readonly Firing[] };

export interface WindowOptions {
  readonly allowedLateness?: number;
  readonly accumulation?: 'discarding' | 'accumulating';
  readonly early?: Firing;
  readonly late?: Firing;
  readonly timestampCombiner?: 'end' | 'earliest' | 'latest';
}

export interface Windowing extends WindowOptions {
  readonly spec: WindowSpec;
  readonly allowedLateness: number;
  readonly accumulation: 'discarding' | 'accumulating';
  readonly timestampCombiner: 'end' | 'earliest' | 'latest';
}

export interface PaneInfo {
  readonly timing: 'early' | 'onTime' | 'late' | 'unknown';
  readonly index: number;
  readonly isFirst: boolean;
  readonly isLast: boolean;
}

export const MAX_TIMESTAMP = 8_640_000_000_000_000;
export const GLOBAL_WINDOW: Window = Object.freeze({ start: -Infinity, end: Infinity });
export const NO_FIRING: PaneInfo = Object.freeze({
  timing: 'unknown',
  index: 0,
  isFirst: true,
  isLast: true,
});

export function integer(n: number, name: string, min = 0): number {
  if (!Number.isSafeInteger(n) || n < min)
    throw new RangeError(name + ' must be a safe integer >= ' + min);
  return n;
}

export function checkTimestamp(t: number): number {
  if (!Number.isSafeInteger(t) || Math.abs(t) > MAX_TIMESTAMP)
    throw new RangeError('Timestamp must be an integer in the JavaScript Date range (milliseconds)');
  return t;
}

export function globalWindows(): WindowSpec {
  return Object.freeze({ kind: 'global' });
}

function modulo(n: number, period: number) {
  const remainder = n % period;
  return remainder < 0 ? period + remainder : remainder || 0;
}

export function fixedWindows(size: number, offset = 0): WindowSpec {
  integer(size, 'Window size', 1);
  return Object.freeze({ kind: 'fixed', size, offset: modulo(checkTimestamp(offset), size) });
}

export function slidingWindows(size: number, period: number, offset = 0): WindowSpec {
  integer(size, 'Window size', 1);
  integer(period, 'Window period', 1);
  if (Math.ceil(size / period) > 100_000) throw new RangeError('Sliding window fan-out exceeds 100000');
  return Object.freeze({
    kind: 'sliding',
    size,
    period,
    offset: modulo(checkTimestamp(offset), period),
  });
}

export function sessionWindows(gap: number): WindowSpec {
  return Object.freeze({ kind: 'session', gap: integer(gap, 'Session gap', 1) });
}

export function afterCount(count: number): Firing {
  return Object.freeze({ kind: 'count', count: integer(count, 'Trigger count', 1) });
}
export function afterProcessingTime(delay: number): Firing {
  return Object.freeze({ kind: 'processingTime', delay: integer(delay, 'Trigger delay') });
}

function checkedFiring(trigger: Firing): Firing {
  switch (trigger.kind) {
    case 'count':
      return afterCount(trigger.count);
    case 'processingTime':
      return afterProcessingTime(trigger.delay);
    case 'all':
    case 'any':
      if (!trigger.triggers.length) throw new RangeError('Expected at least one trigger');
      return Object.freeze({
        kind: trigger.kind,
        triggers: Object.freeze(trigger.triggers.map(checkedFiring)),
      });
    default:
      throw new TypeError('Invalid firing condition');
  }
}

export function afterAny(...triggers: Firing[]): Firing {
  return checkedFiring({ kind: 'any', triggers });
}
export function afterAll(...triggers: Firing[]): Firing {
  return checkedFiring({ kind: 'all', triggers });
}

function normalizeSpec(spec: WindowSpec): WindowSpec {
  switch (spec.kind) {
    case 'fixed':
      return fixedWindows(spec.size, spec.offset);
    case 'sliding':
      return slidingWindows(spec.size, spec.period, spec.offset);
    case 'session':
      return sessionWindows(spec.gap);
    case 'global':
      return globalWindows();
    default:
      throw new TypeError('Unknown window specification');
  }
}

export function windowing(spec: WindowSpec, options: WindowOptions = {}): Windowing {
  const normalized = normalizeSpec(spec);
  const {
    allowedLateness = 0,
    accumulation = 'discarding',
    timestampCombiner = 'end',
    early,
    late,
  } = options;
  integer(allowedLateness, 'Allowed lateness');
  if (accumulation !== 'discarding' && accumulation !== 'accumulating')
    throw new TypeError('Invalid accumulation mode');
  if (!['end', 'earliest', 'latest'].includes(timestampCombiner))
    throw new TypeError('Invalid timestamp combiner');
  return Object.freeze({
    spec: normalized,
    allowedLateness,
    accumulation,
    timestampCombiner,
    ...(early !== undefined && { early: checkedFiring(early) }),
    ...(late !== undefined && { late: checkedFiring(late) }),
  });
}

function checkBounds(start: number, end: number) {
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end)) {
    throw new RangeError('Window bounds exceed integer precision');
  }
}

export function interval(start: number, end: number): Window {
  checkBounds(start, end);
  return Object.freeze({ start, end });
}

export function assignWindows(spec: WindowSpec, timestamp: number): readonly Window[] {
  return assignNormalized(normalizeSpec(spec), timestamp);
}

function elapsedInPeriod(timestamp: number, period: number, offset: number): number {
  return modulo(modulo(timestamp, period) - offset, period);
}

/** Project a timestamp into the earliest matching window without enumerating overlaps. */
export function earliestWindowStart(spec: WindowSpec, timestamp: number): number | undefined {
  if (spec.kind !== 'sliding') {
    return assignNormalized(spec, timestamp)[0]!.start;
  }
  checkTimestamp(timestamp);
  const { size, period, offset } = spec;
  const elapsed = elapsedInPeriod(timestamp, period, offset);
  if (elapsed >= size) {
    return undefined;
  }
  const lastStart = timestamp - elapsed;
  // Ends are exclusive, so a covering window can be at most size - 1 ms old.
  const periodsBack = Math.floor((size - 1 - elapsed) / period);
  const firstStart = lastStart - periodsBack * period;
  checkBounds(firstStart, lastStart + size);
  return firstStart;
}

export function assignNormalized(spec: WindowSpec, timestamp: number): readonly Window[] {
  checkTimestamp(timestamp);
  if (spec.kind === 'global') return [GLOBAL_WINDOW];
  if (spec.kind === 'session') return [interval(timestamp, timestamp + spec.gap)];
  const period = spec.kind === 'sliding' ? spec.period : spec.size;
  const lastStart = timestamp - elapsedInPeriod(timestamp, period, spec.offset);
  const windows: Window[] = [];
  for (let i = 0; i < Math.ceil(spec.size / period); i++) {
    const start = lastStart - i * period;
    if (start + spec.size <= timestamp) break;
    windows.push(interval(start, start + spec.size));
  }
  return windows;
}

export function maxTimestamp(window: Window): number {
  return Math.min(window.end - 1, MAX_TIMESTAMP);
}

// A condition becomes true monotonically within a pane. Its deadline can change as elements arrive.
export function firingTime(trigger: Firing | undefined, count: number, first: number): number {
  if (!trigger || !count) return Infinity;
  switch (trigger.kind) {
    case 'count':
      return count >= trigger.count ? first : Infinity;
    case 'processingTime':
      return first + trigger.delay;
    case 'all':
      return trigger.triggers.reduce((t, f) => Math.max(t, firingTime(f, count, first)), first);
    case 'any':
      return trigger.triggers.reduce((t, f) => Math.min(t, firingTime(f, count, first)), Infinity);
  }
}
