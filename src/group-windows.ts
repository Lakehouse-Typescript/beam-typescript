import type { Window } from './windows.js';

export interface Group<K, A> {
  code: string;
  key: K;
  window: Window;
  acc: A;
  index: number;
  onTime: boolean;
  pending: number;
  first: number;
  hold: number | undefined;
}

export function lowerBound<T extends { window: Window }>(items: T[], start: number): number {
  let lo = 0,
    hi = items.length;
  while (lo < hi) {
    const mid = Math.floor((lo + hi) / 2);
    if (items[mid]!.window.end <= start) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}
