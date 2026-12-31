import { setImmediate as yieldTurn } from 'node:timers/promises';
import type { CombineFn } from './combine.js';
import { Deadlines } from './deadlines.js';
import { type KV, watermark } from './events.js';
import { checkPair, structuralKey } from './keys.js';
import type { Operator } from './runtime.js';
import {
  afterCount,
  firingTime,
  GLOBAL_WINDOW,
  interval,
  maxTimestamp,
  type PaneInfo,
  type Window,
  type Windowing,
} from './windows.js';

interface Group<K, A> {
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

function lowerBound<T extends { window: Window }>(items: T[], start: number): number {
  let lo = 0,
    hi = items.length;
  while (lo < hi) {
    const mid = Math.floor((lo + hi) / 2);
    if (items[mid]!.window.end <= start) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

export function aggregate<K, V, A, O>(
  strategy: Windowing,
  fn: CombineFn<V, A, O>,
  empty?: { key: K },
): Operator<KV<K, V>, KV<K, O>> {
  return (emit, context) => {
    type Bucket = Group<K, A>;
    const fixed = new Map<string, Map<number, Bucket>>();
    const sessions = new Map<string, Bucket[]>();
    const event = new Deadlines<Bucket>(),
      processing = new Deadlines<Bucket>(),
      holds = new Deadlines<Bucket>();
    const { allowedLateness, accumulation, early, late = afterCount(1), timestampCombiner } = strategy;
    let inputWatermark = -Infinity,
      outputWatermark = -Infinity,
      clock = 0,
      received = false;

    function create(code: string, key: K, window: Window): Bucket {
      return {
        code,
        key,
        window,
        acc: fn.create(),
        index: 0,
        onTime: window.end <= inputWatermark,
        pending: 0,
        first: Infinity,
        hold: undefined,
      };
    }

    function unschedule(group: Bucket) {
      event.delete(group);
      processing.delete(group);
      holds.delete(group);
    }

    function remove(group: Bucket) {
      unschedule(group);
      if (strategy.spec.kind === 'session') {
        // Expired sessions form a prefix. Free it once per key on this watermark.
        const items = sessions.get(group.code);
        if (items?.[0] !== group) return;
        const expired = lowerBound(items, inputWatermark - allowedLateness);
        if (expired === items.length) sessions.delete(group.code);
        else items.splice(0, expired);
      } else {
        const items = fixed.get(group.code)!;
        items.delete(group.window.start);
        if (!items.size) fixed.delete(group.code);
      }
    }

    function locate(code: string, key: K, window: Window): Bucket {
      if (strategy.spec.kind !== 'session') {
        let items = fixed.get(code);
        if (!items) {
          items = new Map();
          fixed.set(code, items);
        }
        let group = items.get(window.start);
        if (!group) {
          group = create(code, key, window);
          items.set(window.start, group);
        }
        return group;
      }

      let items = sessions.get(code);
      if (!items) {
        items = [];
        sessions.set(code, items);
      }
      const index = lowerBound(items, window.start);
      const first = items[index];
      if (!first || first.window.start >= window.end) {
        const fresh = create(code, key, window);
        items.splice(index, 0, fresh);
        return fresh;
      }
      const start = Math.min(window.start, first.window.start);
      let end = Math.max(window.end, first.window.end);
      // The active intervals are disjoint. A bridge may join several partial accumulators.
      let stop = index + 1;
      while (stop < items.length && items[stop]!.window.start < end) {
        const other = items[stop++]!;
        end = Math.max(end, other.window.end);
        unschedule(other);
        first.acc = fn.merge(first.acc, other.acc);
        first.index = Math.max(first.index, other.index);
        first.pending += other.pending;
        first.first = Math.min(first.first, other.first);
        updateHold(first, other.hold);
      }
      items.splice(index + 1, stop - index - 1);
      first.window = interval(start, end);
      first.onTime = end <= inputWatermark;
      return first;
    }

    function updateHold(g: Bucket, timestamp: number | undefined) {
      // An accepted value may predate the watermark already sent downstream.
      if (timestamp === undefined || timestampCombiner === 'end' || timestamp < outputWatermark) return;
      if (g.hold === undefined) g.hold = timestamp;
      else if (timestampCombiner === 'earliest') g.hold = Math.min(g.hold, timestamp);
      else g.hold = Math.max(g.hold, timestamp);
    }

    async function fire(g: Bucket, timing: PaneInfo['timing'], isLast = false) {
      const pane: PaneInfo = Object.freeze({ timing, index: g.index, isFirst: g.index === 0, isLast });
      await emit({
        kind: 'element',
        value: [g.key, fn.extract(g.acc)],
        timestamp: g.hold ?? maxTimestamp(g.window),
        windows: [g.window],
        pane,
      });
      context.counter(timing + 'Panes');
      g.index++;
      g.pending = 0;
      g.first = Infinity;
      processing.delete(g);
      // Late panes can accumulate values after the on-time timestamp has been released.
      if (timing !== 'early' || accumulation === 'discarding') {
        holds.delete(g);
        g.hold = undefined;
      }
      if (accumulation === 'discarding') g.acc = fn.create();
    }

    async function advance(until: number) {
      inputWatermark = until;
      while (event.size && event.next <= until) {
        const g = event.pop();
        const expires = g.window.end + allowedLateness;
        if (!g.onTime) {
          await fire(g, 'onTime', allowedLateness === 0 || g.window.end === Infinity);
          g.onTime = true;
        }
        if (expires <= until) {
          if (g.pending) await fire(g, 'late', true);
          remove(g);
        } else event.set(g, expires);
      }
      if (until === Infinity && !received && empty) {
        await fire(create(structuralKey(empty.key), empty.key, GLOBAL_WINDOW), 'onTime', true);
      }
      await forward();
    }

    async function forward() {
      const next = Math.min(inputWatermark, holds.next);
      if (next > outputWatermark) {
        outputWatermark = next;
        await emit(watermark(next));
      }
    }

    return {
      async receive(msg) {
        if (msg.kind === 'watermark') {
          await advance(msg.timestamp);
          return;
        }
        if (msg.kind === 'processingTime') {
          clock = msg.timestamp;
          // Downstream delays start at this tick when a pane becomes available.
          await emit(msg);
          while (processing.size && processing.next <= clock) {
            const g = processing.pop();
            await fire(g, g.onTime ? 'late' : 'early');
          }
          if (inputWatermark > outputWatermark) await forward();
          return;
        }
        checkPair(msg.value);
        const [key, value] = msg.value;
        const code = structuralKey(key);
        received = true;
        // Keep ordinary accumulator updates synchronous between firings.
        for (let i = 0; i < msg.windows.length; i++) {
          if (i > 0 && i % 1024 === 0) {
            await yieldTurn();
          }
          context.signal.throwIfAborted();
          const window = msg.windows[i]!;
          if (window.end + allowedLateness <= inputWatermark) {
            context.counter('lateDropped');
            continue;
          }
          const g = locate(code, key, window);
          g.acc = fn.add(g.acc, value, msg.timestamp);
          updateHold(g, msg.timestamp);
          if (g.pending++ === 0) g.first = clock;
          event.set(g, g.window.end + (g.onTime ? allowedLateness : 0));
          const deadline = firingTime(g.onTime ? late : early, g.pending, g.first);
          if (deadline <= clock) await fire(g, g.onTime ? 'late' : 'early');
          else if (deadline !== Infinity) processing.set(g, deadline);
          // Extending a session can replace a late timer with an untimed early trigger.
          else processing.delete(g);
          if (g.hold !== undefined) holds.set(g, g.hold);
        }
        // All memberships must update their holds before the watermark can move.
        if (inputWatermark > outputWatermark) await forward();
      },
    };
  };
}
