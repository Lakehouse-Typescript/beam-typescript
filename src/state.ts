import { Deadlines } from './deadlines.js';
import { type KV, type MaybePromise, type Values, watermark } from './events.js';
import { checkPair, structuralKey } from './keys.js';
import { eachWindow, type Context, type Operator } from './runtime.js';
import { checkTimestamp, integer, NO_FIRING, type Window, type Windowing } from './windows.js';

export type TimeDomain = 'eventTime' | 'processingTime';

export interface KeyedContext<K, S> extends Context {
  readonly key: K;
  readonly window: Window;
  readonly timestamp: number;
  readonly watermark: number;
  readonly processingTime: number;
  state: S;
  clearState(): void;
  setTimer(id: string, timestamp: number, domain?: TimeDomain): void;
  clearTimer(id: string): void;
}

export interface Timer {
  readonly id: string;
  readonly timestamp: number;
  readonly domain: TimeDomain;
}

export interface StatefulFn<K, V, S, O> {
  create(): S;
  process(value: V, context: KeyedContext<K, S>): MaybePromise<Values<O> | void>;
  onTimer?(timer: Timer, context: KeyedContext<K, S>): MaybePromise<Values<O> | void>;
}

interface State<K, S> {
  code: string;
  key: K;
  window: Window;
  data: { value: S } | undefined;
  timers: Map<string, Scheduled<K, S>>;
}

interface Scheduled<K, S> extends Timer {
  owner: State<K, S>;
  outputTime: number;
}

export function stateful<K, V, S, O>(
  strategy: Windowing,
  fn: StatefulFn<K, V, S, O>,
): Operator<KV<K, V>, O> {
  if (strategy.spec.kind === 'session') throw new Error('Keyed state requires non-merging windows');
  return (emit, metrics) => {
    type Cell = State<K, S>;
    type Alarm = Scheduled<K, S>;
    const cells = new Map<string, Cell>();
    const expiry = new Deadlines<Cell>();
    const clocks = { eventTime: new Deadlines<Alarm>(), processingTime: new Deadlines<Alarm>() };
    const holds = new Deadlines<Alarm>();
    let input = -Infinity,
      output = -Infinity,
      clock = 0;

    function clear(owner: Cell, id: string) {
      const old = owner.timers.get(id);
      if (old) {
        clocks[old.domain].delete(old);
        holds.delete(old);
        owner.timers.delete(id);
      }
    }

    function releaseCleared(owner: Cell) {
      if (owner.data || owner.timers.size) return;
      cells.delete(owner.code);
      expiry.delete(owner);
      metrics.counter('statesCleared');
    }

    function context(owner: Cell, timestamp: number, current?: Timer): KeyedContext<K, S> {
      return {
        ...metrics,
        key: owner.key,
        window: owner.window,
        timestamp,
        watermark: input,
        processingTime: clock,
        get state() {
          return (owner.data ??= { value: fn.create() }).value;
        },
        set state(value) {
          owner.data = { value };
        },
        clearState() {
          owner.data = undefined;
        },
        clearTimer(id) {
          clear(owner, id);
        },
        setTimer(id, time, domain = 'eventTime') {
          if (!fn.onTimer) throw new Error('Setting a timer requires an onTimer callback');
          if (!id || (domain !== 'eventTime' && domain !== 'processingTime'))
            throw new TypeError('Invalid timer');
          if (domain === 'eventTime') {
            checkTimestamp(time);
            if (time > owner.window.end + strategy.allowedLateness)
              throw new RangeError('Timer exceeds window expiration');
          } else integer(time, 'Processing timer');
          if (current && time <= (domain === 'eventTime' ? input : clock))
            throw new RangeError('A timer callback must schedule a later deadline');
          clear(owner, id);
          const alarm: Alarm = {
            owner,
            id,
            timestamp: time,
            domain,
            outputTime: domain === 'eventTime' ? time : timestamp,
          };
          owner.timers.set(id, alarm);
          clocks[domain].set(alarm, time);
          holds.set(alarm, alarm.outputTime);
        },
      };
    }

    async function send(values: Values<O> | void, owner: Cell, timestamp: number) {
      if (values !== undefined)
        for await (const value of values)
          await emit({ kind: 'element', value, timestamp, windows: [owner.window], pane: NO_FIRING });
    }

    async function fire(domain: TimeDomain, until: number) {
      const timers = clocks[domain];
      while (timers.size && timers.next <= until) {
        metrics.signal.throwIfAborted();
        const alarm = timers.pop();
        const { owner, id, timestamp, outputTime } = alarm;
        owner.timers.delete(id);
        holds.delete(alarm);
        const timer = { id, timestamp, domain };
        await send(await fn.onTimer!(timer, context(owner, outputTime, timer)), owner, outputTime);
        releaseCleared(owner);
        metrics.counter('timersFired');
      }
    }

    async function forward() {
      const next = Math.min(input, holds.next);
      if (next > output) {
        output = next;
        await emit(watermark(next));
      }
    }

    return {
      async receive(msg) {
        if (msg.kind === 'watermark') {
          input = msg.timestamp;
          await fire('eventTime', input);
          while (expiry.size && expiry.next <= input) {
            const cell = expiry.pop();
            for (const id of cell.timers.keys()) clear(cell, id);
            cells.delete(cell.code);
            metrics.counter('statesExpired');
          }
          await forward();
          return;
        }
        if (msg.kind === 'processingTime') {
          clock = msg.timestamp;
          // Let downstream timers due now fire before this tick can replace them.
          await emit(msg);
          await fire('processingTime', clock);
          await forward();
          return;
        }
        checkPair(msg.value);
        const [key, value] = msg.value;
        const encoded = structuralKey(key);
        await eachWindow(msg.windows, metrics.signal, async (window) => {
          const expires = window.end + strategy.allowedLateness;
          if (expires <= input) {
            metrics.counter('lateDropped');
            return;
          }
          const code = window.start + ':' + encoded;
          let owner = cells.get(code);
          if (!owner) {
            owner = { code, key, window, data: { value: fn.create() }, timers: new Map() };
            cells.set(code, owner);
            expiry.set(owner, expires);
          }
          await send(await fn.process(value, context(owner, msg.timestamp)), owner, msg.timestamp);
          releaseCleared(owner);
          await fire('eventTime', input);
          await fire('processingTime', clock);
        });
        await forward();
      },
    };
  };
}
