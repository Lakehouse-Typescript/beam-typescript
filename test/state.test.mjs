import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import {
  Pipeline,
  TestStream,
  kv,
  fixedWindows,
  slidingWindows,
  sessionWindows,
  sum,
  timestamped,
} from 'beam-typescript';
import { Deadlines } from '../dist/deadlines.js';

test('heap matches an ordered reference across resets, cancellations and equal deadlines', () => {
  const heap = new Deadlines(),
    ref = new Map();
  let seed = 123;
  const rand = () => (seed = (Math.imul(1664525, seed) + 1013904223) >>> 0) >>> 8;
  for (let i = 0; i < 12000; i++) {
    const key = rand() % 100,
      time = rand() % 17;
    if (i % 7 === 0 && ref.size) {
      const [first, when] = [...ref].sort((a, b) => a[1] - b[1])[0];
      assert.equal(heap.next, when);
      assert.equal(heap.pop(), first);
      ref.delete(first);
    } else if (i % 3 === 0) {
      ref.delete(key);
      heap.delete(key);
    } else {
      if (ref.get(key) !== time) ref.delete(key);
      ref.set(key, time);
      heap.set(key, time);
    }
    assert.equal(heap.next, Math.min(...ref.values()));
    assert.equal(heap.size, ref.size);
  }
});

test('state is isolated by key, window and execution, and expires after lateness', async () => {
  const events = new TestStream()
    .add(kv('x', 2), 1)
    .add(kv('x', 3), 2)
    .add(kv('y', 4), 1)
    .add(kv('x', 9), 10)
    .advanceWatermarkTo(10)
    .add(kv('x', 1), 4)
    .advanceWatermarkTo(13)
    .add(kv('x', 7), 2);
  const p = new Pipeline();
  const totals = p
    .stream(events)
    .windowInto(fixedWindows(10), { allowedLateness: 3 })
    .stateful({
      create: () => 0,
      process(v, c) {
        c.state += v;
        return [[c.key, c.window.start, c.state]];
      },
    });
  const { values, metrics } = await p.run({ totals });
  assert.deepEqual(values.totals, [
    ['x', 0, 2],
    ['x', 0, 5],
    ['y', 0, 4],
    ['x', 10, 9],
    ['x', 0, 6],
  ]);
  assert.deepEqual(await totals.collect(), values.totals);
  const stats = metrics.steps.at(-1);
  assert.equal(stats.counters.statesExpired, 3);
  assert.equal(stats.counters.lateDropped, 1);
});

test('event timers replace by name, fire in deadline order and inherit key/window context', async () => {
  const p = new Pipeline();
  const s = new TestStream()
    .add(kv('a', 1), 0)
    .add(kv('b', 2), 1)
    .add(kv('a', 3), 2)
    .advanceWatermarkTo(4)
    .advanceWatermarkTo(5);
  const data = p
    .stream(s)
    .windowInto(fixedWindows(10))
    .stateful({
      create: () => [],
      process(v, ctx) {
        ctx.state.push(v);
        ctx.setTimer('flush', ctx.timestamp + 3);
        ctx.setTimer('remove', 8);
        ctx.clearTimer('remove');
      },
      async *onTimer(timer, ctx) {
        assert.equal(timer.domain, 'eventTime');
        assert.equal(timer.id, 'flush');
        assert.equal(timer.timestamp, ctx.timestamp);
        const result = [ctx.key, ctx.state, ctx.watermark];
        ctx.clearState();
        assert.deepEqual(ctx.state, []);
        yield result;
      },
    });
  const results = await data.collectWindowed();
  assert.deepEqual(
    results.map((r) => [r.value, r.timestamp, r.window.start]),
    [
      [['b', [2], 4], 4, 0],
      [['a', [1, 3], 5], 5, 0],
    ],
  );
});

test('processing timers preserve event time, hold watermarks and expire with their state', async () => {
  const p = new Pipeline();
  const s = new TestStream()
    .add(kv('a', 1), 1)
    .advanceWatermarkTo(7)
    .advanceProcessingTimeBy(5)
    .add(kv('a', 2), 9)
    .advanceWatermarkTo(10)
    .advanceProcessingTimeBy(8);
  const output = p
    .stream(s)
    .windowInto(fixedWindows(10))
    .stateful({
      create: () => 0,
      process(v, ctx) {
        ctx.state = v;
        ctx.setTimer('fire', ctx.processingTime + 5, 'processingTime');
      },
      onTimer(timer, ctx) {
        assert.equal(timer.domain, 'processingTime');
        assert.equal(ctx.processingTime, 5);
        return [ctx.state];
      },
    });
  assert.deepEqual(await output.windowInto(fixedWindows(2)).combineGlobally(sum()).collect(), [1]);
});

test('timers can schedule future events and already due timers fire immediately', async () => {
  const p = new Pipeline();
  const s = new TestStream().advanceWatermarkTo(3).add(kv(0, 0), 0).advanceWatermarkTo(6);
  const data = p.stream(s).stateful({
    create: () => null,
    process(_, ctx) {
      ctx.setTimer('a', 2);
    },
    onTimer(timer, ctx) {
      if (timer.id === 'a') ctx.setTimer('b', 6);
      return [timer.timestamp];
    },
  });
  assert.deepEqual(await data.collect(), [2, 6]);
});

test('sliding state is independent and merging windows are rejected', async () => {
  const p = new Pipeline();
  const data = p.create([kv(1, 1), kv(1, 2)]).withTimestamps((r) => r[1]);
  const fn = {
    create: () => 0,
    process(value, ctx) {
      ctx.state += value;
      return [[ctx.window.start, ctx.state]];
    },
  };
  assert.throws(() => data.windowInto(sessionWindows(3)).stateful(fn), /non-merging/);
  assert.deepEqual(await data.windowInto(slidingWindows(4, 2)).stateful(fn).collect(), [
    [0, 1],
    [-2, 1],
    [2, 2],
    [0, 3],
  ]);
});

test('invalid timer operations fail explicitly, including a self-rescheduling loop', async () => {
  const data = new Pipeline().create([kv('k', 5)]).windowInto(fixedWindows(10));
  const setup = {
    create: () => 0,
    process(_, c) {
      c.setTimer('t', 1);
    },
  };
  await assert.rejects(data.stateful(setup).collect(), /onTimer/);
  await assert.rejects(
    data
      .stateful({
        ...setup,
        onTimer(t, c) {
          c.setTimer(t.id, t.timestamp + 1);
        },
      })
      .collect(),
    /later deadline/,
  );
  for (const [args, error] of [
    [['id', 11], /expiration/],
    [['', 1], /Invalid timer/],
    [['x', 1, 'bad'], /Invalid timer/],
    [['id', -1, 'processingTime'], /Processing timer/],
  ]) {
    await assert.rejects(
      data
        .stateful({
          ...setup,
          process(_, c) {
            c.setTimer(...args);
          },
          onTimer() {},
        })
        .collect(),
      error,
    );
  }
});

test('a synchronous infinite source yields to timer-based cancellation', { timeout: 5000 }, async () => {
  const abort = new AbortController();
  let seen = 0;
  const pc = new Pipeline().stream(function* () {
    while (true) yield timestamped(1, 0);
  });
  const timer = delay(10).then(() => abort.abort());
  await assert.rejects(
    pc.forEach(
      () => {
        if (++seen > 500000) throw new Error('starved timer');
      },
      { signal: abort.signal },
    ),
    { name: 'AbortError' },
  );
  await timer;
  assert.ok(seen > 0);
});

test('bounded side inputs open before an independent live source', async () => {
  const p = new Pipeline(),
    calls = [];
  const side = p.from(async function* () {
    await delay(5);
    calls.push('side');
    yield 2;
  });
  const main = p.stream(function* () {
    calls.push('main');
    yield timestamped(1, 0);
  });
  assert.deepEqual(await main.mapWithSideInput(side.asSingleton(), (x, n) => x * n).collect(), [2]);
  assert.deepEqual(calls, ['side', 'main']);
});

test(
  'live input advances processing time while its next read is pending',
  { timeout: 10000 },
  async () => {
    const gate = Promise.withResolvers();
    const pc = new Pipeline()
      .live(
        async function* () {
          yield 5;
          await gate.promise;
          yield 6;
        },
        { timestamp: (v) => v, tickInterval: 5 },
      )
      .windowInto(fixedWindows(10), {
        early: { kind: 'processingTime', delay: 10 },
        accumulation: 'accumulating',
      })
      .combineGlobally(sum());
    const seen = [];
    await pc.forEachWindowed((row) => {
      seen.push([row.value, row.pane.timing]);
      if (row.pane.timing === 'early') gate.resolve();
    });
    assert.deepEqual(seen[0], [5, 'early']);
    assert.deepEqual(seen.at(-1), [11, 'onTime']);
  },
);

test('live watermark lag admits out-of-order data and drops expired rows', async () => {
  const p = new Pipeline();
  const plan = (lag) =>
    p
      .live(() => [1, 11, 2, 21], { timestamp: (t) => t, watermarkLag: lag })
      .windowInto(fixedWindows(10))
      .combineGlobally(sum());
  assert.deepEqual(await plan(0).collect(), [1, 11, 21]);
  assert.deepEqual(await plan(2).collect(), [3, 11, 21]);
  assert.throws(() => plan(-1), /Watermark lag/);
  assert.throws(() => p.live(() => [], { tickInterval: 2 ** 31 }), /timer range/);
});

test('an idle live input responds to cancellation and closes its clock', { timeout: 5000 }, async () => {
  const ac = new AbortController();
  const ready = Promise.withResolvers();
  const pc = new Pipeline().live(
    async function* (signal) {
      ready.resolve();
      await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
      yield 0;
    },
    { timestamp: (t) => t, tickInterval: 2 },
  );
  const done = pc.collect({ signal: ac.signal });
  await ready.promise;
  await delay(10);
  ac.abort();
  await assert.rejects(done, { name: 'AbortError' });
});

test(
  'an expanding transform yields to cancellation even with a single input',
  { timeout: 10000 },
  async () => {
    const ac = new AbortController();
    const pc = new Pipeline().create([1]).flatMap(function* (n) {
      while (true) yield n;
    });
    let count = 0;
    const timer = delay(5).then(() => ac.abort());
    await assert.rejects(
      pc.forEach(
        () => {
          if (++count > 100000) throw new Error('timer starved');
        },
        { signal: ac.signal },
      ),
      { name: 'AbortError' },
    );
    await timer;
    assert.ok(count > 0);
  },
);

test('cleared state releases global keys, preserving cells with active timers', async () => {
  const p = new Pipeline();
  const pc = p.create([kv('x', 1), kv('x', 2), kv('y', 3)]).stateful({
    create: () => [],
    process(v, ctx) {
      ctx.state.push(v);
      const saved = ctx.state;
      ctx.clearState();
      if (v === 3) ctx.setTimer('later', 1);
      return [saved];
    },
    onTimer(_, ctx) {
      const value = ctx.state;
      ctx.clearState();
      return [value];
    },
  });
  const { values, metrics } = await p.run({ pc });
  assert.deepEqual(values.pc, [[1], [2], [3], []]);
  const counters = metrics.steps.at(-1).counters;
  assert.equal(counters.statesCleared, 3);
  assert.equal(counters.statesExpired, undefined);
});

test('processing callbacks schedule future ticks without duplicating timer IDs', async () => {
  const pc = new Pipeline().stream(
    new TestStream().add(kv('k', 1), 0).advanceProcessingTimeBy(3).advanceProcessingTimeBy(2),
  );
  const output = pc.stateful({
    create: () => 0,
    process(_, ctx) {
      ctx.setTimer('next', 3, 'processingTime');
    },
    onTimer(timer, ctx) {
      if (++ctx.state === 1) ctx.setTimer(timer.id, 5, 'processingTime');
      return [timer.timestamp];
    },
  });
  assert.deepEqual(await output.collect(), [3, 5]);
});
