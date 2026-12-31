import test from 'node:test';
import assert from 'node:assert/strict';
import {
  Pipeline,
  TestStream,
  kv,
  fixedWindows,
  globalWindows,
  slidingWindows,
  sessionWindows,
  assignWindows,
  afterCount,
  afterProcessingTime,
  afterAny,
  afterAll,
  MAX_TIMESTAMP,
  sum,
  mean,
  top,
  latest,
  toList,
  timestamped,
  watermark,
  processingTime,
} from 'beam-typescript';

test('half-open intervals, negative times and normalized offsets', () => {
  const fixed = fixedWindows(10, -2);
  assert.deepEqual(assignWindows(fixed, -3), [{ start: -12, end: -2 }]);
  assert.deepEqual(assignWindows(fixed, -2), [{ start: -2, end: 8 }]);
  assert.deepEqual(assignWindows(fixed, 8), [{ start: 8, end: 18 }]);
  assert.deepEqual(assignWindows(slidingWindows(10, 3, -1), -1), [
    { start: -1, end: 9 },
    { start: -4, end: 6 },
    { start: -7, end: 3 },
    { start: -10, end: 0 },
  ]);
  assert.deepEqual(assignWindows(slidingWindows(2, 10), 5), []);
  assert.deepEqual(assignWindows(sessionWindows(5), 0), [{ start: 0, end: 5 }]);
  assert.deepEqual(assignWindows(globalWindows(), 1), [{ start: -Infinity, end: Infinity }]);
});

test('window validation rejects unsafe times, periods and malformed triggers', () => {
  const p = new Pipeline().create([]);
  for (const invalid of [
    () => fixedWindows(0),
    () => fixedWindows(1.5),
    () => slidingWindows(10, 0),
    () => sessionWindows(-1),
    () => slidingWindows(100001, 1),
    () => afterCount(0),
    () => afterProcessingTime(-1),
    () => afterAll(),
    () => timestamped('a', Infinity),
    () => watermark(NaN),
    () => processingTime(-1),
    () => assignWindows(fixedWindows(1), MAX_TIMESTAMP + 1),
    () => assignWindows(sessionWindows(Number.MAX_SAFE_INTEGER), 1),
    () => p.windowInto({ kind: 'invalid' }),
    () => p.windowInto(fixedWindows(3), { accumulation: 'none' }),
    () => p.windowInto(globalWindows(), { timestampCombiner: 'sum' }),
    () => p.windowInto(globalWindows(), { early: { kind: 'bad' } }),
    () => p.windowInto(globalWindows(), { allowedLateness: -1 }),
  ])
    assert.throws(invalid);
  const s = new TestStream().advanceWatermarkTo(0);
  assert.throws(() => s.advanceWatermarkTo(0), /increase/);
  s.advanceWatermarkToInfinity();
  assert.throws(() => s.add(1, 1), /finished/);
  assert.throws(() => s.advanceProcessingTimeBy(1), /finished/);
});

test('sliding memberships expand for window-aware operators and stay compact through ordinary maps', async () => {
  const p = new Pipeline();
  let calls = 0;
  const pc = p
    .create([2, 4])
    .withTimestamps((v) => v)
    .windowInto(slidingWindows(4, 2))
    .map((v) => {
      calls++;
      return v;
    });
  assert.deepEqual(await pc.collect(), [2, 4]);
  assert.equal(calls, 2);
  assert.deepEqual(
    (await pc.collectWindowed()).map((r) => r.window.start),
    [2, 0, 4, 2],
  );
  assert.deepEqual(await pc.parDo((v, ctx) => [[v, ctx.window.start, ctx.timestamp]]).collect(), [
    [2, 2, 2],
    [2, 0, 2],
    [4, 4, 4],
    [4, 2, 4],
  ]);
  assert.deepEqual(await pc.windowInto(globalWindows()).count().collect(), [2]);
  assert.deepEqual(
    (await pc.count().collectWindowed()).map((r) => [r.window.start, r.value]),
    [
      [0, 1],
      [2, 2],
      [4, 1],
    ],
  );
  assert.deepEqual(await pc.windowInto(slidingWindows(1, 10)).collect(), []);
});

test('session bridges merge out of order per key, touching intervals stay separate', async () => {
  const p = new Pipeline();
  const rows = [
    ['a', 0],
    ['a', 8],
    ['b', 4],
    ['a', 4],
    ['a', 13],
    ['a', -4],
  ];
  const pc = p
    .create(rows)
    .withTimestamps((r) => r[1])
    .windowInto(sessionWindows(5));
  const grouped = await pc.groupByKey().collectWindowed();
  assert.deepEqual(
    grouped.map(({ window, value: [key, vs] }) => [
      key,
      window.start,
      window.end,
      vs.sort((a, b) => a - b),
    ]),
    [
      ['b', 4, 9, [4]],
      ['a', -4, 13, [-4, 0, 4, 8]],
      ['a', 13, 18, [13]],
    ],
  );
  for (const [fn, expected] of [
    [sum(), 8],
    [mean(), 2],
    [top(2), [8, 4]],
    [latest(), 8],
  ]) {
    const values = await pc.combinePerKey(fn).collect();
    assert.deepEqual(values[1], ['a', expected]);
  }
});

test('randomized session membership agrees with an independent sorted interval sweep', async () => {
  let seed = 4321;
  const next = (n) => {
    seed = (Math.imul(seed, 1103515245) + 12345) >>> 0;
    return seed % n;
  };
  const p = new Pipeline();
  for (let trial = 0; trial < 20; trial++) {
    const gap = next(10) + 1;
    const data = Array.from({ length: 100 }, () => next(500) - 250);
    const expected = [];
    for (const t of data.slice().sort((a, b) => a - b)) {
      const last = expected.at(-1);
      if (last && last[1] > t) {
        last[1] = t + gap;
        last[2]++;
      } else expected.push([t, t + gap, 1]);
    }
    const actual = await p
      .create(data)
      .withTimestamps((v) => v)
      .windowInto(sessionWindows(gap))
      .count()
      .collectWindowed();
    assert.deepEqual(
      actual.map((x) => [x.window.start, x.window.end, x.value]),
      expected,
    );
  }
});

function paneRows(rows) {
  return rows.map((r) => [r.value, r.pane.timing, r.pane.index, r.pane.isFirst, r.pane.isLast]);
}

test('distinct skips empty discarding panes without changing the underlying counts', async () => {
  for (const spec of [fixedWindows(10), sessionWindows(10)]) {
    const p = new Pipeline();
    const rows = p
      .stream(new TestStream().add('a', 0).advanceWatermarkTo(10))
      .windowInto(spec, { early: afterCount(1) });
    const distinct = rows.distinct();
    const { values } = await p.run({
      counts: rows.countPerElement(),
      keys: distinct.withWindow(),
      total: distinct.windowInto(fixedWindows(10)).count(),
    });
    assert.deepEqual(values.counts, [
      ['a', 1],
      ['a', 0],
    ]);
    assert.deepEqual(paneRows(values.keys), [['a', 'early', 0, true, false]]);
    assert.deepEqual(values.total, [1]);
  }
});

test('distinct preserves nonempty on-time, accumulating and late panes', async () => {
  const events = new TestStream().add('a', 1).add('a', 2).add('b', 3).advanceWatermarkTo(10).add('a', 4);
  for (const accumulation of ['discarding', 'accumulating']) {
    const rows = await new Pipeline()
      .stream(events)
      .windowInto(fixedWindows(10), { early: afterCount(2), allowedLateness: 5, accumulation })
      .distinct()
      .collectWindowed();
    const panes = (key) =>
      rows.filter(({ value }) => value === key).map(({ pane }) => [pane.timing, pane.index]);
    assert.deepEqual(panes('a'), [
      ['early', 0],
      ...(accumulation === 'accumulating' ? [['onTime', 1]] : []),
      ['late', 2],
    ]);
    assert.deepEqual(panes('b'), [['onTime', 0]]);
  }
});

test('the default trigger observes expiry exactly at end plus allowed lateness', async () => {
  const p = new Pipeline();
  const s = new TestStream()
    .add(3, 1)
    .advanceWatermarkTo(9)
    .add(5, 0)
    .advanceWatermarkTo(10)
    .add(7, 2)
    .advanceWatermarkTo(14)
    .add(9, 4)
    .advanceWatermarkTo(15)
    .add(100, 3)
    .advanceWatermarkToInfinity();
  const pc = p.stream(s).windowInto(fixedWindows(10), { allowedLateness: 5 }).combineGlobally(sum());
  const { values, metrics } = await p.run({ data: pc.withWindow() });
  assert.deepEqual(paneRows(values.data), [
    [8, 'onTime', 0, true, false],
    [7, 'late', 1, false, false],
    [9, 'late', 2, false, false],
  ]);
  assert.equal(metrics.steps.find((s) => s.name === 'CombineGlobally').counters.lateDropped, 1);
  assert.ok(values.data.every((r) => r.timestamp === 9));
});

test('early and late count triggers reset per pane and flush residual late data at expiry', async () => {
  const s = new TestStream()
    .add(2, 2)
    .add(3, 3)
    .add(4, 4)
    .advanceWatermarkTo(10)
    .add(5, 5)
    .add(6, 6)
    .add(7, 7)
    .advanceWatermarkTo(20);
  for (const [accumulation, totals] of [
    ['accumulating', [5, 9, 20, 27]],
    ['discarding', [5, 4, 11, 7]],
  ]) {
    const pc = new Pipeline()
      .stream(s)
      .windowInto(fixedWindows(10), {
        early: afterCount(2),
        late: afterCount(2),
        allowedLateness: 10,
        accumulation,
      })
      .combineGlobally(sum());
    assert.deepEqual(paneRows(await pc.collectWindowed()), [
      [totals[0], 'early', 0, true, false],
      [totals[1], 'onTime', 1, false, false],
      [totals[2], 'late', 2, false, false],
      [totals[3], 'late', 3, false, true],
    ]);
  }
});

test('time and count triggers compose against virtual processing time', async () => {
  const s = new TestStream()
    .add(1, 0)
    .advanceProcessingTimeBy(5)
    .add(2, 1)
    .add(3, 2)
    .advanceProcessingTimeBy(3)
    .add(4, 3)
    .advanceProcessingTimeBy(5)
    .advanceWatermarkTo(10);
  const p = new Pipeline(),
    stream = p.stream(s);
  for (const [early, expected] of [
    [afterAny(afterCount(2), afterProcessingTime(5)), [[1], [2, 3], [4], []]],
    [afterAll(afterCount(2), afterProcessingTime(5)), [[1, 2], [3, 4], []]],
  ]) {
    const rows = await stream
      .windowInto(fixedWindows(10), { early })
      .combineGlobally(toList())
      .collect();
    assert.deepEqual(rows, expected);
  }
  const global = stream.windowInto(globalWindows(), {
    early: afterCount(2),
    accumulation: 'accumulating',
  });
  assert.deepEqual(await global.combineGlobally(sum()).collect(), [3, 10, 10]);
});

test('late processing-time firing keeps immutable accumulating snapshots', async () => {
  const s = new TestStream()
    .add(1, 1)
    .advanceWatermarkTo(10)
    .add(2, 1)
    .advanceProcessingTimeBy(3)
    .add(3, 1);
  const input = new Pipeline().stream(s).windowInto(fixedWindows(10), {
    allowedLateness: 4,
    late: afterProcessingTime(3),
    accumulation: 'accumulating',
  });
  assert.deepEqual(await input.combineGlobally(toList()).collect(), [[1], [1, 2], [1, 2, 3]]);
});

test('event timestamp combiners hold the output watermark for downstream windows', async () => {
  const s = new TestStream().add(3, 1).add(4, 4).advanceWatermarkTo(9).advanceWatermarkTo(10);
  for (const [timestampCombiner, t] of [
    ['earliest', 1],
    ['latest', 4],
    ['end', 9],
  ]) {
    const pc = new Pipeline()
      .stream(s)
      .windowInto(fixedWindows(10), { timestampCombiner })
      .combineGlobally(sum());
    assert.equal((await pc.collectWindowed())[0].timestamp, t);
    assert.deepEqual(await pc.windowInto(fixedWindows(1)).combineGlobally(sum()).collect(), [7]);
  }
});

test('flatten forwards the minimum live watermark and aligns processing clocks', async () => {
  const p = new Pipeline();
  const fast = p.stream(
    new TestStream().advanceProcessingTimeBy(20).add(kv('a', 1), 1).advanceWatermarkTo(100),
  );
  const slow = p.stream(
    new TestStream().advanceProcessingTimeBy(3).advanceWatermarkTo(0).add(kv('a', 3), 2),
  );
  const inputs = fast.flatten(slow).windowInto(fixedWindows(10));
  assert.deepEqual(await inputs.combinePerKey(sum()).collect(), [['a', 4]]);
});

test('test stream snapshot is deterministic across runs', async () => {
  const s = new TestStream().add(2, 2);
  const data = new Pipeline().stream(s).windowInto(fixedWindows(5)).count();
  s.add(3, 3);
  assert.deepEqual(await data.collect(), [1]);
  assert.deepEqual(await data.collect(), [1]);
});

test('rewindowing inherits allowed lateness and accepts an explicit reset', async () => {
  const p = new Pipeline();
  const source = p
    .stream(new TestStream().add(1, 1).advanceWatermarkTo(10).add(2, 2))
    .windowInto(fixedWindows(20), { allowedLateness: 5 });
  assert.deepEqual(await source.windowInto(fixedWindows(10)).combineGlobally(sum()).collect(), [1, 2]);
  assert.deepEqual(
    await source.windowInto(fixedWindows(10), { allowedLateness: 0 }).combineGlobally(sum()).collect(),
    [1],
  );
});

test('advancing a watermark releases only the expired prefix of active sessions', async () => {
  const s = new TestStream()
    .add(1, 0)
    .add(2, 5)
    .add(3, 10)
    .add(4, 15)
    .advanceWatermarkTo(10)
    .add(5, 12)
    .advanceWatermarkTo(15)
    .add(6, 16);
  const data = new Pipeline().stream(s).windowInto(sessionWindows(4)).combineGlobally(sum());
  const rows = await data.collectWindowed();
  assert.deepEqual(
    rows.map((x) => [x.window.start, x.window.end, x.value]),
    [
      [0, 4, 1],
      [5, 9, 2],
      [10, 20, 18],
    ],
  );
});

test('direct assignment validates literal specs before expanding memberships', () => {
  assert.throws(
    () => assignWindows({ kind: 'sliding', size: 200000, period: 1, offset: 0 }, 10),
    /fan-out/,
  );
  assert.throws(() => assignWindows({ kind: 'session', gap: -5 }, 10), /gap/);
  assert.deepEqual(assignWindows({ kind: 'fixed', size: 5, offset: 12 }, 9), [{ start: 7, end: 12 }]);
});

test('an accumulating early pane keeps the earliest timestamp available to the next grouping', async () => {
  const stream = new TestStream().add(3, 1).add(2, 3).advanceWatermarkTo(8).advanceWatermarkTo(10);
  const first = new Pipeline()
    .stream(stream)
    .windowInto(fixedWindows(10), {
      early: afterCount(2),
      accumulation: 'accumulating',
      timestampCombiner: 'earliest',
    })
    .combineGlobally(sum());
  const final = first.windowInto(fixedWindows(2)).combineGlobally(toList());
  assert.deepEqual(await final.collect(), [[5, 5]]);
});

test('recorded arrays replay elements, both clocks and late panes across runs', async () => {
  const events = [
    timestamped(kv(['Mühle', 9007199254740993n], 10), 1),
    processingTime(4),
    watermark(10),
    timestamped(kv(['Mühle', 9007199254740993n], -2), 9),
    watermark(15),
    timestamped(kv(['Mühle', 9007199254740993n], 99), 1),
    watermark(Infinity),
  ];
  const options = { allowedLateness: 5, accumulation: 'accumulating', early: afterProcessingTime(4) };
  const totals = (source) =>
    new Pipeline().stream(source).windowInto(fixedWindows(10), options).combinePerKey(sum());
  const reference = await totals(() => events).collectWindowed();
  const batch = totals(events);
  events.length = 0;
  assert.deepEqual(await batch.collectWindowed(), reference);
  assert.deepEqual(await batch.collectWindowed(), reference);
  assert.deepEqual(
    reference.map(({ pane, value }) => [pane.timing, value[1]]),
    [
      ['early', 10],
      ['onTime', 10],
      ['late', 8],
    ],
  );
  const p = new Pipeline();
  const merged = p
    .stream([timestamped('left', -1), watermark(0)])
    .flatten(p.stream([timestamped('right', 7), watermark(10)]));
  assert.deepEqual((await merged.collectWindowed()).map((r) => [r.value, r.timestamp]).sort(), [
    ['left', -1],
    ['right', 7],
  ]);
});

test('recorded clocks reject the same invalid sequences as a live source', async () => {
  for (const [events, pattern] of [
    [[watermark(8), watermark(8)], /strictly increase/],
    [[processingTime(8), processingTime(7)], /move backwards/],
    [[watermark(Infinity), timestamped('late', 0)], /after final watermark/],
    [[{ kind: 'element', value: 1, timestamp: 0.5 }], /timestamp/i],
    [[{ kind: 'other' }], /invalid stream event/i],
  ]) {
    for (const source of [events, () => events]) {
      await assert.rejects(new Pipeline().stream(source).collect(), pattern);
    }
  }
});
