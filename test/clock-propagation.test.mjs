import test from 'node:test';
import assert from 'node:assert/strict';
import {
  Pipeline,
  TestStream,
  afterCount,
  afterProcessingTime,
  fixedWindows,
  kv,
  sessionWindows,
  slidingWindows,
  sum,
  toList,
} from 'beam-typescript';

function delayed(source, via) {
  const input = new Pipeline()
    .stream(source)
    .windowInto(fixedWindows(10), { early: afterProcessingTime(100) });
  if (via === 'pane') return input.combinePerKey(sum()).filter(([, total]) => total > 0);
  return input.stateful({
    create: () => 0,
    process(value, ctx) {
      ctx.state = value;
      ctx.setTimer('publish', 100, 'processingTime');
    },
    onTimer(_, ctx) {
      return [kv(ctx.key, ctx.state)];
    },
  });
}

for (const via of ['pane', 'timer']) {
  test(`a processing-time ${via} schedules downstream work from the current tick`, async () => {
    const events = new TestStream()
      .add(kv('k', 7), 1)
      .advanceProcessingTimeBy(100)
      .advanceProcessingTimeBy(5);
    const output = delayed(events, via).stateful({
      create: () => 0,
      process(value, ctx) {
        ctx.state = value;
        ctx.setTimer('flush', ctx.processingTime + 5, 'processingTime');
        return [['scheduled', ctx.processingTime]];
      },
      onTimer(timer, ctx) {
        return [['fired', timer.timestamp, ctx.processingTime, ctx.state]];
      },
    });
    const expected = [
      ['scheduled', 100],
      ['fired', 105, 105, 7],
    ];
    assert.deepEqual(await output.collect(), expected);
    assert.deepEqual(await output.collect(), expected);
  });

  test(`a ${via} on the final tick starts a fresh downstream processing delay`, async () => {
    const events = new TestStream().add(kv('k', 7), 1).advanceProcessingTimeBy(100);
    const output = delayed(events, via)
      .windowInto(fixedWindows(10), { early: afterProcessingTime(5) })
      .combinePerKey(sum());
    assert.deepEqual(
      (await output.collectWindowed()).map(({ pane, value }) => [pane.timing, value]),
      [['onTime', ['k', 7]]],
    );
  });
}

test('a due timer fires before a same-tick upstream result can replace it', async () => {
  const events = new TestStream()
    .add(kv('k', 1), 1)
    .advanceProcessingTimeBy(10)
    .advanceProcessingTimeBy(10);
  const output = new Pipeline()
    .stream(events)
    .stateful({
      create: () => null,
      process(value, ctx) {
        ctx.setTimer('next', 10, 'processingTime');
        return [kv(ctx.key, value)];
      },
      onTimer(_, ctx) {
        return [kv(ctx.key, 2)];
      },
    })
    .stateful({
      create: () => null,
      process(value, ctx) {
        ctx.state = value;
        ctx.setTimer('flush', ctx.processingTime + 10, 'processingTime');
      },
      onTimer(_, ctx) {
        return [[ctx.state, ctx.processingTime]];
      },
    });
  assert.deepEqual(await output.collect(), [
    [1, 10],
    [2, 20],
  ]);
});

test('processing firings release only their own timestamp holds before polling for more data', async () => {
  const seen = [];
  const output = new Pipeline()
    .stream(function* () {
      yield* new TestStream()
        .add(kv('a', 3), 1)
        .advanceProcessingTimeBy(2)
        .add(kv('b', 7), 3)
        .advanceWatermarkTo(8)
        .advanceProcessingTimeBy(3);
      seen.push('tick 5');
      yield { kind: 'processingTime', timestamp: 7 };
      seen.push('tick 7');
    })
    .windowInto(fixedWindows(10), { timestampCombiner: 'earliest', early: afterProcessingTime(5) })
    .combinePerKey(sum())
    .filter(([, amount]) => amount > 0)
    .windowInto(fixedWindows(2))
    .combinePerKey(sum());
  await output.forEach((pair) => seen.push(pair));
  assert.deepEqual(seen, [['a', 3], 'tick 5', ['b', 7], 'tick 7']);
});

test('a count firing releases a discarded timestamp and keeps an accumulating hold', async () => {
  for (const accumulation of ['discarding', 'accumulating']) {
    const seen = [];
    const output = new Pipeline()
      .stream(function* () {
        yield* new TestStream().add(1, 1).advanceWatermarkTo(8).add(2, 5);
        seen.push('next input');
      })
      .windowInto(fixedWindows(10), {
        early: afterCount(2),
        timestampCombiner: 'earliest',
        accumulation,
      })
      .combineGlobally(sum())
      .filter((n) => n > 0)
      .windowInto(fixedWindows(2))
      .combineGlobally(toList());
    await output.forEach((values) => seen.push(values));
    assert.deepEqual(seen, accumulation === 'discarding' ? [[3], 'next input'] : ['next input', [3, 3]]);
  }
});

test('advancing a latest timestamp releases the earlier window while the group stays open', async () => {
  const seen = [];
  const output = new Pipeline()
    .stream(function* () {
      yield* new TestStream().add(1, 1).add(2, 1).advanceWatermarkTo(8).add(4, 7);
      seen.push('next input');
    })
    .windowInto(fixedWindows(10), {
      early: afterCount(2),
      accumulation: 'accumulating',
      timestampCombiner: 'latest',
    })
    .combineGlobally(sum())
    .windowInto(fixedWindows(2))
    .combineGlobally(sum());
  await output.forEach((value) => seen.push(value));
  assert.deepEqual(seen, [3, 'next input', 7]);
});

test('late corrections reach shorter downstream windows in both accumulation modes', async () => {
  const input = new TestStream()
    .add(2, 1)
    .advanceWatermarkTo(10)
    .add(3, 2)
    .advanceWatermarkTo(15)
    .add(100, 3);
  for (const timestampCombiner of ['earliest', 'latest']) {
    for (const accumulation of ['accumulating', 'discarding']) {
      const output = new Pipeline()
        .stream(input)
        .windowInto(fixedWindows(10), { allowedLateness: 5, timestampCombiner, accumulation })
        .combineGlobally(sum());
      const corrected = accumulation === 'accumulating' ? 5 : 3;
      assert.deepEqual(
        (await output.collectWindowed()).map(({ value, timestamp }) => [value, timestamp]),
        [
          [2, 1],
          [corrected, 9],
        ],
      );
      assert.deepEqual(await output.windowInto(fixedWindows(2)).combineGlobally(sum()).collect(), [
        2,
        corrected,
      ]);
      const strict = output.windowInto(fixedWindows(2), { allowedLateness: 0 });
      assert.deepEqual(await strict.combineGlobally(sum()).collect(), [2]);
    }
  }
});

test('only eligible event timestamps influence a pane, while every accepted value contributes', async () => {
  const cases = [
    [new TestStream().advanceWatermarkTo(8).add(1, 1), 1, 9],
    [new TestStream().advanceWatermarkTo(8).add(1, 1).add(2, 8), 3, 8],
    [new TestStream().add(1, 5).advanceWatermarkTo(8).add(2, 3), 3, 5],
    [new TestStream().advanceWatermarkTo(10).add(1, 1), 1, 9],
  ];
  for (const timestampCombiner of ['earliest', 'latest']) {
    for (const [events, total, expected] of cases) {
      const output = new Pipeline()
        .stream(events)
        .windowInto(fixedWindows(10), { allowedLateness: 5, timestampCombiner })
        .combineGlobally(sum());
      assert.deepEqual(
        (await output.collectWindowed()).map(({ value, timestamp }) => [value, timestamp]),
        [[total, expected]],
      );
    }
  }
});

test('a second sliding window can hold the output watermark for a late correction', async () => {
  const events = new TestStream().add(2, 1).advanceWatermarkTo(10).add(3, 2);
  const output = new Pipeline()
    .stream(events)
    .windowInto(slidingWindows(20, 10), {
      allowedLateness: 5,
      accumulation: 'accumulating',
      timestampCombiner: 'earliest',
    })
    .combineGlobally(sum());
  assert.deepEqual(
    (await output.collectWindowed()).map(({ window, pane, value, timestamp }) => [
      window.start,
      pane.timing,
      value,
      timestamp,
    ]),
    [
      [-10, 'onTime', 2, 1],
      [-10, 'late', 5, 2],
      [0, 'onTime', 5, 1],
    ],
  );
});

test('a session bridge keeps the active timestamp and all accumulated values', async () => {
  const events = new TestStream().add(1, 0).add(2, 8).advanceWatermarkTo(8).add(4, 4);
  const output = new Pipeline()
    .stream(events)
    .windowInto(sessionWindows(5), {
      allowedLateness: 10,
      accumulation: 'accumulating',
      timestampCombiner: 'earliest',
    })
    .combineGlobally(sum());
  assert.deepEqual(
    (await output.collectWindowed()).map(({ window, value, timestamp }) => [
      window.start,
      window.end,
      value,
      timestamp,
    ]),
    [
      [0, 5, 1, 0],
      [0, 13, 7, 8],
    ],
  );
});
