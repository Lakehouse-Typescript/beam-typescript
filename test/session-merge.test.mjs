import test from 'node:test';
import assert from 'node:assert/strict';
import { Pipeline, TestStream, afterProcessingTime, sessionWindows, sum, top } from 'beam-typescript';

test('extending a session past the watermark retires its late processing timer', async () => {
  const input = new TestStream()
    .add(1, 0)
    .advanceWatermarkTo(10)
    .add(2, 0)
    .add(3, 5)
    .advanceProcessingTimeBy(5)
    .advanceWatermarkTo(15);
  const results = await new Pipeline()
    .stream(input)
    .windowInto(sessionWindows(10), { allowedLateness: 20, late: afterProcessingTime(5) })
    .combineGlobally(sum())
    .collectWindowed();
  assert.deepEqual(
    results.map(({ window, pane, value }) => [window.start, window.end, pane.timing, value]),
    [
      [0, 10, 'onTime', 1],
      [0, 15, 'onTime', 5],
    ],
  );
});

test('top merges bounded partials in linear comparisons and retains source order for ties', () => {
  let comparisons = 0;
  const fn = top(128, (a, b) => {
    comparisons++;
    return a.rank - b.rank;
  });
  const partial = (side) => {
    const values = fn.create();
    for (let rank = 0; rank < 128; rank++) fn.add(values, { side, rank }, 0);
    return values;
  };
  const a = partial('left'),
    b = partial('right');
  const expected = [...a, ...b].sort((x, y) => y.rank - x.rank).slice(0, 128);
  comparisons = 0;
  assert.deepEqual(fn.extract(fn.merge(a, b)), expected);
  assert.ok(comparisons <= 128, 'at most one comparison per output value');
});
