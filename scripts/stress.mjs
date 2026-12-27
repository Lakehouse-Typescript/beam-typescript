import assert from 'node:assert/strict';
import { Pipeline, fixedWindows, kv, timestamped, watermark, sum } from 'beam-typescript';

const rows = Number(process.env.ROWS ?? 250000);
assert.ok(Number.isSafeInteger(rows) && rows > 0, 'ROWS must be a positive integer');
const width = 500;
const keys = 25;
const start = performance.now();
const data = new Pipeline().stream(function* () {
  for (let i = 0; i < rows; i++) {
    yield timestamped(kv(i, 1), i);
    if ((i + 1) % width === 0) yield watermark(i + 1);
  }
});

// Each row visits a fresh global key, then contributes to one fixed-window accumulator.
const totals = data
  .stateful({
    create: () => 0,
    process(value, ctx) {
      ctx.state += value;
      const output = kv(ctx.key % keys, ctx.state);
      ctx.clearState();
      return [output];
    },
  })
  .windowInto(fixedWindows(width))
  .combinePerKey(sum());

let total = 0,
  panes = 0;
const metrics = await totals.forEachWindowed(({ value: [key, n], window }) => {
  const expected = Math.ceil((Math.min(rows, window.end) - window.start - key) / keys);
  assert.equal(n, expected);
  total += n;
  panes++;
});
assert.equal(total, rows);
assert.equal(panes, Math.floor(rows / width) * keys + Math.min(keys, rows % width));
assert.equal(metrics.steps.find((s) => s.name === 'StatefulParDo').counters.statesCleared, rows);
console.log(rows, 'rows,', panes, 'panes,', Math.round(performance.now() - start), 'ms.');
