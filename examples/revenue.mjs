// Run `npm run demo` from the repository root.

import { Pipeline, TestStream, kv, afterCount, fixedWindows, sum } from 'beam-typescript';

const sales = new TestStream()
  .add(kv('west', 12), 1000)
  .add(kv('west', 8), 3000)
  .add(kv('west', 5), 2000)
  .advanceWatermarkTo(10000)
  .add(kv('west', 4), 8000)
  .advanceWatermarkTo(15000)
  .add(kv('west', 100), 9000);

const totals = new Pipeline()
  .stream(sales)
  .windowInto(fixedWindows(10000), {
    allowedLateness: 5000,
    accumulation: 'accumulating',
    early: afterCount(2),
  })
  .combinePerKey(sum());

const metrics = await totals.forEachWindowed(({ value: [store, total], pane }) => {
  console.log(store, pane.timing, total);
});
console.log('Expired', metrics.steps.at(-1).counters.lateDropped);
