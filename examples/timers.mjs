import { Pipeline, TestStream, kv, fixedWindows } from 'beam-typescript';

const events = new TestStream()
  .add(kv('a', 3), 1000)
  .add(kv('b', 5), 2000)
  .add(kv('a', 8), 3000)
  .advanceWatermarkTo(5000);

const data = new Pipeline().stream(events).windowInto(fixedWindows(10000));
const batches = data.stateful({
  create: () => [],
  process(value, ctx) {
    ctx.state.push(value);
    // A new event moves this key's deadline forward.
    ctx.setTimer('idle', Math.min(ctx.timestamp + 2000, ctx.window.end - 1));
  },
  onTimer(_timer, ctx) {
    const batch = kv(ctx.key, ctx.state);
    ctx.clearState();
    return [batch];
  },
});
await batches.forEachWindowed(({ value: [key, values], timestamp }) =>
  console.log(timestamp, key, values.join(',')),
);
