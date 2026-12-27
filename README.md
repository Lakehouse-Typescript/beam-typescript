# Beam TypeScript

Build batch and streaming pipelines in TypeScript. Run the same transforms over arrays, files, live
events, and replayable streams. Group by key, aggregate by event time, and inspect each result as its
window fills.

Node.js 22.15+ · ES modules · [Features](FEATURES.md) · [Execution and time](docs/semantics.md) ·
[Examples](examples) · [Local checks](#development)

This independent implementation follows the
[Apache Beam programming model](https://beam.apache.org/documentation/programming-guide/). Jobs execute
in one Node.js process. The core library uses the Node.js standard library. The Parquet and Iceberg
adapters load through separate package imports.

## Quick start

From a checkout, install the development tools and run [word count](examples/word-count.mjs) and
[revenue by store](examples/revenue.mjs). Both examples run locally.

```sh
npm ci
npm run demo
```

Save the following as `sales.mjs` in the checkout after building the package. Run it with
`node sales.mjs`. The two sales in the west add up to 17. The east has a single sale of 8.

```js
import { Pipeline, kv, sum } from 'beam-typescript';

const sales = new Pipeline().create([
  { store: 'west', amount: 12 },
  { store: 'east', amount: 8 },
  { store: 'west', amount: 5 },
]);

const totals = sales.map((row) => kv(row.store, row.amount)).combinePerKey(sum());
await totals.forEach(([store, total]) => console.log(store, total));
```

For a separate project, run `npm pack` in the checkout. Install the resulting tarball in your application
with `npm install /path/to/beam-typescript-0.1.0.tgz`.

## Run several outputs together

A `PCollection<T>` describes a lazy computation. Pass named outputs to `Pipeline.run` to share each
upstream step. This example parses each line once and keeps invalid input for review.

```ts
import { Pipeline } from 'beam-typescript';
import { readText } from 'beam-typescript/io';

const p = new Pipeline();
const lines = p.apply(readText('orders.jsonl'));
const { output, errors } = lines.tryMap((line) => JSON.parse(line) as { store: string });
const counts = output.map((row) => row.store).countPerElement();
const { values, metrics } = await p.run({ counts, errors });
console.log(values.counts, values.errors.length, metrics.steps);
```

Use `collect()` for small results or pass a `PCollection` directly to any consumer of `AsyncIterable<T>`.
Each `for await (const row of output)` loop opens fresh sources and starts with fresh operator state.
Breaking out of a loop closes its execution. Use `output.iterate({ signal })` to pass a cancellation
signal or `forEach()` to run an async sink.

## Event-time windows

An early pane gives a running total. The watermark marks the window boundary. An event that arrives
within the next five seconds of watermark progress updates the total.

```ts
import { Pipeline, TestStream, afterCount, fixedWindows, sum } from 'beam-typescript';

const events = new TestStream<number>()
  .add(12, 1000)
  .add(8, 3000)
  .add(5, 2000)
  .advanceWatermarkTo(10000)
  .add(4, 8000);

const totals = new Pipeline()
  .stream(events)
  .windowInto(fixedWindows(10000), {
    early: afterCount(2),
    allowedLateness: 5000,
    accumulation: 'accumulating',
  })
  .combineGlobally(sum());

for await (const { pane, value } of totals.iterateWindowed()) {
  console.log(pane.timing, value);
}
```

This prints `early 20`, `onTime 25`, and `late 29`. All time values are milliseconds. See
[revenue](examples/revenue.mjs) for expired data and [timers](examples/timers.mjs) for a per-key
inactivity deadline.

Use `iterateWindowed({ signal })` to stream each value with its timestamp, window and pane. For
accumulating panes, replace the previous total for that key and window when a correction arrives. The
iterator runs the existing graph directly, so its metrics refer to the original pipeline steps.

For a live feed, pass a factory to
`p.live(signal => readEvents(signal), { timestamp: e => e.time, watermarkLag: 5000 })`. The runner
advances processing time while the source is idle. [Execution and time](docs/semantics.md) covers
explicit clocks, cancellation, and memory use.

### Merge out-of-order events

Use a session window to group purchases separated by less than five seconds. The last purchase arrives
with an event time of four seconds, bridging the first two sessions.

```js
import { Pipeline, TestStream, kv, sessionWindows, sum } from 'beam-typescript';

const orders = new TestStream()
  .add(kv('tea', 3), 0)
  .add(kv('tea', 4), 8000)
  .add(kv('tea', 2), 4000)
  .advanceWatermarkTo(13000);

const totals = new Pipeline().stream(orders).windowInto(sessionWindows(5000)).combinePerKey(sum());

for (const { value, window, pane } of await totals.collectWindowed()) {
  console.log(...value, window.start, window.end, pane.timing);
}
// tea 9 0 13000 onTime
```

The merged session spans `[0, 13000)`. A gap of exactly five seconds starts a new session. Use
`combinePerKey(top(3))` in place of `combinePerKey(sum())` to keep each product's three largest
purchases. Import `top` from `beam-typescript`.

## Data sources and sinks

| Import                    | Operations                                                                  |
| ------------------------- | --------------------------------------------------------------------------- |
| `beam-typescript`         | `create`, `from`, `live`, `stream`, `iterate`, `iterateWindowed`, `forEach` |
| `beam-typescript/io`      | `readText`, `writeText`, `readJsonLines`, `writeJsonLines`                  |
| `beam-typescript/parquet` | `readParquet`, `writeParquet` with `parquet-typescript`                     |
| `beam-typescript/iceberg` | `readIceberg`, `appendIceberg` with `iceberg-typescript`                    |
| `beam-typescript/coders`  | Composable binary encoders and decoders for Beam values                     |

Install the optional peers with `npm install parquet-typescript iceberg-typescript` in a consumer
project. The checkout includes both for development. Run `node examples/lakehouse.mjs` to write a Parquet
file, aggregate sales, and scan the newly committed Iceberg snapshot. The example uses temporary storage
and removes it on completion.

`readParquet(input, options)` accepts a path, `Uint8Array`, `ArrayBuffer`, a Parquet `RangeFile`, or a
source with `size` in bytes and `readRange(offset, length, signal?)`. Return exactly `length` bytes as a
`Uint8Array` or a promise for one. Beam forwards cancellation to range reads. The caller owns the source
and can reuse it across runs.

## Development

- `npm run build` emits JavaScript and declarations.
- `npm run check` checks formatting, type inference, runtime behavior, and a clean tarball install.
- `npm run test:coverage` reports local coverage.
- `npm run test:reference` compares pipelines and standard coder vectors with Apache Beam. See
  [the comparison guide](docs/verification.md) for Python setup.
- `node examples/word-count.mjs file.txt` counts words in your own files.

## License

[Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.
