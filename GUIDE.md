# Beam pipelines, windows and file adapters

[Quick start](README.md) · [Event time](#event-time-windows) ·
[Sources and sinks](#data-sources-and-sinks) · [Development](#development)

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
