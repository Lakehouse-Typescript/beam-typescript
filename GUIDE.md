# Beam pipelines, windows and file adapters

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Features](FEATURES.md)

[Event time](#event-time-windows) ·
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

Replay a recorded array by passing it directly to `stream`. The pipeline snapshots the sequence when you
build it. Each run starts with a fresh clock and advances through the recorded watermarks.

```ts
import { Pipeline, timestamped, watermark } from 'beam-typescript';

const recorded = [timestamped({ station: 'Mühle', fare: 125 }, 1000), watermark(10000)];
const trips = new Pipeline().stream(recorded);
const first = await trips.collectWindowed();
const replay = await trips.collectWindowed();
```

Use `iterateWindowed({ signal })` to stream each value with its timestamp, window and pane. For
accumulating panes, replace the previous total for that key and window when a correction arrives. The
iterator runs the existing graph directly, so its metrics refer to the original pipeline steps.

For a live feed, pass a factory to
`p.live(signal => readEvents(signal), { timestamp: e => e.time, watermarkLag: 5000 })`. The runner
advances processing time while the source is idle. [Execution and time](docs/semantics.md) covers
explicit clocks, cancellation, and memory use.

### Pass event time to another pipeline

Use `iterateEvents({ signal })` to forward timestamped elements, processing ticks and output watermarks.
The iterator emits each element once, including elements that belong to several sliding windows.
`withWindow()` makes the original pane and window part of the value when the receiver needs them.

```ts
const second = new Pipeline().stream((signal) => trips.iterateEvents({ signal }));
const replayedTrips = await second.collectWindowed();
```

The [Flink example](examples/flink.mjs) passes a live collection to `beamSource(purchases)` from
`flink-typescript`. Install both packages and run `node examples/flink.mjs`. A Beam watermark of 10 ms
closes the window `[0, 10)` in both runners. The printed totals are 10, 15 and 26. The last purchase
arrives after the five-millisecond allowance and goes to the late output.

## Data sources and sinks

| Import                    | Operations                                                                                   |
| ------------------------- | -------------------------------------------------------------------------------------------- |
| `beam-typescript`         | `create`, `from`, `live`, `stream`, `iterate`, `iterateEvents`, `iterateWindowed`, `forEach` |
| `beam-typescript/io`      | `readText`, `writeText`, `readJsonLines`, `writeJsonLines`                                   |
| `beam-typescript/arrow`   | `readArrow`, `writeArrow` with `arrow-typescript`                                            |
| `beam-typescript/parquet` | `readParquet`, `writeParquet` with `parquet-typescript`                                      |
| `beam-typescript/iceberg` | `readIceberg`, `appendIceberg` with `iceberg-typescript`                                     |
| `beam-typescript/coders`  | Composable binary encoders and decoders for Beam values                                      |

Install the peers for the formats you use. The checkout includes all three for development.

### Arrow IPC

Install `arrow-typescript` alongside `beam-typescript`. Run [the Arrow example](examples/arrow.mjs) with
`node examples/arrow.mjs` to read an IPC file, filter by a microsecond timestamp and write a stream.
Int64 IDs, decimal coefficients and timestamp ticks stay exact as `bigint` values.

```ts
import { Pipeline } from 'beam-typescript';
import { readArrow, writeArrow } from 'beam-typescript/arrow';
import { field, schema, timestamp } from 'arrow-typescript';

const pipeline = new Pipeline();
const fields = schema([field('id', 'int64', false), field('created', timestamp('us', 'UTC'), false)]);
const orders = pipeline.apply(readArrow('orders.arrow', { format: 'file', columns: ['id', 'created'] }));
await orders.apply(writeArrow('orders.arrows', fields, { batchSize: 4096 }));
```

Choose the IPC format explicitly, including when the same source supports both access patterns.

- `format: 'file'` reads the footer and fetches selected columns by byte range. Pass a local path, bytes
  or a source with `size` and `readRange(offset, length, signal?)` or `readAt`. An OpenDAL snapshot works
  directly. `maxConcurrentReads` controls parallel range requests.
- `format: 'stream'` reads sequential chunks. Pass a path, bytes, a Web response body or a sync or async
  iterable of `Uint8Array` chunks. For a fresh HTTP request on each execution, pass a factory accepting
  the execution signal.

```ts
import { Pipeline } from 'beam-typescript';
import { readArrow } from 'beam-typescript/arrow';

const orders = new Pipeline().apply(
  readArrow(
    async (signal) => {
      const response = await fetch('https://example.org/orders.arrows', { signal });
      if (!response.ok || !response.body) throw new Error('Expected an Arrow stream');
      return response.body;
    },
    { format: 'stream', columns: ['id'] },
  ),
);
for await (const row of orders) console.log(row.id);
```

For finite exports produced by `writeArrow`, set `requireEndMarker: true` alongside
`format: 'stream'`. The reader then verifies the explicit IPC marker and the final transport read.
The default also accepts clean EOF between complete frames.

`writeArrow` publishes the completed stream atomically. Set `overwrite: true` to replace an existing
result after success. It also accepts `compression`, `dictionaryColumns` and a cancellation `signal`. See
[publishing data](docs/semantics.md#publishing-data) for batching and replay details.

### Parquet and Iceberg

Install `parquet-typescript` and `iceberg-typescript`. Run `node examples/lakehouse.mjs` to write a
Parquet file, aggregate sales, and scan the newly committed Iceberg snapshot. The example uses temporary
storage and removes it on completion.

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
