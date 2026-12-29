# Beam TypeScript for batch and streaming data pipelines

Build TypeScript pipelines with an independent implementation of the
[Apache Beam programming model](https://beam.apache.org/documentation/programming-guide/). Run transforms
locally over arrays, files or live events. Group records by key, aggregate them by event time and update
results as each window fills.

Node.js 22.15+ · [Quick start](#quick-start) ·
[Features](https://github.com/Lakehouse-Typescript/beam-typescript/blob/main/FEATURES.md) ·
[Guide](https://github.com/Lakehouse-Typescript/beam-typescript/blob/main/GUIDE.md) ·
[Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) ·
[Notice](NOTICE)

## Quick start

From the checkout, run the [word count](examples/word-count.mjs) and [revenue](examples/revenue.mjs)
demos.

```sh
npm ci
npm run demo
```

To group your own sales by store, save this as `sales.mjs` in the built checkout and run
`node sales.mjs`.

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

The two west sales add up to 17. The east total is 8. To run the same code in a separate project, install
the archive produced by `npm pack`.

For sales stored in JSON Lines files, use `readJsonLines` from `beam-typescript/io`. It keeps
[large integer IDs](docs/semantics.md#publishing-data) exact when grouping orders by account.

<details>
<summary>Group out-of-order purchases into a session</summary>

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

</details>

[Pipeline guide](GUIDE.md) · [Execution and time](docs/semantics.md) ·
[Parquet and Iceberg](GUIDE.md#data-sources-and-sinks) · [Examples](examples)
