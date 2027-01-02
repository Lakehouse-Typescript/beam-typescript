# Beam TypeScript - Run batch and streaming pipelines locally

Count words in a file or update a store’s sales total as purchases arrive. This independent TypeScript
implementation of the
[Apache Beam programming model](https://beam.apache.org/documentation/programming-guide/) runs batch and
streaming pipelines locally on arrays, files and live events.

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Resume a file pipeline](#resume-a-file-pipeline) ·
[Features](https://github.com/Lakehouse-Typescript/beam-typescript/blob/main/FEATURES.md) ·
[Guide](https://github.com/Lakehouse-Typescript/beam-typescript/blob/main/GUIDE.md) ·
[Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) ·
[Notice](NOTICE)

## Quick start

Run both examples from the repository root.

```sh
npm ci
npm run demo
```

- [Word count](examples/word-count.mjs) finds seven words. `blue` appears three times.
- [Revenue](examples/revenue.mjs) updates the west store’s total from `20` to `25`, then to `29` when a
  late sale arrives.

To group sales by store, save this as `sales.mjs` in the repository root and run `node sales.mjs`.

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

You’ll see `west 17` and `east 8`. To use the same code in another project, install the archive that
`npm pack` creates.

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

## Resume a file pipeline

The [order sync][worked-example] reads Arrow files in batches and resumes after a restart. Compare the
final order ID and decimal amount to see which values cross the checkpoint unchanged.

[Pipeline guide](GUIDE.md) · [Execution and time](docs/semantics.md) ·
[Arrow, Parquet and Iceberg](GUIDE.md#data-sources-and-sinks) · [Examples](examples)

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `Pipeline`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { Pipeline } from 'beam-typescript'; console.log(Pipeline.name)")
```

[worked-example]:
  https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/order-changes.md
