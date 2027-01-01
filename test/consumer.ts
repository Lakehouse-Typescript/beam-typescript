import {
  Pipeline,
  TestStream,
  kv,
  fixedWindows,
  sum,
  count,
  combineBy,
  afterCount,
  type PCollection,
  type KV,
  type WindowedValue,
  type Transform,
  type StreamEvent,
  timestamped,
  watermark,
} from 'beam-typescript';

function expectType<T>(_value: T): void {}
const p = new Pipeline();
const rows = p.create([{ name: 'blue', value: 2 }]);
expectType<AsyncIterable<{ name: string; value: number }>>(rows);
expectType<AsyncIterable<StreamEvent<{ name: string; value: number }>>>(rows.iterateEvents());
expectType<PCollection<{ name: string; value: number }>>(
  p.stream((signal) => rows.iterateEvents({ signal })),
);
const pairs = rows.map((row) => kv(row.name, row.value));
expectType<PCollection<KV<string, number>>>(pairs);
const sums = pairs.combinePerKey(sum());
const grouped = rows.groupBy('name');
const withCounts = rows.keyBy((row) => row.name).combinePerKey(count());
expectType<PCollection<KV<string, number>>>(withCounts);
expectType<PCollection<KV<string, number>>>(
  rows.keyBy((row) => row.name).combinePerKey(combineBy((row: { value: number }) => row.value, sum())),
);
const result = await p.run({ sums, grouped });
expectType<number>(result.values.sums[0]![1]);
expectType<string>(result.values.grouped[0]![1][0]!.name);
const side = pairs.asMap();
expectType<PCollection<number>>(rows.mapWithSideInput(side, (row, map) => map.get(row.name) ?? 0));
const joined = sums.join(p.create([kv('blue', true)]));
expectType<PCollection<KV<string, readonly [number, boolean]>>>(joined);
const values = pairs
  .values()
  .map(async (v) => v + 1)
  .flatMap(function* (v) {
    yield String(v);
  });
const asLength: Transform<string, PCollection<number>> = (input) => input.map((s) => s.length);
expectType<PCollection<number>>(values.apply(asLength));
expectType<PCollection<number>>(p.create([null, 1]).filter((v) => v !== null));
const numeric = p.create([1]);
const text = p.create(['one']);
expectType<PCollection<string | number>>(p.flatten([numeric, text]));
expectType<PCollection<string | number>>(text.flatten(numeric));
expectType<PCollection<string | number | boolean>>(text.flatten(numeric, p.create([false])));
// @ts-expect-error Both branches contribute elements.
expectType<PCollection<number>>(p.flatten([numeric, text]));
const source = new TestStream<KV<string, number>>().add(kv('a', 3), 0).advanceWatermarkTo(10);
const stream = p.stream(source).windowInto(fixedWindows(10), { early: afterCount(2) });
expectType<WindowedValue<KV<string, number>>[]>(await stream.combinePerKey(sum()).collectWindowed());
expectType<AsyncIterable<WindowedValue<KV<string, number>>>>(
  stream.combinePerKey(sum()).iterateWindowed(),
);
const totals = stream.stateful({
  create: () => 0,
  process(value, ctx) {
    ctx.state += value;
    ctx.setTimer('expiry', ctx.window.end - 1);
    return [ctx.state];
  },
  onTimer(_timer, ctx) {
    return [ctx.state];
  },
});
expectType<PCollection<number>>(totals);
expectType<PCollection<number>>(
  p.stream(function* (): Generator<StreamEvent<number>> {
    yield timestamped(1, 0);
    yield watermark(10);
  }),
);
expectType<PCollection<number>>(
  p.create([1]).parDo((value, ctx) => {
    ctx.counter('n');
    return [value];
  }),
);
// @ts-expect-error Keyed transforms require pairs.
rows.groupByKey();
// @ts-expect-error An amount is a number.
rows.map((row) => row.value.toLowerCase());
// @ts-expect-error A sum requires numeric values.
p.create([kv('id', 'text')]).combinePerKey(sum());
// @ts-expect-error Side input retains its value type.
rows.mapWithSideInput(side, (_row, map) => map.get(42));
// @ts-expect-error Join keys must match.
pairs.join(p.create([kv(1, 3)]));
// @ts-expect-error A field selector must be a row key.
rows.groupBy('missing');

import { readJsonLines, readText, writeText, writeJsonLines } from 'beam-typescript/io';
import { kvCoder, stringUtf8Coder, varIntCoder } from 'beam-typescript/coders';
const input = p.apply(
  readJsonLines('rows.jsonl', { largeIntegers: 'string', parse: (item) => String(item) }),
);
expectType<PCollection<string>>(input);
// @ts-expect-error JSON readers accept bigint, string or number for large integers.
readJsonLines('rows.jsonl', { largeIntegers: 'auto' });
expectType<PCollection<string>>(p.apply(readText('lines.txt')));
void input.apply(writeText('out.txt'));
void rows.apply(writeJsonLines('out.jsonl'));
const coder = kvCoder(stringUtf8Coder, varIntCoder);
expectType<KV<string, bigint>>(coder.decode(coder.encode(kv('n', 1n))));
// @ts-expect-error Integer wire values use bigint.
coder.encode(kv('a', 1));
// @ts-expect-error Text output requires strings.
rows.apply(writeText('invalid.txt'));
// @ts-expect-error Only a pipeline can construct a collection.
new (await import('beam-typescript')).PCollection();
const live = p.live(() => [{ time: 7, amount: 3 }], { timestamp: (row) => row.time, watermarkLag: 1 });
expectType<PCollection<number>>(live.map((row) => row.amount));

const recorded = [timestamped(kv('Berlin', 9007199254740993n), 0), watermark(5)] as const;
expectType<PCollection<KV<string, bigint>>>(p.stream(recorded));
// @ts-expect-error Rows without event clocks belong in create().
p.stream([{ name: 'Berlin' }]);
