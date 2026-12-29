import { Pipeline, type PCollection } from 'beam-typescript';
import { readParquet, writeParquet } from 'beam-typescript/parquet';
import { readIceberg, appendIceberg } from 'beam-typescript/iceberg';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable, bindTable } from 'iceberg-typescript/table';

import { readArrow, writeArrow, type ArrowRow } from 'beam-typescript/arrow';
import { field, schema as arrowSchema, timestamp } from 'arrow-typescript';

function expectType<T>(_value: T): void {}
const p = new Pipeline();
const data = p.create([{ name: 'one', value: 1 }]);
void data.apply(writeParquet('file.parquet', [{ name: 'name', type: 'string' }]));
const parquet = p.apply(readParquet('file.parquet', { columns: ['name'] }));
void readParquet(new ArrayBuffer(16));
void readParquet({
  size: 16,
  readRange(offset, length, signal) {
    signal?.throwIfAborted();
    return new Uint8Array(16).subarray(offset, offset + length);
  },
});
expectType<PCollection<Record<string, unknown>>>(parquet);
const schema = defineSchema([required('name', 'string'), required('value', 'int')]);
const local = await LocalTable.create('events', schema);
const bound = bindTable(local, schema);
const { table } = await data.apply(appendIceberg(bound));
const fromTable = p.apply(readIceberg(table));
expectType<PCollection<string>>(fromTable.map((row) => row.name));
expectType<PCollection<number>>(fromTable.map((row) => row.value));
void data.apply(appendIceberg(local));
void p.apply(readIceberg(local, { columns: ['name'] }));
// @ts-expect-error Schema requires the value field.
void p.create([{ name: 'missing' }]).apply(appendIceberg(bound));
const projected = p.apply(readIceberg(table, { columns: ['name'] }));
expectType<PCollection<string>>(projected.map((v) => v.name));
// @ts-expect-error This scan only returns name.
projected.map((v) => v.value);
// @ts-expect-error Only bound fields may be selected.
readIceberg(table, { columns: ['bogus'] });

const fields = arrowSchema([field('id', 'int64', false), field('at', timestamp('us', 'UTC'), false)]);
const events = p.create([{ id: 9007199254740993n, at: -1n }]);
void events.apply(writeArrow('output.arrows', fields, { batchSize: 128, compression: 'lz4' }));
expectType<PCollection<ArrowRow>>(p.apply(readArrow('events.arrows', { format: 'stream' })));
const preview = p.apply(readArrow('events.arrow', { format: 'file', columns: ['id'] }));
expectType<PCollection<Record<'id', unknown>>>(preview);
// @ts-expect-error This projection only includes id.
preview.map((row) => row.at);
const snapshot = {
  size: 16,
  async *[Symbol.asyncIterator]() {
    yield new Uint8Array(16);
  },
  async readRange(offset: number, length: number, signal?: AbortSignal) {
    signal?.throwIfAborted();
    return new Uint8Array(16).subarray(offset, offset + length);
  },
};
void readArrow(snapshot, { format: 'file', maxConcurrentReads: 1 });
void readArrow(snapshot, { format: 'stream' });
void readArrow(
  async (signal) => {
    const response = await fetch('https://example.org/data.arrows', { signal });
    if (!response.body) throw new Error('Expected an Arrow response body');
    return response.body;
  },
  { format: 'stream' },
);
// @ts-expect-error Select the IPC format for inputs with both access patterns.
void readArrow(snapshot);
// @ts-expect-error An iterator by itself has no byte ranges.
void readArrow([new Uint8Array(10)], { format: 'file' });
// @ts-expect-error A scalar collection needs a row transform first.
void p.create([1]).apply(writeArrow('output.arrows', fields));
interface TimedEvent {
  id: bigint;
  at: bigint;
}
void p.create<TimedEvent>([{ id: 1n, at: 1n }]).apply(writeArrow('events.arrows', fields));
