import { Pipeline, type PCollection } from 'beam-typescript';
import { readParquet, writeParquet } from 'beam-typescript/parquet';
import { readIceberg, appendIceberg } from 'beam-typescript/iceberg';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable, bindTable } from 'iceberg-typescript/table';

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
