import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { defineSchema, required } from 'iceberg-typescript';
import { LocalTable, bindTable } from 'iceberg-typescript/table';
import { kv, Pipeline, sum } from 'beam-typescript';
import { readParquet, writeParquet } from 'beam-typescript/parquet';
import { readIceberg, appendIceberg } from 'beam-typescript/iceberg';

const directory = await mkdtemp(join(tmpdir(), 'beam-sales-'));
try {
  const p = new Pipeline();
  const path = join(directory, 'purchases.parquet');
  await p
    .create([
      { store: 'west', amount: 12 },
      { store: 'east', amount: 8 },
      { store: 'west', amount: 5 },
    ])
    .apply(
      writeParquet(path, [
        { name: 'store', type: 'string' },
        { name: 'amount', type: 'int' },
      ]),
    );
  const schema = defineSchema([required('store', 'string'), required('total', 'int')]);
  const local = await LocalTable.create(join(directory, 'totals'), schema);
  const { table } = await p
    .apply(readParquet(path))
    .map((row) => kv(row.store, row.amount))
    .combinePerKey(sum())
    .map(([store, total]) => ({ store, total }))
    .apply(appendIceberg(bindTable(local, schema)));
  for await (const row of p.apply(readIceberg(table)).iterate()) console.log(row.store, row.total);
} finally {
  await rm(directory, { recursive: true, force: true });
}
