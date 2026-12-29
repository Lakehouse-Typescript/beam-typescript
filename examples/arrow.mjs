import { mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { field, schema, tableFromRows, tableToIPC, timestamp } from 'arrow-typescript';
import { Pipeline } from 'beam-typescript';
import { readArrow, writeArrow } from 'beam-typescript/arrow';

const columns = schema([field('id', 'int64', false), field('created', timestamp('us', 'UTC'), false)]);
const orders = tableFromRows(
  [
    { id: 9007199254740993n, created: -1n },
    { id: 9007199254740994n, created: 0n },
  ],
  columns,
);
const directory = await mkdtemp(join(tmpdir(), 'beam-orders-'));
try {
  const pipeline = new Pipeline();
  const path = join(directory, 'before-epoch.arrows');
  await pipeline
    .apply(readArrow(tableToIPC(orders, 'file'), { format: 'file' }))
    .filter((row) => row.created < 0n)
    .apply(writeArrow(path, columns));
  for await (const row of pipeline.apply(readArrow(path, { format: 'stream' }))) {
    console.log(String(row.id), String(row.created));
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
