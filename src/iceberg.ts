import type { FieldDefinition } from 'iceberg-typescript/metadata';
import type {
  AppendOptions,
  BindableTable,
  BoundTableReader,
  BoundScanOptions,
} from 'iceberg-typescript/table';
import { consume } from './iterate.js';
import type { PCollection, Pipeline, Transform } from './pipeline.js';
import type { RunMetrics } from './runtime.js';

export interface IcebergReader<Row, Options extends object> {
  scan(options: Options & { signal: AbortSignal }): AsyncIterable<Row>;
}
export interface IcebergWriter<Row, Table> {
  append(rows: AsyncIterable<Row>, options?: Omit<AppendOptions, 'expectedSchema'>): Promise<Table>;
}

export function readIceberg<
  Table extends BindableTable,
  Row extends object,
  Fields extends readonly FieldDefinition[],
  const Columns extends readonly (keyof Row & string)[] = readonly (keyof Row & string)[],
>(
  table: BoundTableReader<Table, Row, Fields>,
  options?: Omit<BoundScanOptions<Row, Fields>, 'columns' | 'signal'> & { columns?: Columns },
): (p: Pipeline) => PCollection<Pick<Row, Columns[number]>>;
export function readIceberg<Row, Options extends object = {}>(
  table: IcebergReader<Row, Options> & { table?: never },
  options?: Options,
): (p: Pipeline) => PCollection<Row>;
export function readIceberg<Row, Options extends object>(
  table: IcebergReader<Row, Options>,
  options?: Options,
): (p: Pipeline) => PCollection<Row> {
  return (p) =>
    p.from(
      (signal) => table.scan({ ...options, signal } as Options & { signal: AbortSignal }),
      'ReadIceberg',
    );
}

export function appendIceberg<Row, Table>(
  table: IcebergWriter<Row, Table>,
  options: Omit<AppendOptions, 'expectedSchema'> = {},
): Transform<Row, Promise<{ table: Table; metrics: RunMetrics }>> {
  return async (input) => {
    if (!input.bounded) throw new Error('An Iceberg append requires a bounded collection');
    const settings = options.signal ? { signal: options.signal } : {};
    const { result, metrics } = await consume(input, settings, (rows) => table.append(rows, options));
    return { table: result, metrics };
  };
}
