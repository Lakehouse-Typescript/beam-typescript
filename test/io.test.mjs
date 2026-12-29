import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, open, truncate, writeFile, readFile, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Pipeline, TestStream, kv, sum } from 'beam-typescript';
import { readText, readJsonLines, writeText, writeJsonLines } from 'beam-typescript/io';
import { readParquet, writeParquet } from 'beam-typescript/parquet';
import { appendIceberg, readIceberg } from 'beam-typescript/iceberg';
import { LocalTable, bindTable } from 'iceberg-typescript/table';
import { defineSchema, required } from 'iceberg-typescript';

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'beam-io-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  return (file) => join(dir, file);
}

test('text reads handle paths, UTF-8 BOM, mixed newlines, headers and empty files', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  await writeFile(path('a'), '\uFEFFheader\r\nβ\n\r\n水');
  await writeFile(path('b'), 'header\rsecond\n');
  await writeFile(path('empty'), '');
  const paths = ['a', 'b', 'empty'].map(path);
  assert.deepEqual(await p.apply(readText(paths)).collect(), [
    'header',
    'β',
    '',
    '水',
    'header',
    'second',
  ]);
  assert.deepEqual(
    await p.apply(readText(paths, { skipHeaderLines: 1, skipBlankLines: true })).collect(),
    ['β', '水', 'second'],
  );
  await assert.rejects(p.apply(readText(path('missing'))).collect(), /ENOENT/);
});

test('JSON Lines parses incrementally, reports path and physical line, supports validation', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  await writeFile(path('rows.jsonl'), '\n{"id":1}\r\n{"id":2}\n');
  const pc = p.apply(
    readJsonLines(path('rows.jsonl'), { parse: async (value, source) => [value.id, source.line] }),
  );
  assert.deepEqual(await pc.collect(), [
    [1, 2],
    [2, 3],
  ]);
  await pc.apply(writeJsonLines(path('out')));
  assert.deepEqual(await p.apply(readJsonLines(path('out'))).collect(), [
    [1, 2],
    [2, 3],
  ]);
  await writeFile(path('invalid.jsonl'), '{}\n\ninvalid');
  await assert.rejects(p.apply(readJsonLines(path('invalid.jsonl'))).collect(), /invalid.jsonl:3:/);
  await assert.rejects(p.create([undefined]).apply(writeJsonLines(path('other'))), /JSON value/);
  await assert.rejects(p.create([42]).apply(writeText(path('other'))), /strings/);
});

test('JSON Lines keeps adjacent 64-bit account IDs distinct through grouping and publication', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  const source = path('sales.jsonl');
  await writeFile(
    source,
    '{"id":9007199254740992,"amount":10}\n{"id":9007199254740993,"amount":30}\n' +
      '{"id":9007199254740992,"amount":5}\n',
  );
  const totals = p
    .apply(readJsonLines(source, { parse: (row) => kv(row.id, row.amount) }))
    .combinePerKey(sum());
  const out = path('totals.jsonl');
  await totals.apply(writeJsonLines(out));
  assert.equal(await readFile(out, 'utf8'), '[9007199254740992,15]\n[9007199254740993,30]\n');
  assert.deepEqual(await p.apply(readJsonLines(out)).collect(), [
    [9007199254740992n, 15],
    [9007199254740993n, 30],
  ]);
});

test('JSON Lines preserves nested integer digits and lets readers choose their representation', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  const source = path('integers.jsonl');
  const huge = '9'.repeat(320);
  await writeFile(
    source,
    '{"ids":[9007199254740991,-9007199254740991,{"min":-9223372036854775808}],' +
      '"other":[-0,0.5,1e20,9007199254740993.0,"9007199254740993",true,null]}\r\n' +
      huge,
  );
  const expected = [
    {
      ids: [Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER, { min: -9223372036854775808n }],
      other: [-0, 0.5, 1e20, 9007199254740992, '9007199254740993', true, null],
    },
    BigInt(huge),
  ];
  const rows = p.apply(readJsonLines(source));
  assert.deepEqual(await rows.collect(), expected);
  await rows.apply(writeJsonLines(path('roundtrip')));
  assert.deepEqual(await p.apply(readJsonLines(path('roundtrip'))).collect(), expected);
  const strings = await p.apply(readJsonLines(source, { largeIntegers: 'string' })).collect();
  assert.deepEqual(strings[0].ids, [
    Number.MAX_SAFE_INTEGER,
    Number.MIN_SAFE_INTEGER,
    { min: '-9223372036854775808' },
  ]);
  assert.equal(strings[1], huge);
  await writeFile(source, '9007199254740993\n');
  assert.deepEqual(
    await p.apply(readJsonLines(source, { largeIntegers: 'number' })).collect(),
    [9007199254740992],
  );
  assert.throws(() => readJsonLines(source, { largeIntegers: 'auto' }), /largeIntegers/);
});

test('JSON Lines checks finite numbers before parsing callbacks and publishing output', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  const source = path('overflow.jsonl');
  await writeFile(source, '\r\n{"prices":[1E+309]}');
  for (const largeIntegers of ['bigint', 'string', 'number']) {
    const rows = p.apply(
      readJsonLines(source, { largeIntegers, parse: () => assert.fail('received overflow') }),
    );
    await assert.rejects(rows.collect(), /overflow\.jsonl:2:.*finite JSON number/);
  }
  const out = path('out');
  await writeFile(out, 'keep');
  for (const invalid of [
    NaN,
    -Infinity,
    Infinity,
    Object(NaN),
    Object(Infinity),
    JSON.rawJSON('1e309'),
  ]) {
    const rows = p.create([{ note: 'a'.repeat(65536) }, { prices: [invalid] }]);
    await assert.rejects(rows.apply(writeJsonLines(out, { overwrite: true })), /finite JSON number/);
    assert.equal(await readFile(out, 'utf8'), 'keep');
  }
  assert.deepEqual((await readdir(path('.'))).sort(), ['out', 'overflow.jsonl']);
  const values = [Object(-0), Object(9007199254740993n), JSON.rawJSON('9223372036854775807')];
  await p.create(values).apply(writeJsonLines(out, { overwrite: true }));
  assert.deepEqual(await p.apply(readJsonLines(out)).collect(), [
    -0,
    9007199254740993n,
    9223372036854775807n,
  ]);
});

test('text and JSON Lines recognize split CRLF and UTF-8 across stream chunks', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  const source = path('unicode.jsonl');
  const header = 'a'.repeat(65535) + '\r\n';
  const id = 'b'.repeat(65533) + '🌲\uFFFD';
  await writeFile(source, header + JSON.stringify(id) + '\r\r\n"end"\n');
  const values = p.apply(
    readJsonLines(source, { skipHeaderLines: 1, parse: (value, row) => [value, row.line] }),
  );
  assert.deepEqual(await values.collect(), [
    [id, 2],
    ['end', 4],
  ]);
  assert.deepEqual(await p.apply(readText(source, { skipHeaderLines: 2 })).collect(), ['', '"end"']);
});

test('malformed UTF-8 reports the file and physical line while preserving prior output', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  const source = path('bad.jsonl');
  const out = path('out');
  await writeFile(out, 'keep');
  for (const bytes of [Buffer.from([0xff, 34, 10]), Buffer.from([0xe2, 0x82])]) {
    await writeFile(source, Buffer.concat([Buffer.from('1\r\n\r"'), bytes]));
    const rows = p.apply(readJsonLines(source));
    const iterator = rows.iterate();
    assert.equal((await iterator.next()).value, 1);
    await iterator.return();
    await assert.rejects(p.apply(readText(source)).collect(), /bad\.jsonl:3: Invalid UTF-8/);
    await assert.rejects(
      rows.apply(writeJsonLines(out, { overwrite: true })),
      /bad\.jsonl:3: Invalid UTF-8/,
    );
    assert.equal(await readFile(out, 'utf8'), 'keep');
  }
});

test('output is staged, atomic, safe by default, and cleaned after failure or cancellation', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  const out = path('out');
  await writeFile(out, 'keep');
  await assert.rejects(p.create(['new']).apply(writeText(out)), { code: 'EEXIST' });
  const large = 'é'.repeat(82000);
  const bad = p.create([large, 'bad']).map((v) => {
    if (v === 'bad') throw new Error('broken');
    return v;
  });
  await assert.rejects(bad.apply(writeText(out, { overwrite: true })), /broken/);
  assert.equal(await readFile(out, 'utf8'), 'keep');
  const stop = new AbortController();
  await assert.rejects(
    p
      .create(['stop'])
      .map((v) => {
        stop.abort();
        return v;
      })
      .apply(writeText(out, { signal: stop.signal, overwrite: true })),
    { name: 'AbortError' },
  );
  assert.equal(await readFile(out, 'utf8'), 'keep');
  await p.create([large, '尾']).apply(writeText(out, { overwrite: true }));
  assert.deepEqual(await p.apply(readText(out)).collect(), [large, '尾']);
  assert.deepEqual(await readdir(path('.')), ['out']);
});

test('two writers racing for one path publish exactly one complete file', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  const settled = await Promise.allSettled(
    ['a', 'b'].map((v) => p.create([v, v]).apply(writeText(path('output')))),
  );
  assert.equal(settled.filter((r) => r.status === 'fulfilled').length, 1);
  assert.match(await readFile(path('output'), 'utf8'), /^(a|b)\n\1\n$/);
});

test('iterate is pull-based, forwards failures and closes resources on early exit', async () => {
  const p = new Pipeline();
  let reads = 0,
    closed = false;
  const data = p.from(function* () {
    try {
      while (true) yield ++reads;
    } finally {
      closed = true;
    }
  });
  const seen = [];
  for await (const n of data.iterate()) {
    assert.equal(n, reads);
    seen.push(n);
    if (n === 3) break;
  }
  assert.ok(closed);
  assert.deepEqual(seen, [1, 2, 3]);
  const broken = p
    .create([1, 2])
    .map((n) => {
      if (n === 2) throw new Error('second');
      return n;
    })
    .iterate();
  assert.deepEqual(await broken.next(), { value: 1, done: false });
  await assert.rejects(broken.next(), /second/);
  const empty = await p.create([]).iterate().next();
  assert.ok(empty.done);
  assert.equal(empty.value.steps.length, 1);
});

const schema = [
  { name: 'id', type: 'long', required: true },
  { name: 'store', type: 'string' },
  { name: 'amount', type: 'int' },
];
const purchases = [
  { id: 1n, store: 'west', amount: 10 },
  { id: 2n, store: 'east', amount: 8 },
  { id: 3n, store: 'west', amount: 5 },
];

test('Parquet round trip through projected range reads, buffers and multiple batches', async (t) => {
  const path = await fixture(t),
    p = new Pipeline(),
    file = path('data.parquet');
  const stats = await p
    .create(purchases)
    .apply(writeParquet(file, schema, { batchRows: 1, compression: 'snappy' }));
  assert.equal(stats.steps[0].elementsOut, 3);
  assert.deepEqual(await p.apply(readParquet(file)).collect(), purchases);
  const bytes = await readFile(file);
  const projected = p.apply(readParquet(bytes, { columns: ['store'], limit: 2 }));
  assert.deepEqual(await projected.collect(), [{ store: 'west' }, { store: 'east' }]);
  const source = {
    size: bytes.length,
    async read(start, n) {
      return bytes.subarray(start, start + n);
    },
  };
  assert.deepEqual(await p.apply(readParquet(source)).count().collect(), [3]);
  await assert.rejects(p.create(purchases).apply(writeParquet(file, schema)), { code: 'EEXIST' });
  const failure = p.create(purchases).map((row) => {
    if (row.id === 2n) throw new Error('bad data');
    return row;
  });
  await assert.rejects(
    failure.apply(writeParquet(file, schema, { overwrite: true, batchRows: 1 })),
    /bad data/,
  );
  assert.deepEqual(await readFile(file), bytes);
});

test('Parquet to Iceberg publishes one append and supports bound scans and projections', async (t) => {
  const path = await fixture(t),
    p = new Pipeline(),
    file = path('events.parquet');
  const definition = defineSchema([required('store', 'string'), required('total', 'int')]);
  const local = await LocalTable.create(path('sales'), definition);
  const bound = bindTable(local, definition);
  await p.create(purchases).apply(writeParquet(file, schema));
  const totals = p
    .apply(readParquet(file))
    .map((row) => kv(row.store, row.amount))
    .combinePerKey(sum())
    .map(([store, total]) => ({ store, total }));
  const { table, metrics } = await totals.apply(appendIceberg(bound));
  assert.equal(metrics.steps.at(-1).elementsOut, 2);
  assert.deepEqual(await p.apply(readIceberg(table)).collect(), [
    { store: 'west', total: 15 },
    { store: 'east', total: 8 },
  ]);
  assert.deepEqual(await p.apply(readIceberg(table.table, { columns: ['total'] })).collect(), [
    { total: 15 },
    { total: 8 },
  ]);
  assert.equal((await local.refresh()).metadata.snapshots.length, 1);
  assert.deepEqual(await p.apply(readIceberg(local)).collect(), []);
  await assert.rejects(p.stream(new TestStream()).apply(appendIceberg(table)), /bounded/);
});

test('Iceberg does not publish partial input after pipeline failure', async (t) => {
  const path = await fixture(t),
    p = new Pipeline();
  const table = await LocalTable.create(path('table'), defineSchema([required('n', 'int')]));
  const broken = p.create([0, 1]).map((n) => {
    if (n === 1) throw new Error('stop before commit');
    return { n };
  });
  await assert.rejects(broken.apply(appendIceberg(table)), /stop before commit/);
  assert.deepEqual(await p.apply(readIceberg(await table.refresh())).collect(), []);
  await assert.rejects(
    p.create([1]).apply(
      appendIceberg({
        async append() {
          return {};
        },
      }),
    ),
    /before consuming/,
  );
});

test('a caller signal reaches table and file writers, and schema errors carry physical locations', async (t) => {
  const path = await fixture(t);
  const p = new Pipeline(),
    stop = new AbortController(),
    signal = stop.signal;
  const data = p.create([{ id: 1 }]);
  const sink = {
    async append(rows, options) {
      assert.equal(options.signal, signal);
      const values = [];
      for await (const row of rows) values.push(row);
      return values;
    },
  };
  const result = await data.apply(appendIceberg(sink, { signal }));
  assert.deepEqual(result.table, [{ id: 1 }]);
  await data.apply(writeJsonLines(path('data'), { signal }));
  await assert.rejects(
    p
      .apply(
        readJsonLines(path('data'), {
          parse: () => {
            throw 'schema mismatch';
          },
        }),
      )
      .collect(),
    /data:1: schema mismatch/,
  );
  stop.abort();
  await assert.rejects(data.apply(writeJsonLines(path('other'), { signal })), { name: 'AbortError' });
});

test('a file truncated between size discovery and range reads fails cleanly', async (t) => {
  const path = await fixture(t),
    p = new Pipeline(),
    file = path('short.parquet');
  await p.create(purchases).apply(writeParquet(file, schema));
  const handle = await open(file, 'r');
  const prototype = Object.getPrototypeOf(handle);
  const { ino } = await handle.stat();
  await handle.close();

  // Place the truncation precisely between stat and read, independent of filesystem timing.
  const stat = prototype.stat;
  t.mock.method(prototype, 'stat', async function (...args) {
    const info = await stat.apply(this, args);
    if (info.ino === ino) await truncate(file, 0);
    return info;
  });
  await assert.rejects(p.apply(readParquet(file)).collect(), /Unexpected end of Parquet file/);
});
