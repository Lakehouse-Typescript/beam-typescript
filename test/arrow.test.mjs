import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import * as arrow from 'arrow-typescript';
import { Pipeline, TestStream } from 'beam-typescript';
import { readArrow, writeArrow } from 'beam-typescript/arrow';

const schema = arrow.schema(
  [
    arrow.field('id', 'int64', false),
    arrow.field('amount', arrow.decimal(20, 4), false),
    arrow.field('label', 'utf8'),
    arrow.field('at', arrow.timestamp('us', 'UTC'), false),
    arrow.field('embedding', arrow.list('float32', false), false, { model: 'orders' }),
  ],
  { source: 'orders' },
);
const rows = [
  {
    id: 9007199254740993n,
    amount: 12345678901234567890n,
    label: 'Oslo',
    at: 1767225600123456n,
    embedding: [1, 0],
  },
  { id: 9007199254740994n, amount: -230001n, label: null, at: -1n, embedding: [0, 1] },
  { id: 9007199254740995n, amount: 1n, label: '東京', at: 123n, embedding: [1, 1] },
];
const batches = [rows.slice(0, 2), rows.slice(2)].map(
  (part) => arrow.tableFromRows(part, schema).batches[0],
);
const table = new arrow.Table(schema, batches);
const stream = arrow.tableToIPC(table, 'stream');
const file = arrow.tableToIPC(table, 'file');
const project = rows.map(({ at, id }) => ({ at, id }));

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'beam-arrow-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return { dir, path: join(dir, 'orders.arrows') };
}

test('reads projected Arrow files and sequential streams from the same snapshot interface', async () => {
  const p = new Pipeline();
  for (const [format, bytes] of [
    ['stream', stream],
    ['file', file],
  ]) {
    let opened = 0,
      ranges = 0;
    const snapshot = {
      size: bytes.length,
      readRange(offset, length, signal) {
        assert.equal(this, snapshot);
        assert.equal(format, 'file');
        assert.ok(offset >= 0 && length > 0 && offset + length <= bytes.length);
        signal.throwIfAborted();
        ranges++;
        return bytes.subarray(offset, offset + length);
      },
      async *[Symbol.asyncIterator]() {
        assert.equal(format, 'stream');
        opened++;
        yield bytes;
      },
    };
    const data = p.apply(readArrow(snapshot, { format, columns: ['at', 'id'] }));
    assert.deepEqual([opened, ranges], [0, 0]);
    assert.deepEqual(await Promise.all([data.collect(), data.collect()]), [project, project]);
    assert.equal(opened, format === 'stream' ? 2 : 0);
    assert.equal(ranges > 0, format === 'file');
    for (const value of [bytes, Uint8Array.from(bytes).buffer]) {
      assert.deepEqual(await p.apply(readArrow(value, { format })).collect(), rows);
      assert.deepEqual(await p.apply(readArrow(value, { format, columns: [] })).collect(), [{}, {}, {}]);
    }
  }
});

test('range projection avoids large payloads and stops before the second batch', async () => {
  const payload = new Uint8Array(512 * 1024).fill(7);
  const batch = arrow.recordBatchFromArrays({ id: Int32Array.of(42), payload: [payload] });
  const bytes = arrow.tableToIPC(new arrow.Table(batch.schema, [batch, batch]), 'file');
  let total = 0;
  const input = {
    size: bytes.length,
    async readAt(offset, length, signal) {
      signal.throwIfAborted();
      total += length;
      return bytes.subarray(offset, offset + length);
    },
  };
  const data = new Pipeline().apply(
    readArrow(input, { format: 'file', columns: ['id'], maxConcurrentReads: 1 }),
  );
  for await (const row of data) {
    assert.deepEqual(row, { id: 42 });
    break;
  }
  const early = total;
  total = 0;
  assert.deepEqual(await data.collect(), [{ id: 42 }, { id: 42 }]);
  assert.ok(early > 0 && early < total);
  assert.ok(total < 8192, 'projection should leave the megabyte of payloads in storage');
});

test('reads dictionaries, compressed cross-chunk frames and Web response bodies on each run', async () => {
  let runs = 0;
  async function* chunks(signal) {
    runs++;
    const buf = Buffer.alloc(3);
    for await (const chunk of arrow.writeIPCStream(schema, batches, {
      compression: 'lz4',
      dictionaryColumns: ['label'],
    })) {
      yield new Uint8Array();
      for (const byte of chunk) {
        signal.throwIfAborted();
        buf[1] = byte;
        yield buf.subarray(1, 2);
      }
    }
  }
  const p = new Pipeline();
  const input = p.apply(readArrow(chunks, { format: 'stream' }));
  assert.deepEqual(await input.collect(), rows);
  assert.deepEqual(await input.collect(), rows);
  assert.equal(runs, 2);
  assert.deepEqual(
    await p.apply(readArrow(async () => new Response(stream).body, { format: 'stream' })).collect(),
    rows,
  );
});

test('publishes one typed Arrow stream in bounded batches with metrics and exact timestamps', async (t) => {
  const { dir, path } = await fixture(t);
  const p = new Pipeline();
  const arrowFile = join(dir, 'input.arrow');
  await writeFile(arrowFile, file);
  const input = p.apply(readArrow(arrowFile, { format: 'file' }));
  const metrics = await input.apply(
    writeArrow(path, schema, { batchSize: 2, compression: 'lz4', dictionaryColumns: ['label'] }),
  );
  assert.equal(metrics.steps[0].name, 'ReadArrow');
  assert.equal(metrics.steps[0].elementsOut, 3);
  const output = arrow.tableFromIPC(await readFile(path));
  assert.deepEqual(output.schema, schema);
  assert.deepEqual(output.toArray(), rows);
  assert.deepEqual(
    output.batches.map((b) => b.numRows),
    [2, 1],
  );
  assert.deepEqual(await p.apply(readArrow(path, { format: 'stream' })).collect(), rows);
  await assert.rejects(input.apply(writeArrow(path, schema)), { code: 'EEXIST' });
  await input.filter((row) => row.label === null).apply(writeArrow(path, schema, { overwrite: true }));
  assert.deepEqual(arrow.tableFromIPC(await readFile(path)).toArray(), [rows[1]]);
  await p.create([]).apply(writeArrow(path, schema, { overwrite: true }));
  const empty = arrow.tableFromIPC(await readFile(path));
  assert.deepEqual(empty.schema, schema);
  assert.equal(empty.numRows, 0);
  assert.deepEqual(await p.apply(readArrow(path, { format: 'stream' })).collect(), []);
  assert.deepEqual((await readdir(dir)).sort(), ['input.arrow', 'orders.arrows']);
});

test('writes each batch before the producer resumes and closes early on schema errors', async (t) => {
  const { dir, path } = await fixture(t);
  let closed = false;
  const input = new Pipeline().from(async function* () {
    try {
      yield rows[0];
      yield rows[1];
      const [temporary] = await readdir(dir);
      const written = await readFile(join(dir, temporary, 'output'));
      assert.deepEqual(arrow.tableFromIPC(written).toArray(), rows.slice(0, 2));
      yield { ...rows[2], id: null };
      yield rows[2];
      assert.fail('unexpected demand for a third batch');
    } finally {
      closed = true;
    }
  });
  await assert.rejects(input.apply(writeArrow(path, schema, { batchSize: 2 })), /required field id/);
  assert.equal(closed, true);
  assert.deepEqual(await readdir(dir), []);
});

test('protects existing output from malformed streams and late transport and pipeline failures', async (t) => {
  const { dir, path } = await fixture(t);
  const p = new Pipeline();
  const sink = writeArrow(path, schema, { batchSize: 1, overwrite: true });
  await writeFile(path, 'previous version');
  const failures = [
    [p.apply(readArrow(stream.subarray(0, -15), { format: 'stream' })), /truncated/],
    [p.apply(readArrow([stream, Uint8Array.of(1)], { format: 'stream' })), /trailing/i],
    [
      p.apply(
        readArrow(
          async function* () {
            yield stream;
            throw new Error('transport closed');
          },
          { format: 'stream' },
        ),
      ),
      /transport closed/,
    ],
    [
      p.create(rows).map((row) => {
        if (row === rows[2]) throw new Error('last row failed');
        return row;
      }),
      /last row failed/,
    ],
  ];
  failures.push(
    [p.apply(readArrow(Buffer.concat([stream, stream]), { format: 'stream' })), /trailing/i],
    [p.apply(readArrow(Buffer.concat([stream, Buffer.of(1)]), { format: 'stream' })), /trailing/i],
    [
      p.apply(readArrow(stream.subarray(0, -8), { format: 'stream', requireEndMarker: true })),
      /end marker/i,
    ],
  );
  for (const [input, pattern] of failures) {
    await assert.rejects(input.apply(sink), pattern);
    assert.equal(await readFile(path, 'utf8'), 'previous version');
    assert.deepEqual(await readdir(dir), ['orders.arrows']);
  }
  await p.create(rows).apply(sink);
  assert.deepEqual(arrow.tableFromIPC(await readFile(path)).toArray(), rows);
});

test(
  'forwards cancellation to ranges and closes paused and pending stream inputs',
  { timeout: 5000 },
  async () => {
    const p = new Pipeline();
    const stop = new AbortController(),
      reason = new Error('preview complete');
    let rangeSignal;
    const source = {
      size: file.length,
      async readRange(_offset, _length, signal) {
        rangeSignal = signal;
        stop.abort(reason);
        throw new Error('transport cancelled');
      },
    };
    await assert.rejects(
      p.apply(readArrow(source, { format: 'file' })).collect({ signal: stop.signal }),
      (e) => e === reason,
    );
    assert.equal(rangeSignal.reason, reason);
    let closed = false;
    async function* chunks() {
      try {
        yield stream;
        assert.fail('unexpected read ahead');
      } finally {
        closed = true;
      }
    }
    for await (const row of p.apply(readArrow(chunks, { format: 'stream' }))) {
      assert.deepEqual(row, rows[0]);
      break;
    }
    assert.ok(closed);
    const started = Promise.withResolvers(),
      abort = new AbortController();
    let cancelled;
    const body = new ReadableStream(
      {
        pull() {
          started.resolve();
        },
        cancel(value) {
          cancelled = value;
        },
      },
      { highWaterMark: 0 },
    );
    const pending = p.apply(readArrow(body, { format: 'stream' })).collect({ signal: abort.signal });
    await started.promise;
    abort.abort(reason);
    await assert.rejects(pending, (e) => e === reason);
    assert.equal(cancelled, reason);
    assert.equal(body.locked, false);
  },
);

test('aborts a pending sink, cleans its temporary file and preserves the reason', async (t) => {
  const { dir, path } = await fixture(t);
  const stop = new AbortController(),
    reason = new Error('cancel write');
  const input = new Pipeline().from(function* () {
    yield rows[0];
    stop.abort(reason);
    yield rows[1];
  });
  await assert.rejects(
    input.apply(writeArrow(path, schema, { batchSize: 1, signal: stop.signal })),
    (e) => e === reason,
  );
  assert.deepEqual(await readdir(dir), []);
});

test('rejects bad ranges, unknown projections, wrong formats, unbounded input and invalid batch sizes', async (t) => {
  const { dir, path } = await fixture(t);
  const p = new Pipeline();
  const read = (input, options) => p.apply(readArrow(input, options)).collect();
  await assert.rejects(
    read({ size: file.length, readRange: () => Uint8Array.of(1) }, { format: 'file' }),
    /length|bytes/,
  );
  await assert.rejects(read(stream, { format: 'file' }));
  await assert.rejects(read(file, { format: 'stream' }));
  await assert.rejects(read(stream, { format: 'stream', columns: ['missing'] }), /missing/i);
  await assert.rejects(read(file, { format: 'file', maxBodyBytes: 1 }), /limit/);
  await assert.rejects(read(stream, { format: 'stream', maxDecodedBytes: 1 }), /limit/);
  assert.throws(() => readArrow(stream, { format: 'other' }), /format/);
  for (const batchSize of [0, -1, 1.5, 2 ** 31, NaN])
    assert.throws(() => writeArrow(path, schema, { batchSize }), /batchSize/);
  await assert.rejects(p.stream(new TestStream()).apply(writeArrow(path, schema)), /bounded/);
  assert.deepEqual(await readdir(dir), []);
});

test('strict stream completion distinguishes a marker from the last Int64 value', async () => {
  const encoded = arrow.tableToIPC(arrow.tableFromArrays({ id: [4294967295n] }));
  const clean = encoded.subarray(0, -8);
  assert.deepEqual(clean.subarray(-8), encoded.subarray(-8));
  const read = (input, requireEndMarker) =>
    new Pipeline().apply(readArrow(input, { format: 'stream', requireEndMarker })).collect();
  assert.deepEqual(await read(clean, false), [{ id: 4294967295n }]);
  assert.deepEqual(await read(encoded, true), [{ id: 4294967295n }]);
  await assert.rejects(read(clean, true), /end marker/i);
  assert.throws(() => readArrow(encoded, { format: 'stream', requireEndMarker: 1 }), /boolean/);
});
