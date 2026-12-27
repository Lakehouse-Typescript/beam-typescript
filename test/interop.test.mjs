import assert from 'node:assert/strict';
import test from 'node:test';
import { Pipeline } from 'beam-typescript';
import { readParquet } from 'beam-typescript/parquet';
import { writeParquet } from 'parquet-typescript';

test('every async iterator runs independently and closes its source on early return', async () => {
  let opened = 0,
    closed = 0,
    reads = 0;
  const rows = new Pipeline().from(function* () {
    opened++;
    try {
      for (const value of [1, 2]) {
        reads++;
        yield value;
      }
    } finally {
      closed++;
    }
  });
  for await (const value of rows) {
    assert.equal(value, 1);
    break;
  }
  assert.deepEqual([opened, closed, reads], [1, 1, 1]);
  assert.deepEqual(await Promise.all([Array.fromAsync(rows), Array.fromAsync(rows)]), [
    [1, 2],
    [1, 2],
  ]);
  assert.deepEqual([opened, closed, reads], [3, 3, 5]);
  await assert.rejects(
    Array.fromAsync(
      rows.map(() => {
        throw new Error('bad row');
      }),
    ),
    /bad row/,
  );
  assert.equal(closed, 4);
});

const values = [{ id: 9007199254740993n }, { id: -9007199254740993n }];
const bytes = writeParquet([{ name: 'id', type: 'long', required: true }], values);

test('Parquet opens ArrayBuffers and exact sync or async ranges with the original receiver', async () => {
  const p = new Pipeline();
  assert.deepEqual(await p.apply(readParquet(Uint8Array.from(bytes).buffer)).collect(), values);
  for (const asyncRead of [false, true]) {
    let calls = 0;
    const source = {
      size: bytes.byteLength,
      readRange(offset, length, signal) {
        signal.throwIfAborted();
        assert.equal(this, source);
        assert.ok(offset >= 0 && length >= 0 && offset + length <= this.size);
        calls++;
        const view = bytes.subarray(offset, offset + length);
        return asyncRead ? Promise.resolve(view) : view;
      },
    };
    assert.deepEqual(await p.apply(readParquet(source, { limit: 1 })).collect(), values.slice(0, 1));
    assert.ok(calls > 0);
  }
});

test('Parquet rejects malformed ranges and preserves the cancellation reason', async () => {
  const p = new Pipeline();
  const size = bytes.byteLength;
  const read = (source) => p.apply(readParquet(source)).collect();
  await assert.rejects(read({ size: -1, readRange: assert.fail }), /source size/);
  for (const delta of [-1, 1]) {
    const readRange = (_offset, length) => new Uint8Array(length + delta);
    await assert.rejects(read({ size, readRange }), /Expected .* bytes/);
    await assert.rejects(read({ size, read: readRange }), /Expected .* bytes/);
  }
  const stop = new AbortController();
  const reason = new Error('preview complete');
  let calls = 0;
  let request;
  const data = p.apply(
    readParquet({
      size,
      async readRange(_offset, _length, signal) {
        calls++;
        request = signal;
        stop.abort(reason);
        throw new Error('transport closed');
      },
    }),
  );
  await assert.rejects(data.collect({ signal: stop.signal }), (error) => error === reason);
  assert.equal(request.reason, reason);
  assert.equal(calls, 1);
  await assert.rejects(data.collect({ signal: stop.signal }), (error) => error === reason);
  assert.equal(calls, 1);
});
