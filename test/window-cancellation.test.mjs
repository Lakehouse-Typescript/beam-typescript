import assert from 'node:assert/strict';
import test from 'node:test';
import { Pipeline, fixedWindows, kv, slidingWindows, sum } from 'beam-typescript';

const consumers = {
  forEachWindowed: (rows, visit, options) => rows.forEachWindowed(visit, options),
  parDo: (rows, visit, options) => rows.parDo(visit).collect(options),
  stateful: (rows, visit, options) =>
    rows.stateful({ create: () => 0, process: visit }).collect(options),
  combinePerKey: (rows, visit, options) =>
    rows
      .combinePerKey({
        ...sum(),
        add(total, value) {
          visit();
          return total + value;
        },
      })
      .collect(options),
};

for (const [name, consume] of Object.entries(consumers)) {
  test(`${name} stops between sliding windows and closes the source on abort`, async () => {
    const stop = new AbortController();
    const reason = new Error('stop after one window');
    let reads = 0;
    let closed = 0;
    const rows = new Pipeline()
      .from(function* () {
        try {
          yield kv('k', ++reads);
          yield kv('k', ++reads);
        } finally {
          closed++;
        }
      })
      .windowInto(slidingWindows(1000, 1));
    let calls = 0;
    function visit() {
      calls++;
      stop.abort(reason);
    }
    await assert.rejects(consume(rows, visit, { signal: stop.signal }), (error) => error === reason);
    assert.equal(calls, 1);
    assert.equal(reads, 1);
    assert.equal(closed, 1);
  });
}

test('a downstream abort stops the next windowed side lookup even if the result was filtered', async () => {
  const stop = new AbortController();
  const p = new Pipeline();
  const side = p.create([2]).windowInto(fixedWindows(10)).asSingleton();
  let calls = 0;
  const rows = p
    .create([3])
    .windowInto(slidingWindows(4, 1))
    .mapWithSideInput(side, (x, y) => {
      calls++;
      return x * y;
    })
    .filter(() => {
      stop.abort();
      return false;
    });
  await assert.rejects(rows.collect({ signal: stop.signal }), { name: 'AbortError' });
  assert.equal(calls, 1);
});

test('a single row with many windows yields to cancellation even when no values are emitted', async () => {
  const stop = new AbortController();
  const windows = 8192;
  let calls = 0;
  const output = new Pipeline()
    .create([1])
    .windowInto(slidingWindows(windows, 1))
    .parDo(() => {
      if (++calls === 1) {
        setImmediate(() => stop.abort());
      }
    });
  await assert.rejects(output.collect({ signal: stop.signal }), { name: 'AbortError' });
  assert.ok(calls > 0 && calls < windows);
});
