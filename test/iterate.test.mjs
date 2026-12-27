import assert from 'node:assert/strict';
import test from 'node:test';
import { Pipeline, TestStream, afterCount, fixedWindows, slidingWindows, sum } from 'beam-typescript';

test('a window iterator emits early, on-time and late panes and returns metrics', async () => {
  const events = new TestStream().add(1, 1).add(2, 2).add(3, 3).advanceWatermarkTo(10).add(4, 4);
  const totals = new Pipeline()
    .stream(events)
    .windowInto(fixedWindows(10), {
      allowedLateness: 5,
      accumulation: 'accumulating',
      early: afterCount(2),
    })
    .combineGlobally(sum());
  const expected = await totals.collectWindowed();
  const iterator = totals.iterateWindowed();
  for (const value of expected) assert.deepEqual(await iterator.next(), { done: false, value });
  const end = await iterator.next();
  assert.ok(end.done);
  assert.equal(end.value.steps.at(-1).elementsOut, 3);
  assert.deepEqual(
    expected.map((item) => [item.pane.timing, item.value]),
    [
      ['early', 3],
      ['onTime', 6],
      ['late', 10],
    ],
  );
});

test(
  'stopping after the first of several overlapping windows releases the producer',
  { timeout: 2000 },
  async () => {
    let closed = 0;
    const rows = new Pipeline()
      .from(function* () {
        try {
          yield 1;
          assert.fail('read past the first value');
        } finally {
          closed++;
        }
      })
      .windowInto(slidingWindows(20, 5));
    for await (const row of rows.iterateWindowed()) {
      assert.equal(row.value, 1);
      break;
    }
    assert.equal(closed, 1);
  },
);

test(
  'return and throw interrupt an idle read and release a signal-aware source',
  { timeout: 2000 },
  async () => {
    for (const action of ['return', 'throw']) {
      const idle = Promise.withResolvers();
      const closed = Promise.withResolvers();
      const rows = new Pipeline().from(async function* (signal) {
        try {
          idle.resolve();
          await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
        } finally {
          closed.resolve();
        }
      });
      const iterator = rows.iterate();
      const reason = Error('stop');
      const read = assert.rejects(
        iterator.next(),
        action === 'return' ? { name: 'AbortError' } : reason,
      );
      await idle.promise;
      if (action === 'return') assert.equal((await iterator.return()).done, true);
      else await assert.rejects(iterator.throw(reason), reason);
      await Promise.all([read, closed.promise]);
    }
  },
);

test(
  'aborting while the consumer holds a row releases upstream and preserves the reason',
  { timeout: 2000 },
  async () => {
    const controller = new AbortController();
    const closed = Promise.withResolvers();
    const rows = new Pipeline().from(function* () {
      try {
        yield 1;
        assert.fail('read after abort');
      } finally {
        closed.resolve();
      }
    });
    const iterator = rows.iterate({ signal: controller.signal });
    assert.equal((await iterator.next()).value, 1);
    const reason = Error('closed');
    controller.abort(reason);
    await closed.promise;
    await assert.rejects(iterator.next(), (e) => e === reason);
  },
);
