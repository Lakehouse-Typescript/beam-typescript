import test from 'node:test';
import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import {
  Pipeline,
  PipelineError,
  TestStream,
  kv,
  sum,
  min,
  max,
  mean,
  count,
  top,
  latest,
  toList,
  combineBy,
  fixedWindows,
  globalWindows,
  sessionWindows,
  slidingWindows,
  MAX_TIMESTAMP,
  structuralKey,
  timestamped,
  watermark,
  processingTime,
} from 'beam-typescript';

test('lazy branches share each input once, skip unrelated branches and isolate runs', async () => {
  const p = new Pipeline();
  let reads = 0,
    maps = 0;
  const values = p
    .from(async function* () {
      reads++;
      yield 1;
      yield 2;
      yield 3;
    })
    .map(async (v) => {
      maps++;
      return v * 2;
    }, 'Double');
  values.map(() => {
    throw new Error('unused');
  });
  const odds = values.filter((v) => v % 4 === 0);
  const times = values.flatMap(async function* (v) {
    yield v;
    yield -v;
  });
  assert.equal(reads, 0);
  assert.deepEqual(
    times.explain().map((s) => s.name),
    ['Read', 'Double', 'FlatMap'],
  );
  const { values: out, metrics } = await p.run({ odds, times, all: values });
  assert.deepEqual(out.odds, [4]);
  assert.deepEqual(out.times, [2, -2, 4, -4, 6, -6]);
  assert.deepEqual(out.all, [2, 4, 6]);
  assert.equal(reads, 1);
  assert.equal(maps, 3);
  assert.equal(metrics.steps.find((s) => s.name === 'Double').elementsOut, 3);
  assert.deepEqual(await Promise.all([odds.collect(), odds.collect()]), [[4], [4]]);
  assert.equal(reads, 3);
});

test('create snapshots the sequence, composites preserve types and flatten keeps duplicates', async () => {
  const p = new Pipeline();
  const input = [1, 2],
    pc = p.create(input);
  input.push(3);
  assert.deepEqual(await pc.apply((xs) => xs.flatten(xs).map((v) => v + 1)).collect(), [2, 2, 3, 3]);
  assert.deepEqual(await p.flatten([]).collect(), []);
  const label = p.create(['ready']);
  assert.deepEqual(await pc.flatten(label).collect(), [1, 'ready', 2]);
  assert.deepEqual(await p.flatten([pc, label]).collect(), [1, 'ready', 2]);
  assert.deepEqual(await p.apply((root) => root.create([5])).collect(), [5]);
});

test('partition and dead-letter outputs evaluate user code once', async () => {
  const p = new Pipeline();
  let seen = 0;
  const { output, errors } = p.create(['1', 'bad', '2', '3']).tryMap((s) => {
    seen++;
    return JSON.parse(s);
  });
  const [even, odd] = output.partition(2, (v) => v % 2);
  const { values } = await p.run({ even, odd, errors });
  assert.equal(seen, 4);
  assert.deepEqual(values.even, [2]);
  assert.deepEqual(values.odd, [1, 3]);
  assert.equal(values.errors[0].input, 'bad');
  assert.ok(values.errors[0].error instanceof SyntaxError);
  assert.throws(() => output.partition(0, () => 0), /Partition count/);
  await assert.rejects(output.partition(2, () => 2)[0].collect(), /out of range/);
});

test('DoFn instances and metrics are per run, teardown also runs on failure', async () => {
  const p = new Pipeline();
  const calls = [];
  const pc = p.create([2, 3]).doFn(() => {
    let total = 0;
    return {
      setup() {
        calls.push('start');
      },
      process(v, ctx) {
        ctx.counter('__proto__', 2);
        ctx.distribution('inputs', v);
        total += v;
        ctx.gauge('total', total);
        return [total];
      },
      teardown() {
        calls.push('end');
      },
    };
  }, 'Stats');
  const data = await p.run({ pc });
  const stats = data.metrics.steps.at(-1);
  assert.deepEqual(data.values.pc, [2, 5]);
  assert.equal(stats.counters.__proto__, 4);
  assert.deepEqual(stats.distributions.inputs, { min: 2, max: 3, count: 2, sum: 5 });
  assert.equal(stats.gauges.total, 5);
  await assert.rejects(
    pc
      .map(() => {
        throw new Error('bad row');
      }, 'Parse')
      .collect(),
    (error) => {
      assert.ok(error instanceof PipelineError);
      assert.equal(error.step, 'Parse');
      assert.equal(error.cause.message, 'bad row');
      return true;
    },
  );
  assert.deepEqual(calls, ['start', 'end', 'start', 'end']);
  await assert.rejects(
    p
      .create([1])
      .doFn(() => ({
        process() {
          return [];
        },
        teardown() {
          throw new Error('close failed');
        },
      }))
      .collect(),
    /close failed/,
  );
  await assert.rejects(
    p
      .create([0])
      .parDo((_, ctx) => ctx.gauge('n', NaN))
      .collect(),
    /finite/,
  );
});

test('bounded combines use defaults only when requested in global windows', async () => {
  const p = new Pipeline(),
    none = p.create([]),
    data = p.create([4, 9, 0, -1, 9]);
  for (const [fn, expected] of [
    [sum(), 21],
    [min(), -1],
    [max(), 9],
    [mean(), 4.2],
    [count(), 5],
    [top(3), [9, 9, 4]],
    [toList(), [4, 9, 0, -1, 9]],
  ])
    assert.deepEqual(await data.combineGlobally(fn).collect(), [expected]);
  assert.deepEqual(await none.count().collect(), [0]);
  assert.deepEqual(await none.combineGlobally(toList()).collect(), [[]]);
  assert.deepEqual(await none.combineGlobally(sum(), { emitDefault: false }).collect(), []);
  assert.deepEqual(await none.windowInto(fixedWindows(5)).count().collect(), []);
  assert.throws(
    () => none.windowInto(fixedWindows(5)).combineGlobally(sum(), { emitDefault: true }),
    /global/,
  );
  assert.deepEqual(
    await data
      .withTimestamps((v) => -v)
      .combineGlobally(latest())
      .collect(),
    [-1],
  );
  assert.deepEqual(await data.combineGlobally(top(2, (a, b) => b - a)).collect(), [[-1, 0]]);
});

test('row selectors, projections and grouped key operations', async () => {
  const p = new Pipeline(),
    rows = [
      { store: 'a', n: 3 },
      { store: 'b', n: 2 },
      { store: 'a', n: 4 },
    ];
  const data = p.create(rows);
  for (const selector of ['store', (v) => v.store])
    assert.deepEqual(await data.groupBy(selector).collect(), [
      ['a', [rows[0], rows[2]]],
      ['b', [rows[1]]],
    ]);
  const sums = data.keyBy((row) => row.store).combinePerKey(combineBy((row) => row.n, sum()));
  assert.deepEqual(
    await sums
      .mapValues((v, k) => k + v)
      .values()
      .collect(),
    ['a7', 'b2'],
  );
  assert.deepEqual(await sums.keys().collect(), ['a', 'b']);
  assert.deepEqual(
    await data
      .map((row) => row.store)
      .distinct()
      .collect(),
    ['a', 'b'],
  );
  await assert.rejects(data.groupByKey().collect(), /pair/);
});

test('structural keys preserve type distinctions while normalizing property order and bytes', async () => {
  const p = new Pipeline();
  const a = { x: [1, 2n, undefined], y: new Date(0) },
    b = { y: new Date(0), x: [1, 2n, undefined] };
  const pc = p.create([a, b, Buffer.from([0]), new Uint8Array([0]), -0, 0, NaN, NaN]);
  assert.deepEqual(
    (await pc.countPerElement().collect()).map((pair) => pair[1]),
    [2, 2, 2, 2],
  );
  const keys = [
    null,
    undefined,
    1,
    1n,
    '1',
    true,
    'true',
    NaN,
    'NaN',
    {},
    [],
    [undefined],
    new Date(0),
    0,
    new Uint8Array(),
  ];
  assert.equal(new Set(keys.map(structuralKey)).size, keys.length);
  const cycle = {};
  cycle.self = cycle;
  for (const value of [cycle, new Map(), Symbol(), () => 1, { [Symbol()]: 2 }])
    assert.throws(() => structuralKey(value), /key/);
});

test('co-group and joins preserve multiplicity and unmatched rows', async () => {
  const p = new Pipeline();
  const a = p.create([kv(1, 'a'), kv(1, 'b'), kv(2, 'c')]),
    b = p.create([kv(1, 10), kv(1, 11), kv(3, 12)]);
  const expected = [
    [1, ['a', 10]],
    [1, ['a', 11]],
    [1, ['b', 10]],
    [1, ['b', 11]],
  ];
  assert.deepEqual(await a.join(b).collect(), expected);
  assert.deepEqual(await a.join(b, 'left').collect(), [...expected, [2, ['c', undefined]]]);
  assert.deepEqual(await a.join(b, 'right').collect(), [...expected, [3, [undefined, 12]]]);
  const outer = await a.join(b, 'full').collect();
  assert.deepEqual(outer, [...expected, [2, ['c', undefined]], [3, [undefined, 12]]]);
  assert.deepEqual((await a.coGroupByKey(b).collect())[0], [1, { left: ['a', 'b'], right: [10, 11] }]);
  assert.throws(() => a.join(b, 'bogus'), /join mode/);
});

test('side inputs support shared ancestors, structural maps and singleton cardinality', async () => {
  const p = new Pipeline(),
    pc = p.create([1, 2, 3]);
  const double = pc.map((v) => kv({ v }, 2 * v)).asMap();
  assert.deepEqual(
    await pc
      .mapWithSideInput(double, (v, lookup) => {
        assert.equal(lookup.size, 3);
        assert.ok(lookup.has({ v }));
        assert.equal([...lookup].length, 3);
        return lookup.get({ v });
      })
      .collect(),
    [2, 4, 6],
  );
  assert.deepEqual(
    await pc.mapWithSideInput(pc.combineGlobally(sum()).asSingleton(), (v, n) => v * n).collect(),
    [6, 12, 18],
  );
  assert.deepEqual(
    await pc.mapWithSideInput(p.create([]).asSingleton(7), (_, value) => value).collect(),
    [7, 7, 7],
  );
  assert.deepEqual(
    await pc.mapWithSideInput(pc.asList(), (v, items) => items.indexOf(v)).collect(),
    [0, 1, 2],
  );
  await assert.rejects(pc.mapWithSideInput(pc.asSingleton(), () => 0).collect(), /expected one/);
  await assert.rejects(
    pc.mapWithSideInput(p.create([kv('x', 1), kv('x', 2)]).asMap(), () => 0).collect(),
    /duplicate/,
  );
});

test('side input maps the last main-window timestamp to the side window', async () => {
  const p = new Pipeline();
  const main = p
    .create([1, 5, 10, 15, 20])
    .withTimestamps((v) => v)
    .windowInto(fixedWindows(5));
  const side = p
    .create([0, 10])
    .withTimestamps((v) => v)
    .windowInto(fixedWindows(10))
    .asSingleton(-1);
  assert.deepEqual(await main.mapWithSideInput(side, (v, s) => [v, s]).collect(), [
    [1, 0],
    [5, 0],
    [10, 10],
    [15, 10],
    [20, -1],
  ]);
  const global = p.create(['label']).asSingleton();
  const sliding = main.windowInto(slidingWindows(4, 2));
  assert.equal((await sliding.mapWithSideInput(global, (v, l) => [v, l]).collect()).length, 5);
});

test('invalid cross-pipeline, unbounded and window combinations fail at construction', async () => {
  const p = new Pipeline(),
    pc = p.create([kv('x', 1)]),
    foreign = new Pipeline().create([]);
  assert.throws(() => pc.flatten(foreign), /same pipeline/);
  await assert.rejects(p.run({ foreign }), /same pipeline/);
  assert.throws(() => pc.mapWithSideInput(foreign.asList(), () => 0), /same pipeline/);
  assert.throws(() => pc.flatten(pc.windowInto(fixedWindows(10))), /compatible/);
  assert.throws(() => pc.join(pc.windowInto(sessionWindows(1))), /compatible/);
  assert.throws(() => pc.windowInto(sessionWindows(3)).asList(), /non-merging/);
  const stream = p.stream(new TestStream());
  assert.throws(() => stream.asList(), /bounded/);
  assert.throws(() => stream.windowInto(globalWindows()).count(), /Unbounded/);
  assert.throws(() => stream.groupByKey(), /Unbounded/);
});

test('Create snapshots honor asynchronous receivers, external cancellation and cleanup', async () => {
  const input = Array.from({ length: 4096 }, (_, i) => i);
  const rows = new Pipeline().create(input).map((i) => i + 1);
  input.length = 0;
  const stop = new AbortController();
  const reason = Error('end batch');
  const { signal } = stop;
  signal.addEventListener('abort', (event) => event.stopImmediatePropagation());
  let seen = 0;
  await assert.rejects(
    rows.forEach(
      async (value) => {
        assert.equal(value, ++seen);
        await Promise.resolve();
        if (seen === 1025) stop.abort(reason);
      },
      { signal },
    ),
    (error) => error === reason,
  );
  assert.equal(seen, 1025);
  const next = new AbortController();
  const metrics = await rows.forEach(() => {}, { signal: next.signal });
  assert.deepEqual(
    metrics.steps.map((s) => s.elementsOut),
    [4096, 4096],
  );
  assert.equal(getEventListeners(next.signal, 'abort').length, 0);
  assert.deepEqual(await new Pipeline().create([]).count().collect(), [0]);
});

test('consumers apply backpressure and cancellation closes a generator', async () => {
  const p = new Pipeline();
  let reads = 0,
    done = false;
  const abort = new AbortController();
  const pc = p.stream(async function* () {
    try {
      while (true) yield timestamped(++reads, reads);
    } finally {
      done = true;
    }
  });
  await assert.rejects(
    pc.forEach(
      async (n) => {
        await delay(1);
        assert.equal(n, reads);
        if (n === 3) abort.abort(new Error('stop here'));
      },
      { signal: abort.signal },
    ),
    /stop here/,
  );
  assert.equal(reads, 3);
  assert.ok(done);
  await assert.rejects(pc.collect({ signal: abort.signal }), /stop here/);
  assert.equal(reads, 3);
});

test('a stalled source does not block another source or cancellation', { timeout: 2000 }, async () => {
  const p = new Pipeline();
  const abort = new AbortController();
  const stalled = p.stream(async function* (signal) {
    await new Promise((resolve) => signal.addEventListener('abort', resolve, { once: true }));
    yield timestamped(0, 0);
  });
  const seen = [];
  await assert.rejects(
    stalled.flatten(p.create([1, 2])).forEach(
      (n) => {
        seen.push(n);
        if (n === 2) abort.abort();
      },
      { signal: abort.signal },
    ),
    { name: 'AbortError' },
  );
  assert.deepEqual(seen, [1, 2]);
});

test('invalid source events surface the source name and cause', async () => {
  for (const [events, message] of [
    [[watermark(4), watermark(3)], /increase/],
    [[processingTime(2), processingTime(1)], /backwards/],
    [[watermark(Infinity), timestamped(1, 0)], /after final/],
    [[{}], /Invalid stream/],
  ]) {
    await assert.rejects(new Pipeline().stream(() => events, 'Fixture').collect(), (error) => {
      assert.equal(error.step, 'Fixture');
      assert.match(error.message, message);
      return true;
    });
  }
});

test('setup failure closes previously opened operators and identifies the failing step', async () => {
  const p = new Pipeline();
  const calls = [];
  const data = p
    .create([1])
    .doFn(() => ({
      process: (x) => [x],
      teardown() {
        calls.push('closed');
      },
    }))
    .doFn(
      () => ({
        setup() {
          throw new Error('setup failed');
        },
        process: (x) => [x],
      }),
      'Open',
    );
  await assert.rejects(
    data.collect(),
    (error) => error.step === 'Open' && error.cause.message === 'setup failed',
  );
  assert.deepEqual(calls, ['closed']);
});

test(
  'failure signals source shutdown before waiting for generator cleanup',
  { timeout: 3000 },
  async () => {
    let abortedAtClose;
    const values = new Pipeline().from(async function* (signal) {
      try {
        yield 1;
      } finally {
        abortedAtClose = signal.aborted;
      }
    });
    await assert.rejects(
      values
        .map(() => {
          throw new Error('failed output');
        })
        .collect(),
      /failed output/,
    );
    assert.equal(abortedAtClose, true);
  },
);

test('partial combines preserve projection, order and the newest timestamp across a bridge', async () => {
  const rows = [
    { t: 0, v: 4 },
    { t: 8, v: -2 },
    { t: 4, v: 7 },
  ];
  const values = new Pipeline()
    .create(rows)
    .withTimestamps((row) => row.t)
    .windowInto(sessionWindows(5));
  for (const [fn, expected] of [
    [min(), -2],
    [max(), 7],
    [top(10), [7, 4, -2]],
    [latest(), -2],
  ]) {
    const output = await values.combineGlobally(combineBy((row) => row.v, fn)).collect();
    assert.deepEqual(output, [expected]);
  }
  const recent = latest();
  const a = recent.add(recent.create(), 'a', 2),
    b = recent.add(recent.create(), 'b', 1);
  assert.equal(recent.extract(recent.merge(a, b)), 'a');
});

test('a side view with a gap identifies an unmappable main window', async () => {
  const p = new Pipeline();
  const side = p.create([1]).windowInto(slidingWindows(2, 10)).asList();
  const main = p.create([1]).windowInto(fixedWindows(5));
  await assert.rejects(main.mapWithSideInput(side, (_, s) => s).collect(), /no matching side window/);
});

test('sliding side inputs use the earliest match for each main window, even before the epoch', async () => {
  const p = new Pipeline();
  const side = p
    .create([-12, -10, -7, -4, -1, 2, 5, 8])
    .withTimestamps((t) => t)
    .windowInto(slidingWindows(10, 3, -1))
    .asList();
  const main = p
    .create([-2, 4])
    .withTimestamps((t) => t)
    .windowInto(slidingWindows(4, 2));
  assert.deepEqual(await main.mapWithSideInput(side, (t, values) => [t, values]).collect(), [
    [-2, [-7, -4, -1, 2]],
    [-2, [-10, -7, -4, -1]],
    [4, [-1, 2, 5, 8]],
    [4, [-4, -1, 2, 5]],
  ]);
});

test('sliding side lookups reject unsafe bounds at either end of the matching windows', async () => {
  const p = new Pipeline();
  const side = p.create([]).windowInto(slidingWindows(1e15, 1e14)).asList();
  for (const t of [-MAX_TIMESTAMP, MAX_TIMESTAMP]) {
    const main = p
      .create([t])
      .withTimestamps((v) => v)
      .windowInto(fixedWindows(1));
    await assert.rejects(
      main.mapWithSideInput(side, (_, s) => s).collect(),
      /bounds exceed integer precision/,
    );
  }
});

test('non-Error callback failures survive a second failure from source cleanup', async () => {
  const pc = new Pipeline().from(function* () {
    try {
      yield 1;
    } finally {
      throw new Error('cleanup');
    }
  });
  await assert.rejects(
    pc
      .map(() => {
        throw 'invalid value';
      }, 'ReadRow')
      .collect(),
    (err) => {
      assert.equal(err.step, 'ReadRow');
      assert.equal(err.cause, 'invalid value');
      return true;
    },
  );
});

test('iterator cancellation stops consumption between reads', async () => {
  const stop = new AbortController();
  const iterator = new Pipeline().create([false, true]).iterate({ signal: stop.signal });
  assert.deepEqual(await iterator.next(), { value: false, done: false });
  stop.abort();
  await assert.rejects(iterator.next(), { name: 'AbortError' });
  assert.notEqual(structuralKey(false), structuralKey('false'));
});

test('tuple keys retain escaped text, sparse slots and independent byte offsets', () => {
  const bytes = new Uint8Array([9, 0, 255, 1]);
  const ref = { note: 'a\0b', bytes: bytes.subarray(1, 3) };
  assert.equal(
    structuralKey(['é', 9007199254740993n, , -0, ref, ref]),
    '["é",9007199254740993n,u,0,{"bytes":bAP8=,"note":"a\\u0000b"},{"bytes":bAP8=,"note":"a\\u0000b"}]',
  );
  assert.notEqual(structuralKey(['a,b', 'c']), structuralKey(['a', 'b,c']));
  const outer = [ref];
  outer.push({ next: [outer] });
  assert.throws(() => structuralKey(outer), /Cyclic grouping key/);
});

test('wide flatten plans retain every input edge but list the shared source once', () => {
  const p = new Pipeline();
  const source = p.create([1]);
  const plan = p.flatten(Array(200_000).fill(source)).explain();
  assert.equal(plan.length, 2);
  assert.equal(plan[1].inputs.length, 200_000);
  assert.ok(plan[1].inputs.every((id) => id === plan[0].id));
});
