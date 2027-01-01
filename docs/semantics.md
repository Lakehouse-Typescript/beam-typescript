# Execution and time

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Running a graph](#running-a-graph) · [Time and windows](#time-and-windows) · [Panes](#panes) · [Keys, lookups and state](#keys-lookups-and-state) · [Publishing data](#publishing-data)

## Running a graph

A `Pipeline` owns its collections. Transform methods return new collections and leave their inputs
available for other branches. Give `Pipeline.run` a record of outputs to execute their shared ancestors
once and collect each result. Use `explain()` to inspect step IDs, names, input edges, boundedness and
windowing. The IDs also identify entries in `metrics.steps` and `PipelineError`. The original exception
is available as `cause`.

`create` snapshots the iterable at graph construction. Values and keys are shared by reference. Treat
them as immutable. Use `from` for a finite generator and `live` or `stream` for a continuing source. Each
factory receives the run's `AbortSignal`. Use it in upstream requests so a cancelled read can release its
resources.

`collect`, `collectWindowed` and `run` keep all selected results. `iterate` hands off one value at a
time. `iterateWindowed` emits one result per window membership and includes the pane, timestamp and
window bounds. `iterateEvents` sends timestamped elements and both clocks in runner order. Each element
appears once. An aggregate forwards its output watermark after applying timestamp holds. The receiving
pipeline assigns its own windows. All three iterators return run metrics on normal completion. Breaking
out of a `for await` loop cancels that run. Calling `return()` during a pending `next()` signals the
source immediately. The pending read rejects with `AbortError` and the close resolves after the runner
stops. `forEach` awaits each consumer before continuing. If a callback aborts a run, the runner skips the
remaining sliding windows for that element. Sources may have one read in flight each. Independent sources
interleave as reads complete. Use an explicit sort after collection when output order matters.

`map`, `flatMap` and `filter` operate on each element once, preserving all its window memberships.
`parDo` and `doFn` invoke the callback for each window, with the current timestamp, pane and metrics.
Return an iterable of outputs, an async iterable, or `undefined`. `doFn` creates an instance per run,
calls `setup` once, and calls `teardown` for successfully opened instances in reverse order.

`tryMap` separates successful values and `{ input, error }` records. Select both outputs in one run to
execute the callback once. Each ordinary exception fails the current execution. Application code owns the
effects it performs in callbacks.

## Time and windows

Event time is an integer count of milliseconds from the Unix epoch within the JavaScript Date range.
Bounded values start at 0. `withTimestamps` changes the event timestamp. Call `windowInto` after
timestamp assignment to compute new memberships.

| Function                               | Assignment                                                                          |
| -------------------------------------- | ----------------------------------------------------------------------------------- |
| `globalWindows()`                      | One interval across all event time                                                  |
| `fixedWindows(size, offset)`           | One interval starting at `offset + n × size`                                        |
| `slidingWindows(size, period, offset)` | Every covering interval starting at `offset + n × period`                           |
| `sessionWindows(gap)`                  | Start with `[time, time + gap)` and merge overlapping intervals per key at grouping |

Starts are inclusive and ends exclusive. Touching sessions stay separate. Offsets wrap over the size or
period. Sliding windows allow up to 100,000 memberships per element. A period larger than the size
creates gaps. Rewindowing replaces prior memberships. Use `withWindow()` to turn each membership into a
separate record first.

The event watermark estimates the lower bound of future event times. `stream` accepts
`timestamped(value, time)`, `watermark(time)` and `processingTime(time)` events. Watermarks advance
strictly. Processing time is a separate nondecreasing clock starting at zero. `TestStream` advances it by
a duration. A processing tick reaches downstream steps before the results it triggers. For example, a
pane emitted at 100 ms starts a downstream 5 ms delay with a deadline of 105 ms. Timers already due at
100 ms fire before that pane arrives. Finishing a source advances its watermark to infinity. `flatten`
uses the minimum input watermark and maximum processing clock. Inputs share a single windowing strategy.

`live` derives watermarks from the highest event timestamp seen minus `watermarkLag`. The default lag is
zero. It uses a monotonic processing clock with a default tick interval of 100 ms. Idle periods advance
processing time. Event-time progress resumes with new events or source completion. Use explicit events
for a source that publishes its own watermarks.

## Panes

A grouping or combine step emits on time when the watermark reaches the exclusive window end. The default
allowed lateness is zero. A window expires at `end + allowedLateness`. After expiry, the step counts each
skipped window membership in `lateDropped`. A positive allowance enables late corrections. The default
late firing runs for each late element.

`early` and `late` accept `afterCount(n)`, `afterProcessingTime(delay)`, `afterAll(...)` or
`afterAny(...)`. The delay starts at the first pending element. Conditions reset after each firing. The
runner emits an on-time pane for every active window, including an empty discarding pane following an
early firing. Expiry flushes any remaining late values. `isLast` marks a known final firing. A late
correction may be the last output observed while its window is still open.

`accumulation: 'discarding'` starts a fresh accumulator after each firing. `'accumulating'` retains all
inputs. Earlier session panes remain in the output when a later event bridges sessions. For a final
session result per key, use the on-time trigger on bounded input.

Output timestamps default to the last millisecond of the window, capped at `MAX_TIMESTAMP`.
`timestampCombiner` also accepts `'earliest'` and `'latest'`. These modes select among timestamps at or
ahead of the output watermark. Every accepted value contributes to the accumulator. A pane with only
older timestamps uses the last millisecond of its window, so a late correction can still reach shorter
downstream windows within the same lateness allowance.

The runner holds back output watermarks while a pending timestamp is needed. After each element or
processing tick, the watermark advances as soon as all remaining holds allow it. An accumulating early
pane keeps the timestamp needed for its on-time result. Each late pane starts a fresh timestamp
selection. For an unbounded global grouping, choose an early condition to obtain results during the run.

## Keys, lookups and state

`kv(k, v)` creates a readonly pair. `structuralKey` compares scalar values, arrays, plain records with
sorted field names, dates, and byte arrays by value. It groups signed zero together and preserves the
difference between strings, numbers and bigints. Convert custom objects to plain records before grouping.

`distinct()` emits each key once per nonempty pane. An early firing can leave an empty discarding pane at
the window boundary. In that case, `countPerElement()` reports zero and `distinct()` skips the key.
Accumulating panes and late updates can emit the key again.

`groupByKey` and `coGroupByKey` retain values by key and window. Joins emit the Cartesian product of
matching groups. Outer joins use `undefined` for a missing side. For bounded memory per active group,
choose a compact combiner such as `sum()` or `mean()`. A custom `CombineFn` implements `create`, `add`,
`merge` and `extract`. Merge combines partial accumulators, including sessions joined by a bridge. Return
stable snapshots from `extract`. Global bounded combines emit the empty accumulator result by default.
Set `emitDefault: false` to emit just populated windows.

Side inputs materialize a bounded collection. A global view serves every main window. Other views project
the main window's final timestamp into the earliest starting matching side window.
`asSingleton(defaultValue)` uses its default for an empty window. Each `asMap` key must be unique.
Independent side sources run first. Shared ancestors can require buffering main values until the view is
complete.

`stateful` gives each key and non-merging window its own state and named timers. `create` supplies the
initial state. `clearState` restores it. Setting an existing timer ID replaces it across time domains.
Event timers fire in deadline order on watermark progress. Processing timers preserve the event timestamp
of the scheduling callback. A timer callback can schedule a deadline beyond the current clock. Window
expiry releases the state and remaining timers. Clearing state also releases the key as soon as its last
timer is gone. See [the idle timer example](../examples/timers.mjs).

## Publishing data

Text, JSON Lines, Arrow and Parquet writers write to a temporary file on the destination filesystem, sync
the file, then publish it. The default creates a new destination atomically via a hard link. With
`overwrite: true` the writer renames the completed file into place. Supply an existing parent directory.
JSON Lines uses one JSON value per line and skips blank input lines by default.

Text and JSON Lines readers validate UTF-8 and include the path and physical line in decoding errors.
Each file can start with a UTF-8 byte order mark. LF, CRLF and CR all count as one line ending.

`readJsonLines` preserves plain integer tokens outside the safe JavaScript range as `bigint`, including
in nested objects and arrays. This keeps IDs such as `9007199254740992` and `9007199254740993` distinct
when grouping by key. Set `largeIntegers: 'string'` for decimal strings or `largeIntegers: 'number'` to
use JavaScript number rounding. The `parse` callback receives the selected representation. Safe integers,
decimals and exponent notation use `number`, and quoted values stay strings.

`writeJsonLines` writes each `bigint` as an exact, unquoted integer. A small `bigint` such as `42n`
therefore reads back as `42`. To keep one key type across the safe-integer boundary, convert both sizes
to `bigint` or string in your `parse` callback. Both adapters require finite JavaScript numbers.

`writeArrow` accepts a bounded collection and an explicit Arrow schema. Each run writes a single IPC
stream with a schema, up to `batchSize` rows per record batch and an end marker. The default is 1024
rows. An empty result still carries its schema. The runner waits for each batch to reach the writer
before filling the next one. Memory follows the rows in the current batch and any dictionaries selected
by the caller.

`readArrow` opens a path or calls a source factory on each execution. A Web response body or a generator
instance supplies one execution. For replay, provide a factory that opens a fresh response body or
generator. Beam forwards the execution signal to factories and range reads and closes the current
iterator when a consumer finishes early.

An Iceberg append streams one bounded execution into a single `table.append` call. Read from the returned
table to use its new snapshot. The table implementation owns snapshot publication and conflict handling.
The [lakehouse example](../examples/lakehouse.mjs) covers the complete path.
