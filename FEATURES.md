# Feature guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Guide](GUIDE.md)

The package implements a local, in-process subset of the
[Beam programming model](https://beam.apache.org/documentation/programming-guide/). TypeScript functions
run directly in Node.js. The runner shares common steps across outputs and scopes state to an execution.

## Pipelines and transforms

| Task                  | API                                                                                                                                              |
| --------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| Create a collection   | `Pipeline.create` snapshots a sequence, `from` reopens finite iterables, `live` drives a real processing clock, `stream` accepts explicit events |
| Transform elements    | `map`, `flatMap`, `filter`, `parDo`, `doFn`, `apply`                                                                                             |
| Handle branches       | `partition`, `flatten`, `tryMap`, `Pipeline.run`                                                                                                 |
| Group records         | `groupBy` with a field or selector, `keyBy`, `kv`, `groupByKey`, `keys`, `values`, `mapValues`                                                   |
| Join                  | `coGroupByKey` and inner, left, right, or full `join`                                                                                            |
| Aggregate             | `combineGlobally`, `combinePerKey`, `combineBy`, `count`, `countPerElement`, `distinct`                                                          |
| Choose an accumulator | `sum`, `count`, `mean`, `min`, `max`, `top`, `latest`, `toList` or a custom `CombineFn`                                                          |
| Share bounded lookups | `asSingleton`, `asList`, `asMap`, `mapWithSideInput`                                                                                             |
| Inspect results       | `explain`, `collect`, `collectWindowed`, `withWindow`, `forEach`, `forEachWindowed`, `iterate`, `iterateEvents`, `iterateWindowed`               |
| Measure execution     | Per-step element totals, user counters, distributions, gauges and pane counts                                                                    |

## Streaming

- Fixed, sliding, global, and merging session windows with half-open intervals.
- Event timestamps, monotone watermarks, allowed lateness, and end, earliest, or latest output
  timestamps.
- Early and late firings by element count or processing time, combined with `afterAny` and `afterAll`.
- Accumulating and discarding panes with timing, index, first, and last flags.
- Mutable state per key and window with named event-time and processing-time timers.
- `TestStream` for repeatable inputs. Live and explicit event sources support `AbortSignal` and
  downstream backpressure.

## Files and tables

Text and JSON Lines readers handle multiple files, UTF-8 byte order marks, header skipping, and physical
line numbers. File writers stage output beside the destination and publish on success.
[Arrow transforms](GUIDE.md#arrow-ipc) read sequential streams or projected file ranges and write typed
IPC streams in bounded batches. Parquet readers use byte ranges and support projection, limits and
filters. The Parquet writer streams batches. Iceberg readers accept local and bound table handles. Each
append consumes a finite pipeline and returns the resulting table handle.

## Binary interoperability

The `beam-typescript/coders` module exposes `bytesCoder`, `stringUtf8Coder`, `boolCoder`, `doubleCoder`,
`varIntCoder`, `kvCoder`, `nullableCoder`, `iterableCoder`, `lengthPrefixCoder`, `globalWindowCoder`,
`intervalWindowCoder`, `shardedKeyCoder`, `windowedValueCoder` and `timerCoder`. Each exposes its
standard URN, component coders, and `encode` and `decode` methods. See
[verification](docs/verification.md) for upstream comparison coverage.

## Execution scope

The local runner evaluates a graph in one process. It keeps working data in memory and starts each run
from its source factories. Applications own durable checkpoints, external side effects and recovery. For
portable distributed execution, see the
[official Apache Beam SDKs and runners](https://beam.apache.org/documentation/runners/capability-matrix/).
