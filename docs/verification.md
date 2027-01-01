# Local verification

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Run `npm ci` to install dependencies, then `npm run check` to verify the checkout. The package check installs the tarball in a
temporary application, compiles strict consumer fixtures against its declarations, runs the quick start,
and exercises each example. The application first loads the core with just the standard library. A second
pass includes the Arrow, Parquet and Iceberg peers.

## Apache Beam comparison

The comparison runs locally with the Python SDK. A virtual environment keeps that dependency separate
from the TypeScript package. The development comparison used Python 3.12 and Apache Beam 2.79.0.

```sh
python3.12 -m venv --without-pip .venv
pip --python .venv/bin/python install apache-beam
npm run test:reference
```

The command looks for the project's `.venv` first and falls back to `python3`. Set `BEAM_PYTHON` to
choose an existing interpreter with Apache Beam installed.

The reference runner uses the Python DirectRunner and a seeded set of 800 events. It compares each key,
sum, start, end and output timestamp for fixed, sliding and session windows. The streaming case also
compares timing, pane index and the first flag across accumulating and discarding firings. A separate
single-key replay checks `earliest` and `latest` timestamps for on-time results and late corrections. The
harness converts timestamps to milliseconds and sorts outputs to account for runner ordering.

For multiple keys, the local runner uses the input watermark to classify a correction after its on-time
pane as late. With `earliest` or `latest`, Python DirectRunner 2.79.0 can label that correction early
when another key holds the output watermark.

The harness loads the installed SDK's
[standard coder examples](https://github.com/apache/beam/blob/master/model/fn-execution/src/main/resources/org/apache/beam/model/fnexecution/v1/standard_coders.yaml)
for 13 coder types. It checks the decoded value of each case and exact bytes for deterministic encodings.
The local tests also exercise length prefixes, Unicode, signed integer limits, nested values, invalid
lengths, truncated inputs and timer flags.

## Binary data

The first argument to `encode` or `decode` is the value or bytes. Pass `true` as the second argument for
nested framing. Wire timestamps, intervals, pane indices and signed varints use `bigint` to preserve all
64 bits. The runtime event APIs use JavaScript numbers in milliseconds. Iterable coders use arrays of up
to one million entries and decode both counted and chunked sequences.

```js
import { kvCoder, stringUtf8Coder, varIntCoder } from 'beam-typescript/coders';

const coder = kvCoder(stringUtf8Coder, varIntCoder);
const bytes = coder.encode(['west', 17n]);
const [store, amount] = coder.decode(bytes);
console.log(store, amount);
```

The comparison measures the listed scenarios and wire types. The [feature guide](../FEATURES.md)
describes the execution model and scope.

## Long-running jobs

Run `npm run test:stress` to process 250,000 rows under a 64 MiB V8 old-space limit. Each row uses a
fresh state key, clears it, and contributes to a windowed sum. The check verifies every pane, the final
count, and the number of released keys. Set `ROWS` to adjust the input size.
