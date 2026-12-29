"""Generate local reference results with the installed Apache Beam Python SDK."""
import json
import sys
import tempfile
from pathlib import Path

import apache_beam as beam
import yaml
from apache_beam.options.pipeline_options import PipelineOptions
from apache_beam.runners.direct.direct_runner import BundleBasedDirectRunner
from apache_beam.testing.test_stream import TestStream
from apache_beam.transforms import trigger, window
from apache_beam.utils.windowed_value import PaneInfoTiming


def record(item, filename, name, stream, w=beam.DoFn.WindowParam,
           timestamp=beam.DoFn.TimestampParam, pane=beam.DoFn.PaneInfoParam):
    key, value = item
    row = [key, value, w.start.micros // 1000, w.end.micros // 1000, timestamp.micros // 1000]
    if stream:
        row += [PaneInfoTiming.to_string(pane.timing), pane.index, pane.is_first]
    with open(filename, 'a', encoding='utf-8') as out:
        out.write(json.dumps([name, row]) + '\n')


def runner(streaming):
    return beam.Pipeline(runner=BundleBasedDirectRunner(),
                         options=PipelineOptions([], streaming=streaming))


def replay(sequence):
    events = TestStream().advance_watermark_to(0)
    for kind, *args in sequence:
        if kind == 'watermark':
            events = events.advance_watermark_to(args[0])
        elif kind == 'clock':
            events = events.advance_processing_time(args[0])
        else:
            key, value, timestamp = args
            events = events.add_elements([window.TimestampedValue((key, value), timestamp)])
    return events.advance_watermark_to_infinity()


def pipelines(case, filename):
    specs = {
        'fixed': window.FixedWindows(17, -3),
        'sliding': window.SlidingWindows(23, 7, 2),
        'sessions': window.Sessions(8),
    }
    with runner(False) as p:
        rows = (p | beam.Create(case['rows'])
                | beam.Map(lambda row: window.TimestampedValue((row[0], row[1]), row[2])))
        for name, spec in specs.items():
            _ = (rows | name + ' windows' >> beam.WindowInto(spec)
                 | name + ' totals' >> beam.CombinePerKey(sum)
                 | name + ' output' >> beam.Map(record, filename, name, False))

    with runner(True) as p:
        rows = p | replay(case['stream'])
        for label, mode in [('accumulating', trigger.AccumulationMode.ACCUMULATING),
                            ('discarding', trigger.AccumulationMode.DISCARDING)]:
            _ = (rows | label + ' windows' >> beam.WindowInto(
                window.FixedWindows(10), allowed_lateness=5, accumulation_mode=mode,
                trigger=trigger.AfterWatermark(early=trigger.AfterCount(2), late=trigger.AfterCount(1)))
                 | label + ' sum' >> beam.CombinePerKey(sum)
                 | label + ' record' >> beam.Map(record, filename, label, True))

    with runner(True) as p:
        rows = p | replay(case['corrections'])
        for label, combiner in [('earliest', window.TimestampCombiner.OUTPUT_AT_EARLIEST),
                                ('latest', window.TimestampCombiner.OUTPUT_AT_LATEST)]:
            _ = (rows | label + ' windows' >> beam.WindowInto(
                window.FixedWindows(10), allowed_lateness=5, timestamp_combiner=combiner,
                accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)))
                 | label + ' sum' >> beam.CombinePerKey(sum)
                 | label + ' record' >> beam.Map(record, filename, label, True))


def vectors():
    path = Path(beam.__file__).parent / 'portability' / 'api' / 'standard_coders.yaml'
    supported = {'bytes', 'bool', 'string_utf8', 'varint', 'kv', 'interval_window', 'iterable',
                 'global_window', 'windowed_value', 'double', 'nullable', 'sharded_key', 'timer'}

    def exact(value):
        if isinstance(value, list):
            return [exact(x) for x in value]
        if isinstance(value, dict):
            return {k: exact(v) for k, v in value.items()}
        if type(value) is int and abs(value) >= 2**53:
            return str(value)
        return value

    with path.open(encoding='utf-8') as source:
        for doc in yaml.safe_load_all(source):
            if not doc or doc['coder']['urn'].split(':')[2] not in supported:
                continue
            for raw, value in doc['examples'].items():
                for nested in ([doc['nested']] if 'nested' in doc else [False, True]):
                    yield [doc['coder'], raw.encode('latin1').hex(), exact(value), nested,
                           doc['coder'].get('non_deterministic', False)]


if __name__ == '__main__':
    case = json.load(sys.stdin)
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / 'rows.jsonl'
        pipelines(case, str(path))
        rows = [json.loads(line) for line in path.read_text().splitlines()]
    print(json.dumps({'version': beam.__version__, 'results': rows, 'vectors': list(vectors())}))

