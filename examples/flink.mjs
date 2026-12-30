import { Pipeline, TestStream } from 'beam-typescript';
import { StreamExecutionEnvironment, beamSource, OutputTag, collectSink } from 'flink-typescript';

const sales = new TestStream()
  .add(7, 1)
  .advanceWatermarkTo(9)
  .add(3, 9)
  .advanceWatermarkTo(10)
  .add(5, 9)
  .advanceWatermarkTo(14)
  .add(11, 5)
  .advanceWatermarkTo(15)
  .add(19, 9);

const purchases = new Pipeline().stream(sales).map((amount) => ({ store: 'west', amount }));
const env = new StreamExecutionEnvironment();
const expired = new OutputTag('expired');
const totals = env
  .fromSource(beamSource(purchases))
  .keyBy((sale) => sale.store)
  .windowTumbling(10)
  .allowedLateness(5)
  .sideOutputLateData(expired)
  .reduce((a, b) => ({ store: a.store, amount: a.amount + b.amount }));

const updates = totals.sinkTo(collectSink());
const late = totals.getSideOutput(expired).sinkTo(collectSink());
const result = await env.execute('store-sales');
for (const { value, timestamp } of updates.valueFrom(result)) {
  console.log(value.store, value.amount, timestamp);
}
for (const { value } of late.valueFrom(result)) {
  console.log('expired', value.amount);
}
