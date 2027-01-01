// Run `npm run demo` from the repository root.

import { Pipeline } from 'beam-typescript';
import { readText } from 'beam-typescript/io';

const p = new Pipeline();
const files = process.argv.slice(2);
const lines = files.length
  ? p.apply(readText(files))
  : p.create(['Blue boat, blue sky.', 'A blue boat.']);
const words = lines.flatMap((line) => line.toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? []);
const { values } = await p.run({ counts: words.countPerElement(), total: words.count() });
const sorted = values.counts.sort(([a, x], [b, y]) => y - x || a.localeCompare(b));
for (const [word, count] of sorted) console.log(word, count);
console.log('Total', values.total[0]);
