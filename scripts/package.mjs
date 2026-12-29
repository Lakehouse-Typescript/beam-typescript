import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, copyFile, readFile, rm, symlink, writeFile, readdir } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const dir = await mkdtemp(join(tmpdir(), 'beam-consumer-'));
const run = (command, args, cwd = dir) =>
  execFileSync(command, args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'] }).trim();
const node = (...args) => run(process.execPath, args);
const checkTypes = () => node(resolve('node_modules/typescript/bin/tsc'), '-p', dir);
try {
  const [packed] = JSON.parse(
    run('npm', ['pack', '--json', '--silent', '--pack-destination', dir], process.cwd()),
  );
  const paths = packed.files.map((f) => f.path);
  for (const name of [
    'dist/index.js',
    'dist/index.d.ts',
    'dist/arrow.js',
    'dist/arrow.d.ts',
    'README.md',
    'FEATURES.md',
    'NOTICE',
    'LICENSE',
    'examples/word-count.mjs',
    'docs/semantics.md',
  ])
    assert.ok(paths.includes(name), name);
  for (const path of paths) assert.doesNotMatch(path, /^(src|test|scripts|reference)\/|\.map$/);
  await writeFile(
    join(dir, 'package.json'),
    JSON.stringify({ name: 'beam-consumer', private: true, type: 'module' }),
  );
  run('npm', [
    'install',
    '--offline',
    '--no-fund',
    '--no-audit',
    '--ignore-scripts',
    './' + packed.filename,
  ]);
  const root = join(dir, 'node_modules', 'beam-typescript');
  const manifest = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  const installed = await readdir(join(dir, 'node_modules'));
  for (const peer of Object.keys(manifest.peerDependencies)) assert.ok(!installed.includes(peer), peer);
  await copyFile('test/consumer.ts', join(dir, 'index.ts'));
  await writeFile(
    join(dir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        module: 'NodeNext',
        target: 'ES2022',
        lib: ['ES2024'],
        strict: true,
        noEmit: true,
        types: ['node'],
        noUncheckedIndexedAccess: true,
        exactOptionalPropertyTypes: true,
        typeRoots: [resolve('node_modules/@types')],
      },
    }),
  );
  const readme = await readFile(join(root, 'README.md'), 'utf8');
  for (const [index, match] of [...readme.matchAll(/```ts\n([\s\S]*?)```/g)].entries()) {
    await writeFile(join(dir, 'readme-' + index + '.ts'), match[1]);
  }
  checkTypes();
  const example = (name) => node(join(root, 'examples', name + '.mjs'));
  assert.equal(example('word-count'), 'blue 3\nboat 2\na 1\nsky 1\nTotal 7');
  assert.equal(example('revenue'), 'west early 20\nwest onTime 25\nwest late 29\nExpired 1');
  assert.equal(example('timers'), '4000 b 5\n5000 a 3,8');
  const samples = [...readme.matchAll(/```js\n([\s\S]*?)```/g)];
  assert.deepEqual(
    samples.map((match) => node('--input-type=module', '--eval', match[1])),
    ['west 17\neast 8', 'tea 9 0 13000 onTime'],
  );
  for (const peer of Object.keys(manifest.peerDependencies)) {
    assert.ok(manifest.peerDependenciesMeta[peer].optional);
    await symlink(resolve('node_modules', peer), join(dir, 'node_modules', peer), 'junction');
  }
  await copyFile('test/connectors.ts', join(dir, 'connectors.ts'));
  checkTypes();
  for (const name of Object.keys(manifest.exports)) {
    if (name !== './package.json')
      node(
        '--input-type=module',
        '--eval',
        'await import(' + JSON.stringify(name.replace('.', manifest.name)) + ')',
      );
  }
  assert.equal(example('lakehouse'), 'west 17\neast 8');
  assert.equal(example('arrow'), '9007199254740993 -1');
  console.log(
    'Verified ' +
      packed.filename +
      ' (' +
      packed.size +
      ' bytes), public imports, consumer types, README and all examples.',
  );
} finally {
  await rm(dir, { recursive: true, force: true });
}
