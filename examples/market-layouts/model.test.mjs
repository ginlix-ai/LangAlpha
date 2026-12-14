import test from 'node:test';
import { Script } from 'node:vm';
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { execFileSync } from 'node:child_process';
import {
  compute,
  publish,
  validate,
  validateMarketLayout,
  symbols,
  sampleBars,
  studies,
  needsPeriod,
  needsBenchmark,
} from './model.mjs';

const example = JSON.parse(readFileSync(new URL('breakout.json', import.meta.url)));
const data = Object.fromEntries(symbols.map((s) => [s, sampleBars(s)]));

test('a CLI preview is private and two publishing directories share a library', (t) => {
  const root = mkdtempSync(join(tmpdir(), 'market-view-test-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const a = join(root, 'a'),
    b = join(root, 'b');
  mkdirSync(a);
  mkdirSync(b);
  const cli = fileURLToPath(new URL('layouts.mjs', import.meta.url));
  const run = (cwd, ...args) =>
    execFileSync(process.execPath, [cli, ...args], {
      cwd,
      env: { ...process.env, MARKET_LAYOUTS_HOME: join(root, 'personal') },
      encoding: 'utf8',
    }).trim();
  writeFileSync(join(a, 'study.json'), JSON.stringify(example));
  const preview = readFileSync(run(a, 'preview', 'study.json'), 'utf8');
  const script = preview.match(/<script>([\s\S]*?)<\/script>/);
  assert.ok(script);
  assert.doesNotThrow(() => new Script(script[1]));
  assert.equal(run(b, 'list'), '');
  run(a, 'publish', 'study.json');
  rmSync(a, { recursive: true });
  assert.deepEqual(JSON.parse(run(b, 'get', example.name)), example);
  writeFileSync(join(b, 'study.json'), JSON.stringify({ ...example, sessions: 126 }));
  run(b, 'update', 'study.json');
  assert.equal(run(b, 'list'), 'Breakout radar v2');
  assert.equal(JSON.parse(run(b, 'get', example.name)).sessions, 126);
});

test('schema excludes workspace references, executable content and unsafe lookbacks', () => {
  for (const extra of [{ workspaceId: 'a' }, { script: 'code' }, { name: '<script>' }, { panes: [] }])
    assert.throws(() => validate({ ...example, ...extra }));
  for (const period of [0, 3.1, 500, '20'])
    assert.throws(() => validate({ ...example, panes: [{ ...example.panes[0], period }] }));
  const library = publish([], example);
  assert.throws(() => publish(library, example));
  assert.deepEqual(publish(library, { ...example, sessions: 21 }, true)[0].history, [example]);
});

test('all studies work at both ends of replay and only consume preceding history', () => {
  for (const study of Object.keys(studies)) {
    const spec = { study, symbol: '$symbol' };
    if (needsPeriod(study)) spec.period = 100;
    if (needsBenchmark(study)) spec.benchmark = 'QQQ';
    const early = compute(spec, 'NVDA', data, 230, 126);
    const late = compute(spec, 'NVDA', data, 320, 126);
    for (const row of [...early, ...late]) assert.ok(Number.isFinite(row.value));
    if (!['index', 'drawdown'].includes(study)) assert.deepEqual(early.at(-1), late[35]);
  }
});

test('selected bindings follow the ticker while pinned panes stay fixed', () => {
  const [dynamic] = example.panes,
    pinned = { ...dynamic, symbol: 'SPY' };
  const read = (spec, symbol) => compute(spec, symbol, data, 274, 63).at(-1);
  assert.deepEqual(read(pinned, 'NVDA'), read(pinned, 'GOOGL'));
  assert.notEqual(read(dynamic, 'NVDA').value, read(dynamic, 'GOOGL').value);
  assert.equal(read(example.panes[1], 'QQQ').value, 0);
});

test('channel and volume windows exclude the bar being judged', () => {
  const fixture = { NVDA: [1, 2, 3, 8].map((close) => ({ high: close, low: close, close, volume: close })) };
  const calc = (i) => compute({ ...example.panes[i], period: 3 }, 'NVDA', fixture, 4, 1)[0];
  assert.deepEqual(calc(0), { value: 8, upper: 3, lower: 1, signal: true });
  assert.equal(calc(2).value, 4);
});

test('Market View accepts only installed panels on the active ticker price chart', () => {
  const price = { study: 'price', symbol: '$symbol' };
  const mixed = { ...example, panes: [price], panels: ['similar-periods', 'monthly-returns'] };
  assert.deepEqual(validateMarketLayout(mixed), mixed);
  assert.throws(() => validate(mixed));
  for (const panels of [[], ['bad'], ['monthly-returns', 'monthly-returns'], [{ html: '<script>' }]])
    assert.throws(() => validateMarketLayout({ ...mixed, panels }));
  assert.throws(() => validateMarketLayout({ ...mixed, panes: [{ ...price, symbol: 'SPY' }] }));
});

test('panning keeps indexed returns and drawdown relative to the visible start', () => {
  for (const study of ['index', 'drawdown']) {
    const pane = { study, symbol: '$symbol', benchmark: 'SPY' };
    const panned = compute(pane, 'NVDA', data, 300, 280, 150);
    const visible = compute(pane, 'NVDA', data, 200, 50);
    assert.deepEqual(panned.slice(130, 180), visible);
  }
});
