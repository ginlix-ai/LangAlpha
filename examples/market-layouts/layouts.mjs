import { readFileSync, writeFileSync, renameSync, mkdirSync, existsSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { homedir } from 'node:os';
import { publish, validate } from './model.mjs';

const source = (name) => readFileSync(new URL(name, import.meta.url), 'utf8');
const input = (path) => JSON.parse(readFileSync(path, 'utf8'));
const root = resolve(process.env.MARKET_LAYOUTS_HOME || join(homedir(), '.langalpha-layout-prototype'));
const stack = process.argv.includes('--stack');
const output = join(root, 'market-view.html');
const start = '<script type="application/json" id="published">';

function readLibrary(action) {
  if (!existsSync(output)) return [];
  const html = readFileSync(output, 'utf8');
  if (['publish', 'update'].includes(action) && !stack && html.includes('const useStack = true;')) {
    throw Error('This library uses Market View data. Pass --stack to keep using it.');
  }
  const raw = html.split(start)[1]?.split('</script>')[0];
  if (!raw) throw Error('Unrecognized library. Choose a different MARKET_LAYOUTS_HOME.');
  return JSON.parse(raw);
}

function build(items, draft, target) {
  const encode = (value) => JSON.stringify(value).replaceAll('<', '\\u003c');
  // Keep private names in the shared module out of the demo's script scope.
  const shared = source('../../web/src/packs/finance/marketLayouts/model.mjs').replace(/^export /gm, '');
  const bindings = '{ validateMarketLayout, compute, needsPeriod, needsBenchmark }';
  const demo = source('model.mjs').replace(/^(import |export \* ).*$/gm, '').replace(/^export /gm, '');
  const html = source('viewer.html')
    .replace('<!--LIBRARY-->', () => start + encode(items) + '</script>')
    .replace('/*MODEL*/', () => `const ${bindings} = (() => {
${shared}
return ${bindings};
})();
${demo}`)
    .replace('/*DRAFT*/', () => encode(draft))
    .replace('/*PREVIEW*/', () => String(target === join(root, 'preview.html')))
    .replace('/*STACK*/', () => String(stack))
    .replace('/*VIEW*/', () => source('viewer.js'));
  mkdirSync(root, { recursive: true });
  const temp = target + '.' + process.pid;
  writeFileSync(temp, html, { flag: 'wx' });
  renameSync(temp, target);
  console.log(target);
}

function run([action, arg]) {
  const items = readLibrary(action);
  const example = validate(JSON.parse(source('pairs.json')));
  switch (action) {
    case 'list':
      return console.log(items.map(({ layout, version }) => layout.name + ' v' + version).join('\n'));
    case 'get': {
      const item = items.find((i) => i.layout.name === arg);
      if (!item) throw Error('Layout not found.');
      return console.log(JSON.stringify(item.layout, null, 2));
    }
    case 'preview':
      return build(items, validate(input(arg)), join(root, 'preview.html'));
    case 'publish':
    case 'update': {
      const layout = validate(input(arg));
      return build(publish(items, layout, action === 'update'), null, output);
    }
    case 'demo': {
      const layouts = ['breakout', 'regime', 'clean'].map((name) => JSON.parse(source(name + '.json')));
      return build(
        layouts.reduce((list, l) => publish(list, l), []),
        example,
        join(root, 'demo.html'),
      );
    }
    default:
      throw Error('Use demo, list, get NAME, preview FILE, publish FILE or update FILE.');
  }
}

try {
  run(process.argv.slice(2).filter((arg) => arg !== '--stack'));
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
