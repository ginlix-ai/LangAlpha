// Where emitted code reads a translation namespace, for
// scripts/check-pack-boundary.mjs to find a pack's namespace in a bundle built
// without the pack. Each shape is a key, an option or a call, in source and in
// minified spelling, never the bare word: a namespace such as `orders` or
// `dashboard` is also an ordinary word, a query key or a route segment.

export interface NamespaceRead {
  ns: string;
  shape: string;
  excerpt: string;
}

const QUOTE = '["\'`]';
const escape = (text: string) => text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
/** One quoted string, any of the three quotes a bundler may pick. */
const quoted = (ns: string) => `${QUOTE}${escape(ns)}${QUOTE}`;
const ANY = `${QUOTE}[^"'\`\\s]*${QUOTE}`;
/** A string, or a short list holding it. */
const named = (ns: string) => `(?:${quoted(ns)}|\\[[^\\]]{0,300}?${quoted(ns)}[^\\]]{0,300}?\\])`;

const I18N_METHODS = [
  'addResourceBundle',
  'addResources',
  'getFixedT',
  'getResourceBundle',
  'hasLoadedNamespace',
  'hasResourceBundle',
  'loadNamespaces',
  'reloadResources',
  'setDefaultNamespace',
].join('|');

/** Each shape as a pattern for one namespace. */
const SHAPES: [string, (ns: string) => string][] = [
  // `t('ns:key')`, and any key written out with its namespace.
  ['key', (ns) => `${QUOTE}${escape(ns)}:`],
  // `t('key', { ns: 'x' })`, `{ ns: ['x'] }`, `"ns":"x"`.
  ['ns option', (ns) => `(?:\\bns|${QUOTE}ns${QUOTE})\\s*:\\s*${named(ns)}`],
  // `useTranslation('x')`, `(0, m.useTranslation)('x')`.
  ['useTranslation', (ns) => `\\buseTranslation\\s*\\)?\\s*\\(\\s*${named(ns)}`],
  // `const { t } = useTranslation('x')` once minified: `{t:a}=b("x")`.
  ['t from a call', (ns) => `\\{[^{}]*?\\bt\\s*(?::\\s*[\\w$]+)?\\s*(?:,[^{}]*)?\\}\\s*=\\s*(?:\\(0,\\s*)?[\\w$.]+\\)?\\s*\\(\\s*${named(ns)}`],
  // `i18n.loadNamespaces('x')`, `i18n.getFixedT(null, 'x')`, …: method names survive minification.
  ['i18next method', (ns) => `\\.(?:${I18N_METHODS})\\s*\\([^()]{0,200}?${quoted(ns)}`],
];

/**
 * A list of namespaces passed as an argument: the last argument of
 * `withCopy(() => import('./Page'), ['x'])`, or a loader's only one. Every
 * element must name a namespace, which keeps out a query key or a list of
 * setting groups that happens to hold the word.
 */
const LIST = new RegExp(`[(,]\\s*\\[\\s*(${ANY}(?:\\s*,\\s*${ANY})*)\\s*,?\\s*\\]\\s*\\)`, 'g');

/**
 * Each read in `code` of one of `namespaces`. `known` is every namespace the
 * app has, base's and every pack's, for telling a list of namespaces from a
 * list that holds one by chance.
 */
export function namespaceReads(code: string, namespaces: readonly string[], known: ReadonlySet<string>): NamespaceRead[] {
  const reads: NamespaceRead[] = [];
  const excerpt = (at: number, length: number) => code.slice(Math.max(0, at - 30), at + length + 10);
  for (const ns of namespaces) {
    for (const [shape, pattern] of SHAPES) {
      for (const match of code.matchAll(new RegExp(pattern(ns), 'g'))) {
        reads.push({ ns, shape, excerpt: excerpt(match.index, match[0].length) });
      }
    }
  }
  const wanted = new Set(namespaces);
  for (const match of code.matchAll(LIST)) {
    const names = [...match[1].matchAll(new RegExp(ANY, 'g'))].map(([item]) => item.slice(1, -1));
    if (!names.every((name) => known.has(name))) continue;
    for (const ns of names.filter((name) => wanted.has(name))) {
      reads.push({ ns, shape: 'namespace list', excerpt: excerpt(match.index, match[0].length) });
    }
  }
  return reads;
}
