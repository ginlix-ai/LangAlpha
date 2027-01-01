#!/usr/bin/env node
// node scripts/product-env.mjs <config.yaml> [overlay.yaml]
//
// Prints the VITE_ lines a web build of a deployment needs, read from the
// server's config.yaml: the product's name, pages and opening page from
// `product`, the packs from `packs` and the folders they sit in from
// `pack_roots`. That keeps config.yaml the one place a product is named and
// the build's env a copy of it. Every line is printed, defaults included, so
// the output is the build's whole statement of the product.
//
// It reads what the server reads (src/config/product.py): a block that keeps
// LangAlpha's name takes LangAlpha's value for each key it leaves out, and one
// naming another product gives its own identity and has only the pages its
// links list, so a page it leaves out or sets null prints empty, which the app
// reads as no such page. An absent `packs` is finance (src/packs/__init__.py),
// and an overlay merges as an APP_ENV overlay does (load_yaml_config): maps
// key by key, lists replaced, a null setting nothing.
//
// The web carries no YAML parser, so this reads the three keys' plain block
// YAML (mappings, block or flow lists, plain or quoted scalars, comments) and
// refuses anything else in them rather than guess at it, but for a folded or
// literal block under a key it never prints (`identity: >`).

import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';

/**
 * A value as read: null, a string, a scalar of another type (which every key
 * read here refuses), a folded or literal block's text, a list or a mapping.
 * @typedef {null | string | NotString | BlockText | YamlValue[] | YamlMap} YamlValue
 * @typedef {{ notString: string }} NotString
 * @typedef {{ blockText: string }} BlockText
 * @typedef {{ [key: string]: YamlValue }} YamlMap
 * @typedef {{ indent: number, text: string }} Line
 * @typedef {{ name: string, docs: string | null, download: string | null, opening: string | null, packs: string[], packRoots: string[] }} Product
 */

const DEFAULTS = {
  name: 'LangAlpha',
  docs: 'https://docs.langalpha.ai',
  download: 'https://langalpha.ai/download',
  packs: ['finance'],
};
const PRODUCT_KEYS = ['name', 'identity', 'links', 'opening'];
/** @type {('docs' | 'download')[]} */
const LINK_KEYS = ['docs', 'download'];
const READ = new Set(['product', 'packs', 'pack_roots']);
/** What a name may not hold, as the server refuses: it fills format templates, a shell script and a unit file. */
const NAME_REFUSED = /[{}"\\$`\p{Cc}]/u;
/** The root every build reads first, as the server searches src/packs first. */
const DEFAULT_ROOT = 'src/packs';
/** web/, which the app's pack roots are relative to. */
const WEB = path.resolve(import.meta.dirname, '..');

class ProductEnvError extends Error {}

/**
 * A line's text with its comment removed: `#` at the start or after a space,
 * outside a quoted scalar. A quote opens a scalar only where one can start, so
 * an apostrophe inside a plain one opens nothing.
 * @param {string} line
 */
function uncomment(line) {
  /** @type {string | null} */
  let quote = null;
  for (let i = 0; i < line.length; i++) {
    const c = line[i];
    if (quote) {
      if (c === quote) quote = null;
    } else if ((c === '"' || c === "'") && /(^|[:\-[,{])\s*$/.test(line.slice(0, i))) {
      quote = c;
    } else if (c === '#' && (i === 0 || /\s/.test(line[i - 1]))) {
      return line.slice(0, i);
    }
  }
  return line;
}

/**
 * @param {string} text
 * @param {string} where
 * @returns {YamlValue}
 */
function scalar(text, where) {
  const t = text.trim();
  if (t === '' || t === '~' || /^(null|Null|NULL)$/.test(t)) return null;
  if (t.startsWith('"')) {
    if (!t.endsWith('"') || t.length < 2) throw new ProductEnvError(`${where}: an unclosed quoted string`);
    try {
      return JSON.parse(t);
    } catch {
      throw new ProductEnvError(`${where}: a double-quoted string this script cannot read: ${t}`);
    }
  }
  if (t.startsWith("'")) {
    if (!t.endsWith("'") || t.length < 2) throw new ProductEnvError(`${where}: an unclosed quoted string`);
    return t.slice(1, -1).replace(/''/g, "'");
  }
  if (/^[&*!|>{[@`%]/.test(t)) throw new ProductEnvError(`${where}: ${t} is YAML this script does not read`);
  if (/^(true|false|True|False|TRUE|FALSE|[-+]?\d[\d_]*(\.\d*)?([eE][-+]?\d+)?|[-+]?\.(inf|Inf|INF)|\.(nan|NaN|NAN))$/.test(t)) {
    return { notString: t };
  }
  return t;
}

/**
 * A flow list of scalars: `[]` or `[a, "b"]`.
 * @param {string} text
 * @param {string} where
 * @returns {YamlValue[]}
 */
function flowList(text, where) {
  if (!text.endsWith(']')) throw new ProductEnvError(`${where}: an unclosed list`);
  const inner = text.slice(1, -1).trim();
  if (!inner) return [];
  if (/[[\]{}]/.test(inner)) throw new ProductEnvError(`${where}: a nested flow collection this script does not read`);
  return inner.split(',').map((item) => scalar(item, where));
}

/**
 * The value of the lines under a key: a mapping, a list, or null for none.
 * @param {Line[]} lines
 * @param {string} where
 * @returns {YamlValue}
 */
function block(lines, where) {
  if (lines.length === 0) return null;
  const indent = lines[0].indent;
  /** @param {Line} line */
  const isItem = (line) => line.text === '-' || line.text.startsWith('- ');
  if (isItem(lines[0])) {
    return lines.map((line) => {
      if (line.indent !== indent || !isItem(line)) {
        throw new ProductEnvError(`${where}: a list holds scalars only, at one indent (${line.text})`);
      }
      return scalar(line.text.slice(1), where);
    });
  }
  /** @type {YamlMap} */
  const map = {};
  for (let i = 0; i < lines.length; ) {
    const line = lines[i];
    if (line.indent !== indent) throw new ProductEnvError(`${where}: unexpected indent at ${line.text}`);
    const match = /^([A-Za-z_][\w-]*)\s*:(?:\s+(.*))?$/.exec(line.text);
    if (!match) throw new ProductEnvError(`${where}: ${line.text} is not a key: value line`);
    const [, key, rest = ''] = match;
    /** @type {Line[]} */
    const children = [];
    for (i += 1; i < lines.length && lines[i].indent > indent; i++) children.push(lines[i]);
    map[key] = value(rest, children, `${where}.${key}`);
  }
  return map;
}

/**
 * @param {string} rest what follows the key's colon
 * @param {Line[]} children
 * @param {string} where
 * @returns {YamlValue}
 */
function value(rest, children, where) {
  const text = rest.trim();
  // Kept as text only for a key this script checks and never prints.
  if (/^[|>][-+1-9]*$/.test(text)) return { blockText: children.map((line) => line.text).join('\n') };
  if (text && children.length) throw new ProductEnvError(`${where} has both a value and lines under it`);
  if (text.startsWith('[')) return flowList(text, where);
  if (text === '{}') return {};
  if (text) return scalar(text, where);
  return block(children, where);
}

/**
 * The `product` and `packs` keys of a YAML document; other keys are not read.
 * @param {string} yaml
 * @param {string} file
 * @returns {YamlMap}
 */
export function readKeys(yaml, file) {
  const lines = yaml.split(/\r?\n/).map((raw) => uncomment(raw).replace(/\s+$/, ''));
  /** @type {YamlMap} */
  const found = {};
  for (let i = 0; i < lines.length; i++) {
    const match = /^([^\s#-][^:]*):(?:\s+(.*))?$/.exec(lines[i]);
    if (!match || !READ.has(match[1])) continue;
    /** @type {Line[]} */
    const children = [];
    // A list may sit at the key's own indent, as YAML allows for a mapping's value.
    for (let j = i + 1; j < lines.length && (lines[j] === '' || /^(\s|-(\s|$))/.test(lines[j])); j++) {
      const indent = lines[j].length - lines[j].trimStart().length;
      if (lines[j].slice(0, indent).includes('\t')) throw new ProductEnvError(`${file}: ${match[1]} is indented with a tab`);
      if (lines[j].trim()) children.push({ indent, text: lines[j].trim() });
    }
    // A key given twice takes its last value, as the server's parser does.
    found[match[1]] = value(match[2] ?? '', children, `${file}: ${match[1]}`);
  }
  return found;
}

/**
 * @param {YamlValue | undefined} val
 * @returns {val is YamlMap}
 */
function isMap(val) {
  return val !== null && typeof val === 'object' && !Array.isArray(val) && !('notString' in val) && !('blockText' in val);
}

/**
 * @param {YamlValue | undefined} val
 * @returns {val is BlockText}
 */
function isBlockText(val) {
  return val !== null && typeof val === 'object' && !Array.isArray(val) && 'blockText' in val;
}

/**
 * An overlay over a base, as load_yaml_config merges one.
 * @param {YamlValue | undefined} base
 * @param {YamlValue} overlay
 * @returns {YamlValue}
 */
function merge(base, overlay) {
  if (!isMap(overlay)) return overlay;
  /** @type {YamlMap} */
  const merged = isMap(base) ? { ...base } : {};
  for (const [key, val] of Object.entries(overlay)) {
    if (val !== null) merged[key] = merge(merged[key], val);
  }
  return merged;
}

/**
 * `${VAR}` anywhere and a whole `$VAR`, from the environment, left as written when unset.
 * @param {string} text
 * @param {NodeJS.ProcessEnv} env
 */
function substitute(text, env) {
  const result = text.replace(/\$\{([^}]+)\}/g, (whole, name) => env[name] ?? whole);
  if (result.startsWith('$') && !result.startsWith('${')) {
    const name = result.slice(1);
    if (/^[A-Za-z_]\w*$/.test(name)) return env[name] ?? name;
  }
  return result;
}

/**
 * @param {YamlValue | undefined} val
 * @param {string} where
 * @param {NodeJS.ProcessEnv} env
 */
function text(val, where, env) {
  if (isBlockText(val)) {
    throw new ProductEnvError(`config.yaml's ${where} is a folded or literal block, which this script does not print: write it on one line`);
  }
  const filled = typeof val === 'string' ? substitute(val, env) : val;
  if (typeof filled !== 'string' || !filled.trim()) {
    const shown = filled && typeof filled === 'object' && 'notString' in filled ? filled.notString : JSON.stringify(filled);
    throw new ProductEnvError(`config.yaml's ${where} is a non-empty string, not ${shown}`);
  }
  return filled;
}

/**
 * @param {YamlValue | undefined} val
 * @param {string[]} keys
 * @param {string} where
 * @returns {YamlMap}
 */
function mapping(val, keys, where) {
  if (val === null || val === undefined) return {};
  if (!isMap(val)) throw new ProductEnvError(`config.yaml's ${where} is a mapping`);
  const extra = Object.keys(val).find((key) => !keys.includes(key));
  if (extra) throw new ProductEnvError(`config.yaml's ${where} has no key '${extra}'; it takes ${keys.join(', ')}`);
  return val;
}

/**
 * A link of the product's: a URL as the server takes one, or null for no such page.
 * @param {YamlValue | undefined} val
 * @param {string} where
 * @param {NodeJS.ProcessEnv} env
 */
function link(val, where, env) {
  if (val === null) return null;
  const url = text(val, where, env);
  if (!/^https?:\/\//.test(url)) throw new ProductEnvError(`config.yaml's ${where} is an http or https URL or null, not ${url}`);
  return url;
}

/**
 * The pack roots a build reads: src/packs, then each `pack_roots` folder that
 * also sits under web/ (the server's `examples/packs` is the app's
 * `web/examples/packs`), each once.
 * @param {YamlValue | undefined} val
 * @param {NodeJS.ProcessEnv} env
 * @param {string} webDir
 */
function packRootsOf(val, env, webDir) {
  const named = val ?? [];
  if (!Array.isArray(named) || !named.every((root) => typeof root === 'string' && root.trim())) {
    throw new ProductEnvError(`config.yaml's pack_roots is a list of folders, not ${JSON.stringify(named)}`);
  }
  const roots = [DEFAULT_ROOT];
  for (const root of named) {
    const relative = path.posix.normalize(substitute(/** @type {string} */ (root).trim(), env)).replace(/\/+$/, '');
    const folder = path.resolve(webDir, relative);
    const inside = !path.relative(webDir, folder).startsWith('..') && !path.isAbsolute(relative);
    if (inside && !roots.includes(relative) && fs.existsSync(folder) && fs.statSync(folder).isDirectory()) roots.push(relative);
  }
  return roots;
}

/**
 * The product and packs a merged config names, with the server's defaults and checks.
 * @param {YamlMap} config
 * @param {NodeJS.ProcessEnv} [env]
 * @param {string} [webDir] the folder pack roots are looked for under
 * @returns {Product}
 */
export function productOf(config, env = process.env, webDir = WEB) {
  const product = mapping(config.product, PRODUCT_KEYS, 'product');
  const name = 'name' in product ? text(product.name, 'product.name', env) : DEFAULTS.name;
  const refused = NAME_REFUSED.exec(name);
  if (refused) throw new ProductEnvError(`config.yaml's product.name may not hold ${JSON.stringify(refused[0])}`);
  const another = name !== DEFAULTS.name;
  if ('identity' in product) {
    const identity = product.identity;
    if (isBlockText(identity)) {
      if (!identity.blockText.trim()) throw new ProductEnvError("config.yaml's product.identity is a non-empty string");
    } else {
      text(identity, 'product.identity', env);
    }
  } else if (another) {
    throw new ProductEnvError(
      `config.yaml's product.identity is required with a name other than ${DEFAULTS.name}, or the agent introduces itself as ${DEFAULTS.name}`,
    );
  }
  /** @type {string | null} */
  let opening = null;
  if ('opening' in product && product.opening !== null) {
    opening = text(product.opening, 'product.opening', env);
    if (!opening.startsWith('/') || opening.startsWith('//')) {
      throw new ProductEnvError(`config.yaml's product.opening is a path starting with one /, not ${opening}`);
    }
  }
  // `links:` set null is a product with neither page.
  const noLinks = 'links' in product && product.links === null;
  const links = mapping(product.links, LINK_KEYS, 'product.links');
  /** @param {'docs' | 'download'} key */
  const page = (key) => {
    if (noLinks) return null;
    // LangAlpha's page stands for one left out only while the product is LangAlpha.
    if (!(key in links)) return another ? null : DEFAULTS[key];
    return link(links[key], `product.links.${key}`, env);
  };
  const packs = 'packs' in config ? config.packs : DEFAULTS.packs;
  if (!Array.isArray(packs) || !packs.every((pack) => typeof pack === 'string')) {
    throw new ProductEnvError(`config.yaml's packs is a list of pack names, not ${JSON.stringify(packs)}`);
  }
  return {
    name,
    docs: page('docs'),
    download: page('download'),
    opening,
    packs: packs.map((pack) => substitute(/** @type {string} */ (pack), env)),
    packRoots: packRootsOf(config.pack_roots, env, webDir),
  };
}

/**
 * A value as a dotenv file and a shell assignment both read it.
 * @param {string} val
 * @param {string} key
 */
function envValue(val, key) {
  if (/^[\w.,:/@%+-]*$/.test(val)) return val;
  if (/["\\$`\n]/.test(val)) throw new ProductEnvError(`${key} cannot carry ${JSON.stringify(val)}`);
  return `"${val}"`;
}

/**
 * The VITE_ lines for a config file and an optional overlay.
 * @param {string} configText
 * @param {string} [overlayText]
 * @param {NodeJS.ProcessEnv} [env]
 * @param {string} [webDir] the folder pack roots are looked for under
 */
export function productEnv(configText, overlayText, env = process.env, webDir = WEB) {
  let config = readKeys(configText, 'config');
  if (overlayText !== undefined) config = /** @type {YamlMap} */ (merge(config, readKeys(overlayText, 'overlay')));
  const product = productOf(config, env, webDir);
  return [
    `VITE_BRAND_NAME=${envValue(product.name, 'VITE_BRAND_NAME')}`,
    // Empty for a page the product does not have.
    `VITE_DOCS_URL=${envValue(product.docs ?? '', 'VITE_DOCS_URL')}`,
    `VITE_DOWNLOAD_URL=${envValue(product.download ?? '', 'VITE_DOWNLOAD_URL')}`,
    `VITE_PACKS=${envValue(product.packs.join(','), 'VITE_PACKS')}`,
    `VITE_PACK_ROOTS=${envValue(product.packRoots.join(','), 'VITE_PACK_ROOTS')}`,
    // Empty when the product names none, which leaves the opening page to the packs.
    `VITE_OPENING=${envValue(product.opening ?? '', 'VITE_OPENING')}`,
  ];
}

// Node names a module by its real path, so one run through a symlink (macOS's
// /tmp) is compared by that, or it would print nothing and still exit 0.
if (process.argv[1] && import.meta.url === pathToFileURL(fs.realpathSync(process.argv[1])).href) {
  const [configPath, overlayPath] = process.argv.slice(2);
  if (!configPath) {
    console.error('usage: node scripts/product-env.mjs <config.yaml> [overlay.yaml]');
    process.exit(2);
  }
  try {
    const overlay = overlayPath === undefined ? undefined : fs.readFileSync(overlayPath, 'utf8');
    console.log(productEnv(fs.readFileSync(configPath, 'utf8'), overlay).join('\n'));
  } catch (error) {
    if (!(error instanceof ProductEnvError)) throw error;
    console.error(`product-env: ${error.message}`);
    process.exit(1);
  }
}
