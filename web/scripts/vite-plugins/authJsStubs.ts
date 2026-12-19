// Leaves the parts of the auth client the app never calls out of the build.
//
// GoTrueClient's constructor builds an admin client and a WebAuthn client, and
// its methods import the WebAuthn and Sign in with Ethereum helpers, so none of
// it can be tree-shaken: class members are kept whole. This loads a stub from
// ./authJsStubs/ in place of each of those modules, and gives @supabase/ssr a
// stub of `cookie`, whose parse and serialize its cookie storage calls only
// when lib/supabase.ts passes no getAll/setAll (it always passes both). The
// admin stub keeps signOut, which GoTrueClient.signOut calls; every other stub
// export throws if reached. `SupabaseAuth` (lib/supabase.ts) types the rest
// away.
//
// An auth-js upgrade that moves these files or changes what the client
// imports from them fails the build rather than shipping a client that breaks
// when it reaches a stub: each stubbed file must exist, every name an importer
// takes from it must be a stub export, every stub export a real one, and
// signOut must still read as the stub's copy. Build-only: the dev server and
// the unit suite run the real modules.

import fs from 'node:fs';
import { createRequire } from 'node:module';
import path from 'node:path';
import { normalizePath, parseSync, type Plugin } from 'vite';

const STUBS = path.join(import.meta.dirname, 'authJsStubs');

/** auth-js files, relative to its ESM folder, and the stub loaded for each. */
const AUTH_STUBS = [
  { file: 'GoTrueAdminApi.js', stub: 'GoTrueAdminApi.js' },
  { file: 'lib/webauthn.js', stub: 'webauthn.js' },
  { file: 'lib/web3/ethereum.js', stub: 'ethereum.js' },
] as const;

const COOKIE_ID = '\0la-auth-stub:cookie';
const COOKIE_STUB = path.join(STUBS, 'cookie.js');

// The ESTree subset read here.
interface Node {
  type: string;
  start: number;
  end: number;
  [key: string]: unknown;
}

function program(file: string, code = fs.readFileSync(file, 'utf8')): Node[] {
  const { program, errors } = parseSync(file, code);
  if (errors.length) throw new Error(`[auth-js stubs] cannot parse ${file}: ${errors[0].message}`);
  return program.body as unknown as Node[];
}

const nameOf = (n: unknown) => {
  const node = n as { name?: string; value?: string };
  return node.name ?? node.value!;
};

/** The names a module exports. */
export function exportNames(body: Node[]): Set<string> {
  const names = new Set<string>();
  for (const node of body) {
    if (node.type === 'ExportDefaultDeclaration') names.add('default');
    if (node.type === 'ExportAllDeclaration') names.add('*');
    if (node.type !== 'ExportNamedDeclaration') continue;
    const decl = node.declaration as Node | null;
    if (decl?.type === 'VariableDeclaration') {
      for (const d of decl.declarations as Node[]) names.add(nameOf(d.id));
    } else if (decl) {
      names.add(nameOf(decl.id));
    }
    for (const s of (node.specifiers as Node[]) ?? []) names.add(nameOf(s.exported));
  }
  return names;
}

function walk(node: unknown, visit: (node: Node, parent: Node | null) => void, parent: Node | null = null): void {
  if (Array.isArray(node)) {
    for (const child of node) walk(child, visit, parent);
    return;
  }
  if (!node || typeof node !== 'object' || typeof (node as Node).type !== 'string') return;
  visit(node as Node, parent);
  for (const [key, value] of Object.entries(node)) {
    if (key !== 'type' && value && typeof value === 'object') walk(value, visit, node as Node);
  }
}

/** What a namespace import is read for: `ns.name`, and nothing else done with it. */
function namespaceReads(body: Node[], local: string, where: string): string[] {
  const reads: string[] = [];
  walk(body, (node, parent) => {
    if (node.type !== 'Identifier' || node.name !== local) return;
    if (parent?.type === 'ImportNamespaceSpecifier') return;
    if (parent?.type === 'MemberExpression' && parent.property === node && !parent.computed) return;
    if (parent?.type === 'MemberExpression' && parent.object === node && !parent.computed) {
      reads.push(nameOf(parent.property));
      return;
    }
    throw new Error(`[auth-js stubs] ${where} uses \`${local}\` other than as \`${local}.name\`, so what it needs from the stub cannot be checked`);
  });
  return reads;
}

/**
 * The names a module takes from each target, keyed by what `target` makes of
 * the specifier (null for one that is not stubbed).
 */
export function importedNames(body: Node[], where: string, target: (specifier: string) => string | null): Map<string, Set<string>> {
  const taken = new Map<string, Set<string>>();
  const add = (key: string, names: string[]) => {
    const set = taken.get(key) ?? new Set<string>();
    for (const n of names) set.add(n);
    taken.set(key, set);
  };
  for (const node of body) {
    const source = node.source as { value: string } | null | undefined;
    if (!source) continue;
    const key = target(source.value);
    if (!key) continue;
    if (node.type === 'ExportAllDeclaration') {
      throw new Error(`[auth-js stubs] ${where} re-exports all of ${source.value}, which a stub cannot be checked against`);
    }
    for (const s of (node.specifiers as Node[]) ?? []) {
      if (s.type === 'ImportSpecifier') add(key, [nameOf(s.imported)]);
      else if (s.type === 'ImportDefaultSpecifier') add(key, ['default']);
      else if (s.type === 'ImportNamespaceSpecifier') add(key, namespaceReads(body, nameOf(s.local), where));
      else if (s.type === 'ExportSpecifier') add(key, [nameOf(s.local)]);
    }
    if (!taken.has(key)) add(key, []);
  }
  return taken;
}

/**
 * A class method's or constructor's source text, by name, with LF line ends:
 * a checkout with core.autocrlf gives the stub CRLF and the package keeps LF.
 */
function methodText(body: Node[], code: string, name: string): string | null {
  let text: string | null = null;
  walk(body, (node) => {
    if (node.type === 'MethodDefinition' && nameOf(node.key) === name) text = code.slice(node.start, node.end).replace(/\r\n/g, '\n');
  });
  return text;
}

interface Located {
  version: string;
  /**
   * auth-js's ESM folder. These paths, and the keys of `authStubs`, use `/`
   * on every platform, as Vite's module ids do.
   */
  authDir: string;
  /** @supabase/ssr's ESM folder. */
  ssrDir: string;
  /** Each stubbed auth-js file's real path, to its stub. */
  authStubs: Map<string, string>;
}

/** Finds the installed packages from `root` (web/), the way the app's imports do. */
export function locate(root: string): Located {
  const fromWeb = createRequire(path.join(root, 'package.json'));
  // supabase-js depends on auth-js; the app reaches it only through supabase-js.
  const supabaseJs = fs.realpathSync(path.join(root, 'node_modules/@supabase/supabase-js/package.json'));
  const authPkg = createRequire(supabaseJs).resolve('@supabase/auth-js/package.json');
  const auth = JSON.parse(fs.readFileSync(authPkg, 'utf8')) as { version: string; module: string };
  const authDir = path.join(path.dirname(authPkg), path.dirname(auth.module));
  const ssrPkg = fromWeb.resolve('@supabase/ssr/package.json');
  const ssr = JSON.parse(fs.readFileSync(ssrPkg, 'utf8')) as { module: string };
  const ssrDir = path.join(path.dirname(ssrPkg), path.dirname(ssr.module));
  const authStubs = new Map<string, string>();
  for (const { file, stub } of AUTH_STUBS) {
    const real = path.join(authDir, file);
    if (!fs.existsSync(real)) {
      throw new Error(`[auth-js stubs] @supabase/auth-js ${auth.version} has no ${file}; the client's imports moved, so re-point AUTH_STUBS in scripts/vite-plugins/authJsStubs.ts`);
    }
    authStubs.set(normalizePath(fs.realpathSync(real)), path.join(STUBS, stub));
  }
  return { version: auth.version, authDir: normalizePath(fs.realpathSync(authDir)), ssrDir: normalizePath(fs.realpathSync(ssrDir)), authStubs };
}

/** Each stub exports only what the module it replaces exports, and signOut is the real one. */
export function checkStubs({ version, authStubs, ssrDir }: Located): void {
  for (const [real, stub] of authStubs) {
    const realExports = exportNames(program(real));
    const extra = [...exportNames(program(stub))].filter((n) => !realExports.has(n));
    if (extra.length) {
      throw new Error(`[auth-js stubs] ${path.basename(stub)} exports ${extra.join(', ')}, which auth-js ${version}'s ${real} no longer does`);
    }
  }
  const [adminReal, adminStub] = [...authStubs].find(([real]) => real.endsWith('/GoTrueAdminApi.js'))!;
  const realCode = fs.readFileSync(adminReal, 'utf8');
  const stubCode = fs.readFileSync(adminStub, 'utf8');
  if (methodText(program(adminReal, realCode), realCode, 'signOut') !== methodText(program(adminStub, stubCode), stubCode, 'signOut')) {
    throw new Error(`[auth-js stubs] GoTrueAdminApi.signOut changed in auth-js ${version}; copy it into authJsStubs/GoTrueAdminApi.js`);
  }
  const realCtor = methodText(program(adminReal, realCode), realCode, 'constructor') ?? '';
  const stubCtor = methodText(program(adminStub, stubCode), stubCode, 'constructor') ?? '';
  const stubLines = stubCtor.split('\n').slice(0, -1).map((l) => l.trim());
  const missing = stubLines.filter((l) => !realCtor.includes(l));
  if (missing.length) {
    throw new Error(`[auth-js stubs] GoTrueAdminApi's constructor changed in auth-js ${version} (${missing[0]}); copy it into authJsStubs/GoTrueAdminApi.js`);
  }
  const cookie = createRequire(path.join(ssrDir, 'index.js'))('cookie') as Record<string, unknown>;
  const absent = [...exportNames(program(COOKIE_STUB))].filter((n) => typeof cookie[n] !== 'function');
  if (absent.length) throw new Error(`[auth-js stubs] cookie no longer exports ${absent.join(', ')}`);
}

const inside = (dir: string, id: string) => normalizePath(id).startsWith(`${dir}/`);

export function authJsStubs(root: string): Plugin {
  let found: Located;
  const loaded = new Set<string>();
  let authInGraph = false;
  let ssrInGraph = false;
  const stubExports = new Map<string, Set<string>>();
  return {
    name: 'la-auth-js-stubs',
    apply: 'build',
    enforce: 'pre',
    buildStart() {
      found = locate(root);
      checkStubs(found);
      for (const stub of [...found.authStubs.values(), COOKIE_STUB]) stubExports.set(stub, exportNames(program(stub)));
      loaded.clear();
      authInGraph = ssrInGraph = false;
    },
    resolveId: {
      filter: { id: /^cookie$/ },
      handler(source, importer) {
        if (importer && inside(found.ssrDir, importer)) return COOKIE_ID;
        return null;
      },
    },
    load(id) {
      if (id === COOKIE_ID) {
        loaded.add(COOKIE_STUB);
        return fs.readFileSync(COOKIE_STUB, 'utf8');
      }
      const stub = found.authStubs.get(normalizePath(id));
      if (!stub) return null;
      loaded.add(stub);
      return fs.readFileSync(stub, 'utf8');
    },
    // What each auth-js and ssr module in the graph takes from a stubbed one.
    transform: {
      filter: { id: /[\\/]@supabase[\\/](auth-js|ssr)[\\/]/ },
      handler(code, id) {
        const inAuth = inside(found.authDir, id);
        const inSsr = inside(found.ssrDir, id);
        if (!inAuth && !inSsr) return null;
        authInGraph ||= inAuth;
        ssrInGraph ||= inSsr;
        if (found.authStubs.has(normalizePath(id))) return null;
        const target = (specifier: string): string | null => {
          if (inSsr && specifier === 'cookie') return COOKIE_STUB;
          if (!inAuth || !specifier.startsWith('.')) return null;
          const resolved = normalizePath(path.resolve(path.dirname(id), specifier));
          return found.authStubs.get(resolved.endsWith('.js') ? resolved : `${resolved}.js`) ?? null;
        };
        for (const [stub, names] of importedNames(program(id, code), id, target)) {
          const exported = stubExports.get(stub)!;
          const lacking = [...names].filter((n) => !exported.has(n));
          if (lacking.length) {
            this.error(`[auth-js stubs] ${path.relative(root, id)} takes ${lacking.join(', ')} from the module ${path.basename(stub)} stands in for, and the stub has no such export (auth-js ${found.version})`);
          }
        }
        return null;
      },
    },
    buildEnd(error) {
      if (error) return;
      const unused = [
        ...(authInGraph ? [...found.authStubs.values()] : []),
        ...(ssrInGraph ? [COOKIE_STUB] : []),
      ].filter((stub) => !loaded.has(stub));
      if (unused.length) {
        this.error(`[auth-js stubs] ${unused.map((s) => path.basename(s)).join(', ')} never replaced anything: the client no longer imports what it stands in for (auth-js ${found.version}), so drop or re-point it`);
      }
    },
  };
}
