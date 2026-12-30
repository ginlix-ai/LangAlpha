/**
 * The build swaps parts of auth-js and @supabase/ssr for stubs
 * (scripts/vite-plugins/authJsStubs.ts), and the unit suite never sees them:
 * it runs the real modules. So this bundles the auth client through that
 * plugin, as the build does, and drives it beside the real one against the
 * same fake GoTrue. Every request, cookie write, auth event and result has to
 * match, signOut's request included, and the parts the app never calls throw
 * a message that names the build.
 */
import { execFileSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { createStorageFromOptions } from '@supabase/ssr/dist/module/cookies.js';
import { AuthClient } from '@supabase/supabase-js';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import type { SupabaseAuth } from '../supabase';

interface Lib {
  AuthClient: typeof AuthClient;
  createStorageFromOptions: typeof createStorageFromOptions;
}
type Auth = InstanceType<typeof AuthClient>;

const real: Lib = { AuthClient, createStorageFromOptions };
let stubbed: Lib;
let outDir: string;

// Bundled in a child process: Vite's build needs a plain Node, not a test
// environment. The entry is what lib/supabase.ts imports.
const BUILD = `
import { build } from 'vite';
import { authJsStubs } from './scripts/vite-plugins/authJsStubs.ts';
const ENTRY = '\\0la-auth-entry';
const out = await build({
  configFile: false, root: process.cwd(), logLevel: 'silent', mode: 'production',
  plugins: [
    { name: 'entry', enforce: 'pre', resolveId: (id) => (id === 'la-auth-entry' ? ENTRY : null),
      load: (id) => (id === ENTRY ? "export { AuthClient } from '@supabase/supabase-js'; export { createStorageFromOptions } from '@supabase/ssr/dist/module/cookies.js';" : null) },
    authJsStubs(process.cwd()),
  ],
  build: { write: false, minify: false, modulePreload: false,
    rolldownOptions: { input: 'la-auth-entry', preserveEntrySignatures: 'strict', output: { format: 'es' } } },
});
process.stdout.write((Array.isArray(out) ? out : [out]).flatMap((o) => o.output)[0].code);
`;

beforeAll(async () => {
  const code = execFileSync(process.execPath, ['--input-type=module', '-e', BUILD], {
    cwd: resolve(__dirname, '../../..'),
    encoding: 'utf8',
    maxBuffer: 16 * 1024 * 1024,
  });
  // Proof the bundle is the stubbed one, not the real modules under a new name.
  expect(code).toContain('is left out of this build');
  expect(code).not.toContain('listUsers');
  // Under the project, where the test runner will load a module from.
  const cache = resolve(__dirname, '../../../node_modules/.cache');
  mkdirSync(cache, { recursive: true });
  outDir = mkdtempSync(join(cache, 'la-auth-stubs-'));
  const file = join(outDir, 'auth.mjs');
  writeFileSync(file, code);
  stubbed = (await import(/* @vite-ignore */ file)) as Lib;
}, 60_000);

afterAll(() => {
  if (outDir) rmSync(outDir, { recursive: true, force: true });
});

// ---------------------------------------------------------------------------
// One recorded run: what reached the network, the cookie jar and subscribers.

const URL_BASE = 'https://project.supabase.co/auth/v1';
const KEY = 'sb_publishable_test';
const COOKIE = 'langalpha-auth';
const NOW = new Date('2026-06-01T12:00:00Z');

interface Log {
  requests: { method: string; url: string; headers: [string, string][]; body: string }[];
  writes: unknown[];
  events: string[];
  /** Events told to the person's other tabs. */
  posts: string[];
  results: unknown[];
}

function jwt(tag: string, issued: number) {
  const enc = (o: object) => btoa(JSON.stringify(o)).replace(/=+$/, '');
  return `${enc({ alg: 'HS256', typ: 'JWT' })}.${enc({ sub: 'user-1', role: 'authenticated', iat: issued, exp: issued + 3600, tag })}.sig`;
}

function fakeGoTrue(log: Log, logout: () => Response) {
  return async (input: RequestInfo | URL, init?: RequestInit): Promise<Response> => {
    const req = new Request(input, init);
    const body = req.method === 'GET' ? '' : await req.text();
    log.requests.push({ method: req.method, url: req.url, headers: [...req.headers.entries()].sort(([a], [b]) => a.localeCompare(b)), body });
    const url = new URL(req.url);
    const json = (payload: unknown, status = 200) =>
      new Response(JSON.stringify(payload), { status, headers: { 'Content-Type': 'application/json' } });
    const user = { id: 'user-1', aud: 'authenticated', role: 'authenticated', email: 'someone@example.com', app_metadata: { provider: 'email' }, user_metadata: {}, created_at: '2026-01-01T00:00:00Z' };
    if (url.pathname === '/auth/v1/token') {
      const issued = Math.floor(Date.now() / 1000);
      const tag = url.searchParams.get('grant_type')!;
      return json({ access_token: jwt(tag, issued), refresh_token: `refresh-${tag}-${issued}`, token_type: 'bearer', expires_in: 3600, expires_at: issued + 3600, user });
    }
    if (url.pathname === '/auth/v1/logout') return logout();
    if (url.pathname === '/auth/v1/user') return json(user);
    return json({}, 404);
  };
}

interface Jar { cookies: Map<string, string> }

function client(lib: Lib, jar: Jar, log: Log, logout: () => Response): Auth {
  const { storage } = lib.createStorageFromOptions(
    {
      cookieEncoding: 'base64url',
      cookieOptions: { name: COOKIE, path: '/', sameSite: 'lax', secure: false },
      cookies: {
        getAll: () => [...jar.cookies].map(([name, value]) => ({ name, value })),
        setAll(cookiesToSet) {
          for (const { name, value, options } of cookiesToSet) {
            log.writes.push([name, value, options]);
            if (value && options.maxAge !== 0) jar.cookies.set(name, value);
            else jar.cookies.delete(name);
          }
        },
      },
    },
    false,
  );
  // The options lib/supabase.ts passes, but no timers or URL reading.
  const auth = new lib.AuthClient({
    url: URL_BASE,
    headers: { Authorization: `Bearer ${KEY}`, apikey: KEY, 'X-Client-Info': 'supabase-ssr/test createBrowserClient' },
    storageKey: COOKIE,
    flowType: 'pkce',
    autoRefreshToken: false,
    detectSessionInUrl: false,
    persistSession: true,
    storage,
    fetch: fakeGoTrue(log, logout),
  });
  auth.onAuthStateChange((event, session) => {
    log.events.push(`${event}:${session?.refresh_token ?? 'none'}`);
  });
  return auth;
}

const noContent = () => new Response(null, { status: 204 });

/** Runs `drive` on fresh clients of one build, returning everything it did. */
async function record(lib: Lib, drive: (open: () => Auth, log: Log) => Promise<void>, logout = noContent): Promise<Log> {
  const log: Log = { requests: [], writes: [], events: [], posts: [], results: [] };
  const jar: Jar = { cookies: new Map() };
  const opened: Auth[] = [];
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(NOW);
  const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
  // The clients of one run share a channel, and a message on it lands whenever
  // the thread is free, so how many sign-ins each heard about varied by run.
  // What a client posts is recorded; nothing is delivered.
  vi.stubGlobal('BroadcastChannel', class {
    addEventListener() {}
    close() {}
    postMessage(message: { event: string }) { log.posts.push(message.event); }
  });
  try {
    await drive(() => {
      const auth = client(lib, jar, log, logout);
      opened.push(auth);
      return auth;
    }, log);
    // Let the INITIAL_SESSION each subscription emits on its own tick land.
    await new Promise((r) => setTimeout(r, 0));
  } finally {
    for (const auth of opened) {
      await auth.stopAutoRefresh();
      (auth as unknown as { broadcastChannel?: { close(): void } | null }).broadcastChannel?.close();
    }
    warn.mockRestore();
    vi.unstubAllGlobals();
    vi.useRealTimers();
  }
  return log;
}

async function same(drive: (open: () => Auth, log: Log) => Promise<void>, logout = noContent): Promise<Log> {
  const want = await record(real, drive, logout);
  const got = await record(stubbed, drive, logout);
  expect(got).toEqual(want);
  return want;
}

const signIn = (auth: Auth) => auth.signInWithPassword({ email: 'someone@example.com', password: 'pw' });

// ---------------------------------------------------------------------------

describe('the stubbed client behaves as the real one', () => {
  it('signs in, restores the session in a new page and refreshes it once expired', async () => {
    const log = await same(async (open, log) => {
      log.results.push(await signIn(open()));
      const reloaded = open();
      log.results.push(await reloaded.getSession());
      log.results.push(await reloaded.getUser());
      vi.setSystemTime(NOW.getTime() + 2 * 3600_000);
      const later = open();
      log.results.push(await later.getSession());
      log.results.push(await later.refreshSession());
    });
    // The run did reach the paths it is meant to cover.
    expect(log.requests.map((r) => `${r.method} ${new URL(r.url).pathname}${new URL(r.url).search}`)).toEqual([
      'POST /auth/v1/token?grant_type=password',
      'GET /auth/v1/user',
      'POST /auth/v1/token?grant_type=refresh_token',
      'POST /auth/v1/token?grant_type=refresh_token',
    ]);
    expect(log.events).toContain('TOKEN_REFRESHED:refresh-refresh_token-1780322400');
    expect(log.posts).toContain('TOKEN_REFRESHED');
  });

  it.each([undefined, 'global', 'local', 'others'] as const)('signs out with scope %s', async (scope) => {
    const log = await same(async (open, log) => {
      const auth = open();
      await signIn(auth);
      log.results.push(await auth.signOut(scope ? { scope } : undefined));
      log.results.push(await auth.getSession());
    });
    const logout = log.requests.find((r) => r.url.includes('/logout'));
    expect(logout?.url).toBe(`${URL_BASE}/logout?scope=${scope ?? 'global'}`);
    expect(logout?.headers).toContainEqual(['authorization', expect.stringMatching(/^Bearer ey/)]);
  });

  it.each([401, 404, 500])('leaves no session here when the server answers %i, once asked for this device alone', async (status) => {
    const log = await same(
      async (open, log) => {
        const auth = open();
        await signIn(auth);
        const { error } = await auth.signOut();
        log.results.push(error);
        // As the app's logout does (contexts/AuthContext.tsx).
        if (error) await auth.signOut({ scope: 'local' });
        log.results.push(await auth.getSession());
      },
      () => new Response(JSON.stringify({ code: status, error_code: 'x', msg: 'no' }), { status, headers: { 'Content-Type': 'application/json' } }),
    );
    expect(log.results.at(-1)).toEqual({ data: { session: null }, error: null });
  });

  it('refuses an unknown sign-out scope the same way', async () => {
    const run = (lib: Lib) =>
      record(lib, async (open, log) => {
        const auth = open();
        await signIn(auth);
        log.results.push(await auth.signOut({ scope: 'nope' as 'local' }).catch((e: Error) => e.message));
      });
    expect(await run(stubbed)).toEqual(await run(real));
  });
});

describe("the build's check of the stubs", () => {
  // In a child, as the bundle above is: the plugin loads Vite's parser.
  const check = (edit: string) =>
    execFileSync(
      process.execPath,
      [
        '--input-type=module',
        '-e',
        `import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { checkStubs, locate } from './scripts/vite-plugins/authJsStubs.ts';
const found = locate(process.cwd());
const [real, stub] = [...found.authStubs].find(([r]) => r.endsWith('/GoTrueAdminApi.js'));
const copy = join(mkdtempSync(join(tmpdir(), 'la-auth-stub-')), 'GoTrueAdminApi.js');
writeFileSync(copy, (${edit})(readFileSync(stub, 'utf8')));
found.authStubs.set(real, copy);
try { checkStubs(found); process.stdout.write('ok'); } catch (e) { process.stdout.write(e.message); }`,
      ],
      { cwd: resolve(__dirname, '../../..'), encoding: 'utf8' },
    );

  it('reads a CRLF checkout of the stub as the same signOut', () => {
    // core.autocrlf on Windows rewrites the stub; the installed package keeps LF.
    expect(check(`(s) => s.replace(/\\r?\\n/g, '\\r\\n')`)).toBe('ok');
  });

  it('still fails on a signOut that differs', () => {
    expect(check(`(s) => s.replace('noResolveJson: true', 'noResolveJson: false')`)).toMatch(/signOut changed/);
  });
});

describe('what the app never calls', () => {
  const left = /is left out of this build/;

  it('throws, naming the build, rather than acting', async () => {
    await record(stubbed, async (open) => {
      const auth = open();
      await expect(auth.mfa.webauthn.enroll({ friendlyName: 'key' })).rejects.toThrow(left);
      await expect(auth.signInWithPasskey()).rejects.toThrow(left);
      await expect(
        auth.signInWithWeb3({ chain: 'ethereum', wallet: { request: async () => ['0x0000000000000000000000000000000000000001'] } as never, statement: 'x' }),
      ).rejects.toThrow(left);
      expect((auth.admin as unknown as Record<string, unknown>).listUsers).toBeUndefined();
    });
  });

  it('gives ssr no cookie parser to fall back on', async () => {
    // No getAll/setAll: the one branch that would parse document.cookie.
    const { storage } = stubbed.createStorageFromOptions({ cookieEncoding: 'base64url', cookieOptions: { name: COOKIE } }, false);
    await expect(storage.getItem(COOKIE)).rejects.toThrow(/cookie: parse is left out of this build/);
  });

  it('is typed away', () => {
    // Compile-time only: each line is a type error the typecheck holds.
    const unreachable = (s: SupabaseAuth) => [
      // @ts-expect-error the admin API is a stub in the build
      s.auth.admin,
      // @ts-expect-error MFA reaches the WebAuthn stubs for a WebAuthn factor
      s.auth.mfa,
      // @ts-expect-error passkeys are stubs in the build
      s.auth.signInWithPasskey,
      // @ts-expect-error passkeys are stubs in the build
      s.auth.registerPasskey,
      // @ts-expect-error Sign in with Ethereum is a stub in the build
      s.auth.signInWithWeb3,
    ];
    expect(unreachable).toBeTypeOf('function');
  });
});
