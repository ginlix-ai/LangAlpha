import { afterEach, describe, expect, it, vi } from 'vitest';
import type { OfferedPacks } from '@/packs/offered';
import { renderHookWithProviders } from '@/test/utils';
import example from '../slots/shell';

/**
 * The sample's shell part as a second pack beside finance: its nav item and
 * page follow whether the server runs it, its page is where the app opens
 * when it is the one pack that names one, and with finance, which names its
 * own, the product's page (`VITE_OPENING`) picks between them.
 */

const offered = vi.hoisted(() => ({ names: [] as string[] }));

/** Finance's part, as the suite's build lists it, then the sample's: a build carrying both. */
function withExample(parts: 'beside finance' | 'alone') {
  vi.doMock('virtual:packs/shell', async (importOriginal) => {
    const real = await importOriginal<typeof import('virtual:packs/shell')>();
    const entry = { pack: 'example', part: example };
    return {
      ...real,
      default: parts === 'alone' ? [entry] : [...real.default, entry],
      // What the plugin generates for a pack with no `useGates`: an entry with no answers.
      usePackGates: () => (parts === 'alone' ? { example: undefined } : { finance: { orders: true }, example: undefined }),
    };
  });
  vi.doMock('@/hooks/useServerPacks', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@/hooks/useServerPacks')>()),
    useServerPacks: (): OfferedPacks => ({ has: (pack: string) => offered.names.includes(pack) }),
  }));
}

afterEach(() => {
  vi.unstubAllEnvs();
  vi.resetModules();
  vi.doUnmock('virtual:packs/shell');
  vi.doUnmock('@/hooks/useServerPacks');
});

describe('the sample pack in the app shell', () => {
  it('draws its nav item only while the server runs it', async () => {
    vi.resetModules();
    withExample('beside finance');
    const { NAV_ITEMS } = await import('@/components/nav/navItems');
    expect(NAV_ITEMS.at(-1)).toMatchObject({ key: '/example', pack: 'example', labelKey: 'sidebar.example' });
    const { useNavItems } = await import('@/components/nav/useNavItems');
    const keys = (names: string[]) => {
      offered.names = names;
      return renderHookWithProviders(() => useNavItems()).result.current.map((item) => item.key);
    };
    expect(keys(['finance', 'example'])).toEqual(expect.arrayContaining(['/dashboard', '/example']));
    expect(keys(['finance'])).not.toContain('/example');
    const alone = keys(['example']);
    expect(alone).toContain('/example');
    expect(alone).not.toContain('/dashboard');
  });

  it('opens on its page when it is the only pack naming one, and on the chat where the server does not run it', async () => {
    vi.resetModules();
    withExample('alone');
    const { OPENING_PATH, appSectionOf, openingPathFor } = await import('@/lib/appRoutes');
    expect(OPENING_PATH).toBe('/example');
    expect(appSectionOf('/example')).toBe('example');
    expect(openingPathFor({ has: (pack) => pack === 'example' })).toBe('/example');
    expect(openingPathFor({ has: () => false })).toBe('/chat');
  });

  it('cannot share a build with finance while both name an opening page', async () => {
    vi.resetModules();
    withExample('beside finance');
    await expect(import('@/lib/appRoutes')).rejects.toThrow('opening page: claimed by finance and example');
  });

  it("shares a build with finance once the product names the opening page", async () => {
    for (const [opening, owner] of [['/dashboard', 'finance'], ['/example', 'example']] as const) {
      vi.resetModules();
      vi.stubEnv('VITE_OPENING', opening);
      withExample('beside finance');
      const { OPENING_PATH, openingPathFor } = await import('@/lib/appRoutes');
      expect(OPENING_PATH).toBe(opening);
      expect(openingPathFor({ has: () => true })).toBe(opening);
      expect(openingPathFor({ has: (pack) => pack !== owner })).toBe('/chat');
    }
  });
});
