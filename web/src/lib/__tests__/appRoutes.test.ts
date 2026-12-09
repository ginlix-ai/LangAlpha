import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ShellPart } from '@/packs/slots/shell';

/**
 * The opening page when the product names one (`VITE_OPENING`): it decides
 * over the packs' claims, it must be a page the build routes, and where the
 * server does not run its pack the app opens on the chat.
 */

const page = () => Promise.resolve({ default: () => null });

/** A pack routing one section of its own, optionally naming its page as the opening. */
const pack = (section: string, opens = true): ShellPart => ({
  routes: [{ section, paths: [`/${section}`], load: page }],
  ...(opens ? { opening: `/${section}` } : {}),
});

async function routes(opening: string | undefined, ...parts: [string, ShellPart][]) {
  vi.resetModules();
  if (opening !== undefined) vi.stubEnv('VITE_OPENING', opening);
  vi.doMock('virtual:packs/shell', () => ({
    default: parts.map(([name, part]) => ({ pack: name, part })),
    usePackGates: () => ({}),
  }));
  return import('@/lib/appRoutes');
}

const offering = (...names: string[]) => ({ has: (name: string) => names.includes(name) });

afterEach(() => {
  vi.unstubAllEnvs();
  vi.doUnmock('virtual:packs/shell');
  vi.resetModules();
});

describe('the opening page the product names', () => {
  it('settles two packs that each claim one', async () => {
    const { OPENING_PATH, OPENING_SECTION, openingPathFor } = await routes('/q', ['p', pack('p')], ['q', pack('q')]);
    expect(OPENING_PATH).toBe('/q');
    expect(OPENING_SECTION).toBe('q');
    expect(openingPathFor(offering('p', 'q'))).toBe('/q');
  });

  it("wins over a pack's claim with a base page", async () => {
    const { OPENING_PATH, openingPathFor } = await routes('/automations', ['p', pack('p')]);
    expect(OPENING_PATH).toBe('/automations');
    // A base page belongs to no pack, so it opens whatever the server runs.
    expect(openingPathFor(offering())).toBe('/automations');
  });

  it("opens on the chat where the server does not run the page's pack", async () => {
    const { OPENING_PATH, openingPathFor } = await routes('/q', ['p', pack('p')], ['q', pack('q', false)]);
    expect(OPENING_PATH).toBe('/q');
    expect(openingPathFor(offering('p'))).toBe('/chat');
    expect(openingPathFor(offering('q'))).toBe('/q');
  });

  it('fails the routes on a page the build does not route, naming it', async () => {
    await expect(routes('/nowhere', ['p', pack('p')])).rejects.toThrow(
      'opening page: the product opens on "/nowhere" (VITE_OPENING), which no route of this build takes',
    );
    // A pack the build does not carry has no routes in it either.
    await expect(routes('/q', ['p', pack('p')])).rejects.toThrow('the product opens on "/q"');
  });

  it('leaves the packs to decide when unset or empty', async () => {
    expect((await routes(undefined, ['p', pack('p')])).OPENING_PATH).toBe('/p');
    expect((await routes('', ['p', pack('p')])).OPENING_PATH).toBe('/p');
    expect((await routes('', ['p', pack('p', false)])).OPENING_PATH).toBe('/chat');
  });

  it('without one, refuses two claims and says the product picks', async () => {
    await expect(routes(undefined, ['p', pack('p')], ['q', pack('q')])).rejects.toThrow(
      "opening page: claimed by p and q; the product's opening (product.opening in config.yaml, VITE_OPENING in the build) picks one",
    );
  });
});
