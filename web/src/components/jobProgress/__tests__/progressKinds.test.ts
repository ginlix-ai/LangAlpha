/**
 * A pack's progress kind is refused at load when the server would drop it:
 * its `<name>` takes only what the server's `_KIND` does, so a renderer for
 * any other could never draw.
 */
import { afterEach, describe, expect, it, vi } from 'vitest';

const parts = vi.hoisted(() => {
  const held: { kinds: Record<string, unknown> } = { kinds: {} };
  return held;
});
vi.mock('virtual:packs/chatProgress', () => ({ default: [{ pack: 'example', part: parts }] }));

afterEach(() => {
  vi.resetModules();
});

describe('progress kinds', () => {
  it("take a pack's kind the server keeps", async () => {
    parts.kinds = { 'example.fetch_pages': { Render: () => null } };
    const { progressKind } = await import('../progressKinds');
    expect(progressKind('example.fetch_pages')).toBeDefined();
  });

  it('refuse one the server drops', async () => {
    parts.kinds = { 'example.fetchPages': { Render: () => null } };
    await expect(import('../progressKinds')).rejects.toThrow('progress kinds: example declares "example.fetchPages", whose name does not match');
  });
});
