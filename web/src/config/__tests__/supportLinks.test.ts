import { afterEach, describe, expect, it, vi } from 'vitest';

/**
 * The product's docs site and download page: LangAlpha's where the build sets
 * no variable, and none where it sets one empty, which is how
 * `scripts/product-env.mjs` writes a product without that page.
 */

async function links(docs: string | undefined, download: string | undefined) {
  vi.stubEnv('VITE_DOCS_URL', docs);
  vi.stubEnv('VITE_DOWNLOAD_URL', download);
  vi.resetModules();
  return import('@/config/supportLinks');
}

afterEach(() => {
  vi.unstubAllEnvs();
  vi.resetModules();
});

describe("the product's pages", () => {
  it("are LangAlpha's where the build sets none", async () => {
    const { DOCS_URL, DESKTOP_DOWNLOAD_URL, HOSTED_OR_SELF_HOSTED_URL } = await links(undefined, undefined);
    expect(DOCS_URL).toBe('https://docs.langalpha.ai');
    expect(DESKTOP_DOWNLOAD_URL).toBe('https://langalpha.ai/download');
    expect(HOSTED_OR_SELF_HOSTED_URL).toBe('https://docs.langalpha.ai/get-started/hosted-or-self-hosted/');
  });

  it('are the build\'s where it sets them', async () => {
    const { DOCS_URL, DESKTOP_DOWNLOAD_URL } = await links('https://example.com/docs', 'https://example.com/get');
    expect(DOCS_URL).toBe('https://example.com/docs');
    expect(DESKTOP_DOWNLOAD_URL).toBe('https://example.com/get');
  });

  it('are none where the build sets them empty', async () => {
    const { DOCS_URL, DESKTOP_DOWNLOAD_URL, HOSTED_OR_SELF_HOSTED_URL } = await links('', '');
    expect(DOCS_URL).toBeNull();
    expect(DESKTOP_DOWNLOAD_URL).toBeNull();
    expect(HOSTED_OR_SELF_HOSTED_URL).toBeNull();
  });

  it('leave out the links that would lead to them', async () => {
    await links('', '');
    const { CLAUDE_CODE_DOCS } = await import('@/lib/claudeCode');
    const { GETTING_STARTED_TASKS } = await import('@/pages/Onboarding/registry/gettingStarted');
    expect(CLAUDE_CODE_DOCS).toBeNull();
    expect(GETTING_STARTED_TASKS.map((task) => task.id)).not.toContain('desktopApp');
  });
});
