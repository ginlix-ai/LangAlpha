import { afterEach, describe, expect, it, vi } from 'vitest';
import { readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { render } from '@testing-library/react';
import { lookup, resources } from '@/test/catalogs';

/**
 * Copy that names what a pack brings reads that way only with the pack: the
 * base strings it rewords (`locales/=<ns>/`), the thumbs-down reason it adds,
 * and the wall behind the page loader. With finance each is today's; with no
 * pack each is base's own and says nothing of markets.
 */

const SRC = path.resolve(__dirname, '../..');
const FINANCE_LOCALES = path.join(SRC, 'packs/finance/locales');
const LOCALES = ['en-US', 'zh-CN'] as const;
const MARKET_WORDS =
  /\b(tickers?|stocks?|portfolios?|watchlists?|holdings?|markets?|brokerages?|trading|price alerts?|prices?|earnings|semiconductor)\b|股票|代码|持仓|自选|行情|市场|价格|财报|半导体|投资/i;

type Tree = { [key: string]: unknown };
const read = (file: string) => JSON.parse(readFileSync(file, 'utf8')) as Tree;

function leaves(tree: Tree, at = ''): string[] {
  return Object.entries(tree).flatMap(([key, value]) =>
    value && typeof value === 'object' ? leaves(value as Tree, `${at}${key}.`) : [`${at}${key}`],
  );
}

/** Every string finance rewords, as (namespace, key, locale, finance's wording, base's). */
const REWORDED = readdirSync(FINANCE_LOCALES)
  .filter((folder) => folder.startsWith('='))
  .flatMap((folder) => {
    const ns = folder.slice(1);
    const baseFile = (locale: string) => path.join(SRC, 'locales', ns === 'translation' ? '' : ns, `${locale}.json`);
    return LOCALES.flatMap((locale) => {
      const words = read(path.join(FINANCE_LOCALES, folder, `${locale}.json`));
      const base = read(baseFile(locale));
      return leaves(words).map((key) => ({
        ns,
        key,
        locale,
        finance: lookup(words, key) as string,
        base: lookup(base, key) as string,
      }));
    });
  });

describe('the base strings finance rewords', () => {
  it('are the ones named here', () => {
    const named = [...new Set(REWORDED.map(({ ns, key }) => `${ns}:${key}`))].sort();
    expect(named).toEqual([
      'automation:namePlaceholder',
      'automation:tagline',
      'bots:create.whatPlaceholder',
      'bots:groupChat.namePlaceholder',
      'commandPalette:palette.label',
      'commandPalette:palette.placeholder',
      'settings:desktop.menubarIconDesc',
      'settings:desktop.notifyStartedDesc',
      'settings:desktop.notifyWakeup',
      'settings:desktop.notifyWakeupDesc',
      'settings:features.groups.dashboard.description',
      'settings:features.groups.dashboard.title',
      'settings:menubar.signedOut.body',
      'settings:speed.backgroundDesc',
      'settings:speed.wakeupsDesc',
      'translation:onboarding.gettingStarted.tasks.firstChat.desc',
      'translation:sharedWorkspace.create.namePlaceholder',
      'translation:workspace.cosStarter2',
      'translation:workspace.cosStarter3',
      'welcome:onboarding.welcome.agent.proactivity.when_needed.desc',
    ]);
  });

  it.each(REWORDED.map((row) => [`${row.locale} ${row.ns}:${row.key}`, row]))(
    '%s reads finance’s wording with finance and base’s without',
    (_, { ns, key, locale, finance, base }) => {
      expect(lookup(resources[locale][ns], key)).toBe(finance);
      expect(typeof base).toBe('string');
      expect(base).not.toBe(finance);
      expect(base).not.toMatch(MARKET_WORDS);
    },
  );

  it('keep Agent untranslated in zh-CN', () => {
    for (const { locale, base, finance } of REWORDED) {
      if (locale === 'zh-CN' && /Agent/.test(finance)) expect(base).toMatch(/Agent/);
    }
  });
});

// Importing a component afresh passes the default limit on a busy machine.
describe('the thumbs-down reasons', () => {
  afterEach(() => {
    vi.doUnmock('virtual:packs/chat');
    vi.resetModules();
  });

  it('carry finance’s ticker reason after the data one with finance', async () => {
    const { ISSUE_CATEGORIES } = await import('@/pages/ChatAgent/components/thumbDownCategories');
    expect(ISSUE_CATEGORIES.slice(0, 3).map(({ key }) => key)).toEqual(['incorrectData', 'wrongTicker', 'outdated']);
    expect(ISSUE_CATEGORIES.find(({ key }) => key === 'wrongTicker')?.value).toBe('Wrong ticker or company');
  }, 30_000);

  it('are base’s own with no pack', async () => {
    vi.resetModules();
    vi.doMock('virtual:packs/chat', () => ({ default: [] }));
    const { ISSUE_CATEGORIES } = await import('@/pages/ChatAgent/components/thumbDownCategories');
    expect(ISSUE_CATEGORIES.map(({ key }) => key)).toEqual([
      'incorrectData', 'outdated', 'flawedAnalysis', 'missingRisks', 'codeErrors', 'ignoredInstructions', 'incomplete', 'tooSlow',
    ]);
  }, 30_000);
});

describe('the page loader', () => {
  afterEach(() => {
    vi.doUnmock('virtual:packs/shell');
    vi.resetModules();
  });

  it('draws finance’s quote wall with finance', async () => {
    const { default: PageLoading } = await import('@/components/PageLoading/PageLoading');
    const { container } = render(<PageLoading />);
    expect(container.querySelector('.page-loading__wall')?.textContent).toMatch(/^AAPL 227\.15 [▲▼]\d\.\d\d% {3}MSFT/);
    expect(container.querySelector('.page-loading__scan')).not.toBeNull();
  }, 30_000);

  it('draws its label alone with no pack', async () => {
    vi.resetModules();
    vi.doMock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
    const { default: PageLoading } = await import('@/components/PageLoading/PageLoading');
    const { container, getByRole } = render(<PageLoading variant="pane" />);
    expect(container.querySelector('.page-loading__wall')).toBeNull();
    expect(container.querySelector('.page-loading__scan')).toBeNull();
    expect(getByRole('status').textContent).toContain('Loading');
  }, 30_000);
});
