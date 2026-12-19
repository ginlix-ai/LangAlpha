import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createElement } from 'react';
import { render } from '@testing-library/react';
import { Trans } from 'react-i18next';
import i18n from '@/i18n';
import { BRAND_NAME } from '@/config/brand';
import { kitStrings } from '@/lib/appBridge/hostContext';
import { rewordCatalog } from '../../../scripts/vite-plugins/packLocales';

const LOCALES = ['en-US', 'zh-CN'] as const;
const filled = () => i18n.options.interpolation!.defaultVariables as Record<string, unknown>;

describe('the brand module', () => {
  afterEach(() => {
    vi.unstubAllEnvs();
    vi.resetModules();
  });

  it('reads the build variable, and is LangAlpha without one', async () => {
    vi.stubEnv('VITE_BRAND_NAME', 'Acme');
    vi.resetModules();
    expect((await import('@/config/brand')).BRAND_NAME).toBe('Acme');
    vi.stubEnv('VITE_BRAND_NAME', '');
    vi.resetModules();
    expect((await import('@/config/brand')).BRAND_NAME).toBe('LangAlpha');
  });

  it('is what the app instance fills {{brand}} with', () => {
    expect(filled()).toEqual({ brand: BRAND_NAME });
  });
});

describe('copy under another name', () => {
  // The instance reads its default variables at every call, so setting the
  // name here is what a build with VITE_BRAND_NAME=Acme gives every string.
  beforeEach(() => {
    filled().brand = 'Acme';
    for (const lng of LOCALES) {
      const reworded = rewordCatalog(
        { source: 'base', catalog: { greeting: 'Welcome' } },
        [{ source: 'pack', catalog: { greeting: lng === 'en-US' ? 'Welcome to {{brand}}' : '欢迎使用 {{brand}}' } }],
      );
      i18n.addResourceBundle(lng, 'brandTest', {
        ...reworded,
        trans: lng === 'en-US' ? 'Open <b>{{brand}}</b> as {{name}}' : '以 {{name}} 身份打开 <b>{{brand}}</b>',
        transBare: lng === 'en-US' ? 'Back to <b>{{brand}}</b>' : '返回 <b>{{brand}}</b>',
      });
    }
  });
  afterEach(() => {
    filled().brand = BRAND_NAME;
    for (const lng of LOCALES) i18n.removeResourceBundle(lng, 'brandTest');
  });

  it.each([
    ['a base string', 'settings:menubar.open', 'Open Acme', '打开 Acme'],
    ['a base namespace string', 'settings:localeDesc', 'The language Acme is shown in.', 'Acme 界面显示的语言。'],
    ['a pack fragment string', 'settings:menubar.portfolio.add', 'Add holdings in Acme', '在 Acme 中添加持仓'],
    ["a pack's own namespace", 'dashboard:title', 'Acme', 'Acme'],
    ['a reworded string', 'brandTest:greeting', 'Welcome to Acme', '欢迎使用 Acme'],
  ])('%s shows the other name', (_, key, en, zh) => {
    expect(i18n.getFixedT('en-US')(key)).toBe(en);
    expect(i18n.getFixedT('zh-CN')(key)).toBe(zh);
  });

  it('keeps the variables a call passes', () => {
    expect(i18n.getFixedT('en-US')('kit.noAnswer', { method: 'quote' })).toBe('Acme did not answer quote');
    expect(i18n.getFixedT('zh-CN')('kit.noAnswer', { method: 'quote' })).toBe('Acme 未响应 quote');
    expect(i18n.getFixedT('en-US')('computers:computer.reconnect.onThatMac', { name: 'Studio' })).toBe(
      'Studio is connected by the Acme app on its Mac. Open Acme on that Mac and choose Reconnect there.',
    );
  });

  it('lets a t() call name it otherwise', () => {
    expect(i18n.getFixedT('en-US')('settings:menubar.open', { brand: 'Other' })).toBe('Open Other');
  });

  it.each(LOCALES)('fills a <Trans> string in %s, with and without its own values', async (lng) => {
    await i18n.changeLanguage(lng);
    try {
      const withValues = render(
        createElement(Trans, { i18nKey: 'brandTest:trans', values: { name: 'Ada' }, components: { b: createElement('b') } }),
      );
      expect(withValues.container.innerHTML).toBe(
        lng === 'en-US' ? 'Open <b>Acme</b> as Ada' : '以 Ada 身份打开 <b>Acme</b>',
      );
      const bare = render(createElement(Trans, { i18nKey: 'brandTest:transBare', components: { b: createElement('b') } }));
      expect(bare.container.innerHTML).toBe(lng === 'en-US' ? 'Back to <b>Acme</b>' : '返回 <b>Acme</b>');
    } finally {
      await i18n.changeLanguage('en-US');
    }
  });

  it.each(LOCALES)('sends the app kit its words with the name filled in, in %s', (lng) => {
    const strings = kitStrings(i18n, lng);
    expect(strings.notConnected).toBe(lng === 'en-US' ? 'Not connected to Acme' : i18n.getFixedT(lng)('kit.notConnected'));
    expect(Object.values(strings).filter((text) => text.includes('{{brand}}'))).toEqual([]);
    expect(strings.noAnswer).toContain('{{method}}');
    expect(strings.noAnswer).toContain('Acme');
  });
});
