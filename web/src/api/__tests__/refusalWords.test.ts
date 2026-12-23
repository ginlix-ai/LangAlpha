// @vitest-environment node
import { beforeAll, describe, expect, it, vi } from 'vitest';
import i18n from '@/i18n';
import { BRAND_NAME } from '@/config/brand';
import { NO_STANDING } from '@/lib/accountRules';
import type { RefusalsPart } from '@/packs/slots/refusals';
import { packRefusalWords, type Translate } from '../refusals/words';
import { readTurnFailure } from '@/pages/ChatAgent/session/turnFailure';
import { apiErrorDetailMessage, formatApiErrorDetail } from '../errors';

/**
 * A pack's words for its own refusal codes in the three places base shows a
 * refusal it does not know: the pack's words where the code has them and the
 * catalog holds the key, the server's message otherwise.
 */

vi.mock('virtual:packs/refusals', () => {
  const part: RefusalsPart = {
    words: {
      'p.list_full': (detail) => (typeof detail.limit === 'number' ? 'refusalWordsTest.fullAt' : 'refusalWordsTest.full'),
      'p.unworded': 'refusalWordsTest.missing',
      'p.fields': 'refusalWordsTest.fields',
      'p.pages': 'refusalWordsTest.pages',
    },
  };
  return { default: [{ pack: 'p', part }] };
});

beforeAll(() => {
  i18n.addResourceBundle('en-US', 'translation', {
    refusalWordsTest: {
      full: 'Full.',
      fullAt: 'Full at {{limit}}.',
      fields: '{{name}} on {{brand}}, {{limit}} at most.',
      pages_one: '{{count}} page left.',
      pages_other: '{{count}} pages left.',
    },
  }, true, false);
  i18n.addResourceBundle('zh-CN', 'translation', { refusalWordsTest: { full: '满了。' } }, true, false);
});

const refused = (detail: unknown) => Object.assign(new Error('Request failed with status code 409'), {
  response: { status: 409, data: { detail }, headers: {} },
});
const turnRefused = (errorInfo: Record<string, unknown>, status = 409) =>
  readTurnFailure(Object.assign(new Error('English.'), status === 429 ? { status, rateLimitInfo: errorInfo } : { status, errorInfo }), {
    t: (key, values) => i18n.t(key, values),
    standing: NO_STANDING,
    workspaceId: 'ws-1',
  });

describe("a pack's words for its refusal", () => {
  it.each([
    ['apiErrorDetailMessage', apiErrorDetailMessage],
    ['formatApiErrorDetail', formatApiErrorDetail],
  ] as const)('%s shows them, its fields filling the key', (_name, read) => {
    expect(read(refused({ code: 'p.list_full', message: 'English.' }))).toBe('Full.');
    expect(read(refused({ code: 'p.list_full', message: 'English.', limit: 20 }))).toBe('Full at 20.');
  });

  it.each([
    ['apiErrorDetailMessage', apiErrorDetailMessage],
    ['formatApiErrorDetail', formatApiErrorDetail],
  ] as const)("%s shows the server's message for a code with no words, or a key the catalog lacks", (_name, read) => {
    expect(read(refused({ code: 'p.unworded', message: 'English.' }))).toBe('English.');
    expect(read(refused({ code: 'q.list_full', message: 'English.' }))).toBe('English.');
    expect(read(refused({ code: 'toString', message: 'English.' }))).toBe('English.');
    expect(read(refused({ message: 'English.' }))).toBe('English.');
  });

  it("is the turn's banner, or the server's message where there are none", () => {
    expect(turnRefused({ code: 'p.list_full', message: 'English.', limit: 5 }).banner).toBe('Full at 5.');
    expect(turnRefused({ code: 'p.unworded', message: 'English.' }).banner).toBe('English.');
    expect(turnRefused({ code: 'q.list_full', message: 'English.' }).banner).toBe('English.');
  });

  it.each([403, 429, 503])("is the turn's banner at %i, not base's words for that status", (status) => {
    expect(turnRefused({ code: 'p.list_full', message: 'English.', limit: 5 }, status)).toEqual({
      banner: 'Full at 5.', answered: false, holdsDraft: false, reread: null,
    });
  });

  it("leaves base's words for that status to a refusal no pack words", () => {
    expect(turnRefused({ code: 'p.unworded', message: 'English.' }, 403).banner).toEqual({
      message: 'English.', links: [{ url: '/setup/method', label: 'Configure providers', labelKey: 'chatView:chat.errorLinkConfigureProviders' }],
    });
    expect(turnRefused({ message: 'Slow down.' }, 429).answered).toBe(true);
  });
});

describe("a refusal's fields", () => {
  const words = (fields: Record<string, unknown>) => apiErrorDetailMessage(refused({ code: 'p.fields', message: 'English.', name: 'Ann', limit: 3, ...fields }));

  it('fill the key and nothing else, whatever they are named', () => {
    // Each of these is an option to i18next, which would pick the namespace,
    // language or separators, or turn interpolation off, if passed as one.
    for (const option of [
      { ns: 'plugins' }, { lng: 'zh-CN' }, { keySeparator: '/' }, { nsSeparator: '.' },
      { replace: { name: 'Bob' } }, { interpolation: { prefix: '[[' } }, { defaultValue: 'D' }, { context: 'x' },
    ]) {
      expect(words(option), JSON.stringify(option)).toBe(`Ann on ${BRAND_NAME}, 3 at most.`);
    }
  });

  it('show a value with braces as it is', () => {
    expect(words({ name: '{{brand}}', limit: '{{name}}' })).toBe(`{{brand}} on ${BRAND_NAME}, {{name}} at most.`);
    expect(words({ name: '\uE0000\uE001 {x}' })).toBe(`\uE0000\uE001 {x} on ${BRAND_NAME}, 3 at most.`);
  });

  it("keep {{brand}} the app's", () => {
    expect(words({ brand: 'Other' })).toBe(`Ann on ${BRAND_NAME}, 3 at most.`);
  });

  it('pick a plural form by a numeric count, and fill no variable with an object', () => {
    const pages = (count: unknown) => apiErrorDetailMessage(refused({ code: 'p.pages', message: 'English.', count }));
    expect(pages(1)).toBe('1 page left.');
    expect(pages(4)).toBe('4 pages left.');
    expect(pages('4')).toBe('English.');
    expect(words({ limit: { n: 3 } })).toBe(`Ann on ${BRAND_NAME}, {{limit}} at most.`);
  });
});

describe("the caller's t", () => {
  it('words the refusal in its language, the module instance being the fallback', () => {
    const zh: Translate = (key, options) => i18n.t(key, { ...options, lng: 'zh-CN' });
    const detail = { code: 'p.list_full', message: 'English.' };
    expect(packRefusalWords(detail, zh)).toBe('满了。');
    expect(formatApiErrorDetail(refused(detail), zh)).toBe('满了。');
    expect(apiErrorDetailMessage(refused(detail), zh)).toBe('满了。');
    expect(formatApiErrorDetail(refused(detail))).toBe('Full.');
  });

  it("reads the main catalog whatever namespace the caller's t was made for", () => {
    const plugins = i18n.getFixedT(null, 'plugins');
    expect(packRefusalWords({ code: 'p.list_full', message: 'English.' }, plugins)).toBe('Full.');
  });
});
