import { beforeAll, describe, expect, it, vi } from 'vitest';
import { QueryClient } from '@tanstack/react-query';
import i18n from '@/i18n';
import { packRefusalWords } from '@/api/refusals/words';
import { mergeNamespaced } from '@/packs/merge';
import enUS from '../locales/+translation/en-US.json';
import zhCN from '../locales/+translation/zh-CN.json';
import { readingListKeys } from '../keys';
import refusals from '../slots/refusals';
import shell from '../slots/shell';

/**
 * The sample's own feed event and refusal, through base's tables: a change to
 * the reading list reads it again, and a full list is worded in both locales
 * the sample ships, naming the limit only when the server sends one.
 */

vi.mock('virtual:packs/refusals', async () => ({
  default: [{ pack: 'example', part: (await import('../slots/refusals')).default }],
}));

beforeAll(() => {
  // The suite loads finance's copy; the sample's keys in the main catalog are added here.
  i18n.addResourceBundle('en-US', 'translation', enUS, true, false);
  i18n.addResourceBundle('zh-CN', 'translation', zhCN, true, false);
});

// The suite runs with finance's parts, so the merges base makes at load never
// see the sample's: they are made here, under the sample's own name.
describe("the sample's keys", () => {
  it("are all its own, so base's tables take them", () => {
    expect(Object.keys(mergeNamespaced('feedEvents', [{ pack: 'example', entries: shell.feedEvents }])))
      .toEqual(['example.reading_list_changed']);
    expect(Object.keys(mergeNamespaced('refusals', [{ pack: 'example', entries: refusals.words }])))
      .toEqual(['example.list_full']);
  });
});

describe('the sample on the user feed', () => {
  it('reads the reading list again when it changed', () => {
    const queryClient = new QueryClient();
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries');
    shell.feedEvents!['example.reading_list_changed']({ event: 'thread_lifecycle', v: 1, type: 'example.reading_list_changed' }, { queryClient });
    expect(invalidate).toHaveBeenCalledWith({ queryKey: readingListKeys.all });
  });
});

describe("the sample's refusal", () => {
  const words = (detail: Record<string, unknown>, lng: string) =>
    packRefusalWords({ code: 'example.list_full', message: 'Your reading list is full.', ...detail }, (key, values) => i18n.t(key, { ...values, lng }));

  it('is worded in both locales, with the limit when the server sends one', () => {
    expect(words({}, 'en-US')).toBe('Your reading list is full. Remove one to add another.');
    expect(words({ limit: 50 }, 'en-US')).toBe('Your reading list is full at 50 pages. Remove one to add another.');
    expect(words({}, 'zh-CN')).toBe('阅读清单已满。删除一项后才能再添加。');
    expect(words({ limit: 50 }, 'zh-CN')).toBe('阅读清单已满，最多 50 项。删除一项后才能再添加。');
  });
});
