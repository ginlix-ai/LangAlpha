import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { render } from '@testing-library/react';
import i18n from '@/i18n';
import { mergeNamespaced } from '@/packs/merge';
import { applyLiveProgress, resetJobProgress } from '@/lib/jobProgress/store';
import enUS from '../locales/+translation/en-US.json';
import zhCN from '../locales/+translation/zh-CN.json';
import chatProgress from '../slots/chatProgress';

/**
 * The sample's own kind of progress slot, through base's table: drawn by its
 * renderer wherever a job's progress shows, its hosts as plain text.
 */

vi.mock('virtual:packs/chatProgress', async () => ({
  default: [{ pack: 'example', part: (await import('../slots/chatProgress')).default }],
}));

import { CommandProgress } from '@/components/jobProgress/JobProgressSlots';

beforeAll(() => {
  i18n.addResourceBundle('en-US', 'translation', enUS, true, false);
  i18n.addResourceBundle('zh-CN', 'translation', zhCN, true, false);
});

afterEach(() => resetJobProgress());

describe("the sample's progress kind", () => {
  it('is its own, so base takes it', () => {
    expect(Object.keys(mergeNamespaced('progress kinds', [{ pack: 'example', entries: chatProgress.kinds }])))
      .toEqual(['example.fetch_pages']);
  });

  it('draws how many pages it fetched and the last host, keeping the data a record without one left', () => {
    const job = { commandId: 'bg-example0001' };
    applyLiveProgress(job, [{ kind: 'example.fetch_pages', id: '', data: { hosts: ['a.example', '<b>b.example</b>'] } }], 1);
    applyLiveProgress(job, [{ kind: 'example.fetch_pages', id: '', message: 'still going' }], 2);
    const { container } = render(<CommandProgress commandId={job.commandId} density="compact" />);
    const drawn = container.querySelector('[data-example-progress]')!;
    expect(drawn.textContent).toBe('2 pages fetched<b>b.example</b>');
    expect(drawn.querySelector('b')).toBeNull();
  });
});
