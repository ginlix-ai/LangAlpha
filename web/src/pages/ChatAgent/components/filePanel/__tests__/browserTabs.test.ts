// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { BrowserTab } from '../browserProtocol';
import { landed, opensTab } from '../browserTabs';

const tab = (id: string, url: string, active = false): BrowserTab => ({ id, url, title: '', active, loading: false });

describe('a new tab on its way', () => {
  it('is on its way while one is pending', () => {
    expect(opensTab([{ action: 'new_tab' }])).toBe(true);
    expect(opensTab([{ action: 'show_tab', tab: 'A' }])).toBe(false);
  });

  it('lands once the stream shows a blank tab', () => {
    const navigation = { action: 'new_tab' } as const;
    expect(landed(navigation, [tab('A', 'https://a.example/', true)])).toBe(false);
    expect(landed(navigation, [tab('A', 'https://a.example/'), tab('N', 'about:blank', true)])).toBe(true);
    // Not on a blank tab that is not the one shown.
    expect(landed(navigation, [tab('A', 'https://a.example/', true), tab('N', 'about:blank')])).toBe(false);
  });
});
