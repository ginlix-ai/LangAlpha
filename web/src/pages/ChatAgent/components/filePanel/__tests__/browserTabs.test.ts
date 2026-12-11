// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { opensTab } from '../browserTabs';

describe('a new tab on its way', () => {
  it('is on its way while one is pending', () => {
    expect(opensTab([{ action: 'new_tab' }])).toBe(true);
    expect(opensTab([{ action: 'show_tab', tab: 'A' }])).toBe(false);
  });
});
