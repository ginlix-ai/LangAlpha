import { describe, expect, it } from 'vitest';
import { readNavGroups, readPortalMessage } from '../portalMessages';

const page = { path: '/billing', label: 'Plan & billing', icon: 'CreditCard' };

describe('readNavGroups', () => {
  it('reads a list with no pages as none, so Settings keeps its own sections', () => {
    expect(readNavGroups([])).toBeNull();
    expect(readNavGroups([{ label: 'Account', items: [] }, { items: [{ label: 'no path' }] }])).toBeNull();
  });

  it('drops a group left with no pages and keeps the rest', () => {
    expect(readNavGroups([{ label: 'Empty', items: [] }, { label: 'Account', items: [page] }]))
      .toEqual([{ label: 'Account', items: [page] }]);
  });
});

describe('readPortalMessage nav', () => {
  const source = {} as MessageEventSource;
  const read = (groups: unknown) => readPortalMessage(
    { data: { source: 'account-portal', v: 1, type: 'nav', groups }, origin: 'https://portal.example', source },
    { origin: 'https://portal.example', source },
  );

  it('carries an empty list as a clear', () => {
    expect(read([])).toEqual({ type: 'nav', groups: null });
  });

  it('refuses groups that are not a list', () => {
    expect(read(undefined)).toBeNull();
  });
});
