/**
 * The portal answers after the rail is up: its organization's pages land under
 * everything else, and the account's own have rows waiting for them.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import { queryKeys } from '@/lib/queryKeys';
import type { PortalNavGroup } from '@/components/AccountPortal/portalMessages';

let host: { nav: PortalNavGroup[] | null; listing: boolean };
// The Plan row the portal's pages replace is drawn on the platform only.
vi.mock('@/config/hostMode', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/config/hostMode')>()),
  isPlatformMode: true,
}));
vi.mock('@/components/AccountPortal/PortalHost', () => ({ usePortalHost: () => host }));

const { SettingsRail } = await import('../components/SettingsRail');

const page = (path: string, label: string) => ({ path, label, icon: 'Users' });
const NAV: PortalNavGroup[] = [
  { label: null, items: [page('/billing', 'Billing'), page('/usage', 'Usage'), page('/integrations', 'Chat apps'), page('/connected-apps', 'Connected apps')] },
  { label: 'Acme Capital', items: [page('/organization', 'Overview'), page('/organization/members', 'Members')] },
];

function rail() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  client.setQueryData(queryKeys.features.list(), { features: [] });
  const view = render(
    <QueryClientProvider client={client}>
      <MemoryRouter>
        <SettingsRail view={{ kind: 'section', section: 'general' }} />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  const rows = [...view.container.querySelectorAll('.page-rail-label, .page-rail-link')];
  // Under every group whose rows the listing changes.
  const above = () => ['General', 'Computers', 'Labs'].map((name) => rows.findIndex((r) => r.textContent === name));
  const awaited = () => view.container.querySelectorAll('.settings-rail-awaited').length;
  const drawn = { above: above(), awaited: awaited(), last: view.container.querySelector('.settings-rail-group:last-child .page-rail-label')?.textContent };
  view.unmount();
  return drawn;
}

describe('the rail while the portal lists its pages', () => {
  beforeEach(() => {
    host = { nav: null, listing: false };
  });

  it('puts the organization last', () => {
    host = { nav: NAV, listing: false };
    expect(rail().last).toBe('Acme Capital');
  });

  it('holds the rows the account pages take, only while they are on their way', () => {
    expect(rail().awaited).toBe(0);
    host = { nav: null, listing: true };
    const waiting = rail();
    host = { nav: NAV, listing: false };
    const listed = rail();
    expect(waiting.awaited).toBeGreaterThan(0);
    expect(listed.awaited).toBe(0);
    expect(waiting.above).not.toContain(-1);
    expect(waiting.above).toEqual(listed.above);
  });
});
