import { expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { createTestQueryClient, renderWithProviders } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import { PLATFORM_URL } from '@/config/supportLinks';
import AccountMenu from '../AccountMenu';

vi.mock('@/config/hostMode', () => ({ isPlatformMode: true }));
vi.mock('@/contexts/AuthContext', () => ({ useAuth: () => ({ logout: vi.fn() }) }));
vi.mock('@/components/AccountPortal/PortalHost', () => ({ usePortalHost: () => null }));

async function openMenu(organization: { id: string; name: string } | null) {
  const client = createTestQueryClient();
  client.setQueryData(queryKeys.user.me(), { name: 'Sam', organization });
  client.setQueryData(queryKeys.reports.config, false);
  renderWithProviders(<AccountMenu />, { queryClient: client });
  await userEvent.click(screen.getByRole('button', { name: /Sam/ }));
}

it('links the organization row to its overview before the portal has loaded', async () => {
  await openMenu({ id: 'org', name: 'Acme' });
  expect(screen.getByRole('menuitem', { name: /Acme/ }))
    .toHaveAttribute('href', `${PLATFORM_URL}/organization`);
});

it('omits the organization row on a personal account', async () => {
  await openMenu(null);
  expect(screen.getByRole('menu')).not.toHaveTextContent('Your organization');
});
