import { beforeEach, describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import i18n from '@/i18n';
import { api } from '@/api/client';
import { BrokeragesSection } from '@/pages/Plugins/components/BrokeragesSection';
import { renderWithProviders } from '@/test/utils';
import pluginsCopy from '@/locales/plugins/en-US.json';
import copy from '../locales/example/en-US.json';
import mainCopy from '../locales/+translation/en-US.json';

/**
 * The sample's list as a tab of the Brokerages section, in a build carrying
 * the sample alone: offered while the server runs it, and never what the
 * section opens on, since the sample asks for neither.
 */

const offered = vi.hoisted(() => ({ names: [] as string[] }));
vi.mock('virtual:packs/plugins', async () => ({
  default: [{ pack: 'example', part: (await import('../slots/plugins')).default }],
}));
vi.mock('@/hooks/useServerPacks', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useServerPacks')>()),
  useServerPacks: () => ({ has: (pack: string) => offered.names.includes(pack) }),
}));
vi.mock('@/components/nav/useNavItems', () => ({ useShellGates: () => ({ example: undefined }) }));
vi.mock('@/pages/Plugins/components/Brokerages', () => ({ Brokerages: () => <p>the cards</p> }));

beforeEach(() => {
  i18n.addResourceBundle('en-US', 'example', copy, true, true);
  i18n.addResourceBundle('en-US', 'translation', mainCopy, true, false);
  vi.spyOn(api, 'get').mockResolvedValue({ data: { items: [] }, status: 200, statusText: '', headers: {} });
});

describe('the sample pack in the Brokerages section', () => {
  it('sits beside the connections, which the section still opens on', async () => {
    offered.names = ['example'];
    renderWithProviders(<BrokeragesSection />, { route: '/plugins?tab=brokerages' });
    expect(await screen.findByText('the cards')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: mainCopy.sidebar.example }));
    expect(await screen.findByText(copy.empty)).toBeInTheDocument();
  });

  it('holds an address being typed while the connections are looked at', async () => {
    offered.names = ['example'];
    renderWithProviders(<BrokeragesSection />, { route: '/plugins?tab=brokerages' });
    await userEvent.click(await screen.findByRole('button', { name: mainCopy.sidebar.example }));
    await userEvent.type(await screen.findByLabelText(copy.addLabel), 'https://example.com/a');
    await userEvent.click(screen.getByRole('button', { name: pluginsCopy.brokerages.connections }));
    expect(screen.getByText('the cards')).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: mainCopy.sidebar.example }));
    expect(screen.getByLabelText(copy.addLabel)).toHaveValue('https://example.com/a');
  });

  it('leaves the connections alone on a server that does not run it', () => {
    offered.names = [];
    renderWithProviders(<BrokeragesSection />, { route: '/plugins?tab=brokerages' });
    expect(screen.getByText('the cards')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: mainCopy.sidebar.example })).toBeNull();
  });
});
