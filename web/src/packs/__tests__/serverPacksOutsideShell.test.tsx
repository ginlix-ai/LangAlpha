import { afterEach, describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes } from 'react-router';

/**
 * Setup and the desktop menu bar window sit outside the app shell, which is
 * what reads the flags everywhere else. Setup reads them for its own steps
 * (Claude Code's) and the window reads them itself, so the packs the server
 * runs decide what they offer: a finance build against a server that runs no
 * pack ends setup on the chat, not on a dashboard the server cannot fill.
 */

const h = vi.hoisted(() => ({
  getFeatures: vi.fn(),
}));

vi.mock('@/api/features', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/features')>()),
  getFeatures: h.getFeatures,
}));
vi.mock('@/config/hostMode', () => ({ isPlatformMode: true, HOST_MODE: 'platform', APP_ENTRY_PATH: '/app' }));
vi.mock('@/hooks/useSetupGate', () => ({ skipSetup: vi.fn() }));
vi.mock('@/hooks/useOnboardingRoute', () => ({ useOnboardingRoute: () => ({ kind: 'done' }) }));
vi.mock('@/hooks/useConfiguredProviders', () => ({ useConfiguredProviders: () => ({ providers: [], hasAny: true }) }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { access_tier: 0 } }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('@/pages/Setup/steps/MethodStep', () => ({ default: () => <p>method</p> }));

vi.mock('@/contexts/AuthContext', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/contexts/AuthContext')>()),
  useAuth: () => ({ isLoggedIn: true, userId: 'u1' }),
}));
vi.mock('@/lib/threadLifecycle/ThreadLifecycleFeed', () => ({ ThreadLifecycleFeed: () => null }));
vi.mock('@/lib/desktopNotifications/DesktopNotifier', () => ({ DesktopNotifier: () => null }));
vi.mock('@/pages/DesktopMenubar/MenubarPanel', () => ({ MenubarPanel: () => null }));

import SetupWizard from '@/pages/Setup/SetupWizard';
import MenubarPage from '@/pages/DesktopMenubar/MenubarPage';

function answer(packs: string[] | undefined) {
  h.getFeatures.mockResolvedValue(packs === undefined ? { features: [] } : { features: [], packs });
}

function renderAt(element: React.ReactElement, at: string) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <QueryClientProvider client={client}>
      <MemoryRouter initialEntries={[at]}>
        <Routes>
          <Route path="/setup/*" element={element} />
          <Route path="/desktop/menubar" element={element} />
          <Route path="/dashboard" element={<p>landed on the dashboard</p>} />
          <Route path="/chat" element={<p>landed on the chat</p>} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

afterEach(() => {
  vi.clearAllMocks();
  sessionStorage.clear();
});

describe('setup', () => {
  it('ends on the chat when the server runs no pack', async () => {
    answer([]);
    renderAt(<SetupWizard />, '/setup/method');
    await waitFor(() => expect(h.getFeatures).toHaveBeenCalled());
    await userEvent.setup().click(await screen.findByRole('button', { name: 'Exit setup' }));
    expect(await screen.findByText('landed on the chat')).toBeInTheDocument();
  });

  it('ends on finance’s opening page when the server runs finance', async () => {
    answer(['finance']);
    renderAt(<SetupWizard />, '/setup/method');
    await waitFor(() => expect(h.getFeatures).toHaveBeenCalled());
    await userEvent.setup().click(await screen.findByRole('button', { name: 'Exit setup' }));
    expect(await screen.findByText('landed on the dashboard')).toBeInTheDocument();
  });
});

describe('the menu bar window', () => {
  it('reads the flags once signed in', async () => {
    answer([]);
    renderAt(<MenubarPage />, '/desktop/menubar');
    await waitFor(() => expect(h.getFeatures).toHaveBeenCalledTimes(1));
  });
});
