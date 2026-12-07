import { describe, expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import { MemoryRouter, useLocation } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { APP_ENTRY_PATH } from '@/config/hostMode';

/**
 * With no pack, a signed-in arrival at the app's entry opens the chat, and
 * `/welcome` is an address like any other the app's routes do not take.
 */

vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
vi.mock('virtual:packs/onboarding', () => ({ default: [] }));
vi.mock('@/contexts/AuthContext', () => ({
  useAuth: () => ({ isLoggedIn: true, isInitialized: true }),
}));
vi.mock('@/hooks/useAppearance', () => ({ useSyncAppearance: () => {} }));
vi.mock('@/hooks/useSetupGate', () => ({ setupSkipped: () => false }));
vi.mock('@/hooks/useOnboardingRoute', () => ({ useOnboardingRoute: () => ({ kind: 'done' }), useShellOnboardingRoute: () => ({ kind: 'done' }) }));
vi.mock('@/components/PageTabs/useResumeTab', () => ({ useResumeTab: () => null }));
vi.mock('@/components/Main/Main', () => ({
  default: function Main() {
    return <div data-testid="main">{useLocation().pathname}</div>;
  },
  preloadRouteChunk: () => {},
}));
vi.mock('@/pages/Onboarding', () => ({
  OnboardingProvider: ({ children }: { children: React.ReactNode }) => children,
  OnboardingHostGate: () => null,
}));
vi.mock('@/lib/threadLifecycle/ThreadLifecycleFeed', () => ({ ThreadLifecycleFeed: () => null }));
vi.mock('@/components/WarmHome', () => ({ WarmHome: () => null }));
vi.mock('@/pages/Plugins/components/ConnectConsentHost', () => ({ ConnectConsentHost: () => null }));
vi.mock('@/pages/Plugins/components/ConnectLandingHost', () => ({ ConnectLandingHost: () => null }));
vi.mock('@/components/Sidebar/AppSidebar', () => ({ default: () => null }));
vi.mock('@/components/TopBar/AppTopBar', () => ({ default: () => null }));

import App from '@/App';

describe('the root redirect with no pack', () => {
  it('opens the chat', async () => {
    render(
      <QueryClientProvider client={new QueryClient()}>
        <MemoryRouter initialEntries={[APP_ENTRY_PATH]}>
          <App />
        </MemoryRouter>
      </QueryClientProvider>,
    );
    expect((await screen.findByTestId('main')).textContent).toBe('/chat');
  });
});

describe('/welcome with no pack', () => {
  it('draws the app, whose routes send it to the opening page', async () => {
    render(
      <QueryClientProvider client={new QueryClient()}>
        <MemoryRouter initialEntries={['/welcome']}>
          <App />
        </MemoryRouter>
      </QueryClientProvider>,
    );
    expect((await screen.findByTestId('main')).textContent).toBe('/welcome');
  });
});
