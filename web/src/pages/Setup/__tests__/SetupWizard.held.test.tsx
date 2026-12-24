/**
 * A fact setup resumes on that could not be read holds the answers' pages,
 * and /setup itself, on the way to read it again; the questions and the
 * provider pages need no fact and open as ever.
 */
import type { OnboardingProgress } from '@/api/onboarding';
import { describe, expect, it, vi, beforeEach } from 'vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter, Route, Routes } from 'react-router';

const h = vi.hoisted(() => ({
  failed: true, retry: vi.fn(), desktop: false, progress: null as Partial<OnboardingProgress> | null,
}));
vi.mock('@/lib/desktop', async (original) => ({
  ...(await original<typeof import('@/lib/desktop')>()),
  isDesktopShell: () => h.desktop,
}));
vi.mock('@/config/hostMode', () => ({ isPlatformMode: false, HOST_MODE: 'oss', APP_ENTRY_PATH: '/' }));
vi.mock('@/hooks/useSetupGate', () => ({ skipSetup: vi.fn() }));
vi.mock('@/hooks/useOnboardingRoute', () => ({ useOnboardingRoute: () => ({ kind: 'done' }) }));
vi.mock('@/hooks/useConfiguredProviders', () => ({ useConfiguredProviders: () => ({ providers: [], hasAny: false }) }));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { access_tier: -1 } }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'light' }) }));
vi.mock('../answers/useSetupFacts', () => ({
  useSetupFacts: () => ({ rail: ['model', 'default'], factsFailed: h.failed, retryFacts: h.retry, progress: h.progress }),
}));
vi.mock('../steps/MethodStep', () => ({ default: () => <p>step</p> }));
vi.mock('../steps/UseStep', () => ({ default: () => <p>step</p> }));
vi.mock('../mac/ContinueStep', () => ({ default: () => <p>Choose where to continue</p> }));
vi.mock('../mac/ThisMacStep', () => ({ default: () => <p>Pair</p> }));
vi.mock('../mac/MacHandoffStep', () => ({ default: () => <p>Moved</p> }));
vi.mock('../steps/ProviderStep', () => ({ default: () => <p>Providers</p> }));
vi.mock('../steps/ModelPickStep', () => ({ default: () => <p>Providers</p> }));
vi.mock('../steps/ModelStep', () => ({ default: () => <p>step</p> }));

import SetupWizard from '../SetupWizard';

function renderAt(pathname: string, state: unknown = null) {
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={[{ pathname, state }]}>
        <Routes>
          <Route path="/setup/*" element={<SetupWizard />} />
          <Route path="/" element={<p>Home</p>} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('SetupWizard with a fact it could not read', () => {
  beforeEach(() => {
    h.failed = true;
    h.progress = null;
    h.desktop = false;
    h.retry.mockClear();
  });

  it.each(['/setup/model', '/setup'])('holds %s on Try again, which reads it again', async (pathname) => {
    renderAt(pathname);
    expect(screen.getByTestId('setup-load-failed')).toBeInTheDocument();
    expect(screen.queryByText('step')).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: /try again/i }));
    expect(h.retry).toHaveBeenCalled();
  });

  it.each(['/setup/use', '/setup/method'])('opens %s, which reads no fact', async (pathname) => {
    renderAt(pathname);
    await screen.findByText('step');
    expect(screen.queryByTestId('setup-load-failed')).toBeNull();
  });

  it('opens the step once the facts are read', async () => {
    h.failed = false;
    renderAt('/setup/model');
    await screen.findByText('step');
  });
});

describe('setup ownership on direct links', () => {
  beforeEach(() => {
    h.failed = false;
    h.desktop = true;
    h.progress = { setup_on: 'browser', setup_completed_at: null };
  });

  it.each(['/setup/computer', '/setup/ssh', '/setup/model'])('offers takeover in the app at %s', async (path) => {
    renderAt(path);
    await screen.findByText('Choose where to continue');
  });

  it.each(['/setup/provider', '/setup/connect', '/setup/models', '/SETUP/MODELS/'])('checks the owner at %s during onboarding', async (path) => {
    h.desktop = false;
    h.progress = { setup_on: 'app' };
    renderAt(path, { answering: true });
    await screen.findByText('Moved');
  });

  it.each(['/setup/provider', '/setup/models'])('still opens %s from Settings', async (path) => {
    renderAt(path);
    await screen.findByText('Providers');
  });

  it('lets the app pair before taking over', async () => {
    renderAt('/setup/this-mac');
    await screen.findByText('Pair');
  });

  it.each([{ setup_completed_at: '2026-11-19T00:00:00Z' }, { setup_step: 'default' }] as const)(
    'leaves completed setup %o even when the other client owns it', async (completion) => {
      h.progress = { setup_on: 'browser', ...completion };
      renderAt('/setup/model');
      await screen.findByText('Home');
    },
  );
});
