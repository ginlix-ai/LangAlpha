import { describe, it, expect, vi } from 'vitest';
import { act, render, renderHook, screen } from '@testing-library/react';
import { MemoryRouter, useLocation } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { emptyOnboardingPrefs } from '@/pages/Onboarding/onboardingPrefsSchema';

/**
 * A build that carries no pack: no welcome flow opens or is offered, what
 * would open one goes to the opening page, and the intros, the checklist and
 * What's New hold base's entries alone.
 */

vi.mock('virtual:packs/shell', () => ({ default: [], usePackGates: () => ({}) }));
vi.mock('virtual:packs/onboarding', () => ({ default: [] }));
vi.mock('virtual:packs/introScenes', () => ({ default: [] }));
vi.mock('virtual:packs/welcomeOffer', () => ({ default: [] }));

// A brand-new account's first visit, which the welcome flow would open over.
const user = { user_id: 'u1', onboarding_completed: false, created_at: new Date().toISOString() };
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user }) }));
vi.mock('@/pages/Onboarding/useOnboardingPrefs', () => ({
  useOnboardingPrefs: () => ({
    prefs: emptyOnboardingPrefs(),
    isLoading: false,
    isLoaded: true,
    markPageIntroSeen: vi.fn(),
    markTaskDone: vi.fn(),
    dismissGettingStarted: vi.fn(),
    replayGuides: vi.fn(() => true),
    setLastSeenReleaseVersion: vi.fn(),
    ensureFirstRun: vi.fn(),
    markWelcomeSkipped: vi.fn(),
    dismissChatAppsPrompt: vi.fn(),
    pinChatAppsPrompt: vi.fn(),
    resetAll: vi.fn(() => true),
  }),
}));
vi.mock('@/hooks/useOnboardingRoute', () => ({ useOnboardingRoute: () => ({ kind: 'done' }) }));
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => false }));
vi.mock('@/config/hostMode', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/config/hostMode')>()),
  isPlatformMode: false,
}));
vi.mock('@/hooks/useOnboardingProgress', () => ({ useOnboardingProgress: () => ({ progress: null }) }));
vi.mock('@/hooks/useWorkspaces', () => ({ useWorkspaces: () => ({ data: { workspaces: [] } }) }));
vi.mock('@/pages/Onboarding/OnboardingHost', () => ({ OnboardingHost: () => null }));

import { OnboardingProvider, useOnboarding } from '@/pages/Onboarding/OnboardingProvider';
import { ANNOUNCEMENTS, deployedIntrosFor, GETTING_STARTED_TASKS, PAGE_INTROS } from '@/pages/Onboarding/registry';
import { WELCOME } from '@/pages/Onboarding/registry/welcome';
import { INTRO_VISUALS, playableIntro } from '@/pages/Onboarding/engine/introScenes';
import { useWelcomeOffer } from '@/pages/Onboarding/welcome/useWelcomeOffer';
import { AFTER_SETUP_PATH } from '@/pages/Setup/answers/afterSetup';

function Probe() {
  const { pathname, search } = useLocation();
  const { phase, gettingStarted } = useOnboarding();
  return (
    <>
      <span data-testid="location">{pathname + search}</span>
      <span data-testid="phase">{phase}</span>
      <span data-testid="tasks">{gettingStarted.tasks.map((task) => task.def.id).join(',')}</span>
    </>
  );
}

function withProvider(at: string) {
  return (
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={[at]}>
        <OnboardingProvider>
          <Probe />
        </OnboardingProvider>
      </MemoryRouter>
    </QueryClientProvider>
  );
}

const introAt = (path: string) => PAGE_INTROS.find((intro) => intro.matchRoute(path))?.id ?? null;

describe('onboarding with no pack', () => {
  it('has no welcome flow, and setup hands over to the opening page', () => {
    expect(WELCOME).toBeNull();
    expect(AFTER_SETUP_PATH).toBe('/chat');
  });

  it('opens nothing over a new account’s first visit', async () => {
    render(withProvider('/dashboard'));
    await act(async () => {});
    expect(screen.getByTestId('location').textContent).toBe('/dashboard');
  });

  it('sends the old brokerage link to the opening page', async () => {
    render(withProvider('/automations?onboarding=connect&code=c1'));
    await act(async () => {});
    expect(screen.getByTestId('location').textContent).toBe('/chat');
  });

  it('offers no welcome flow', () => {
    const wrapper = ({ children }: { children: ReactNode }) => <MemoryRouter>{children}</MemoryRouter>;
    expect(renderHook(() => useWelcomeOffer(), { wrapper }).result.current).toBeNull();
  });

  it('lists base’s tasks alone', async () => {
    expect(GETTING_STARTED_TASKS.map((task) => task.id)).toEqual([
      'createWorkspace', 'firstChat', 'models', 'desktopApp', 'remoteControl', 'integrations',
    ]);
    render(withProvider('/chat'));
    await act(async () => {});
    expect(screen.getByTestId('tasks').textContent).toBe('createWorkspace,firstChat,models,desktopApp');
  });

  it('keeps the chat and automations intros, and a thread intro with no chart step', () => {
    expect(PAGE_INTROS.map((intro) => intro.id)).toEqual(['chat', 'thread', 'automations']);
    expect(introAt('/chat')).toBe('chat');
    expect(introAt('/automations')).toBe('automations');
    expect(introAt('/dashboard')).toBeNull();
    expect(introAt('/market')).toBeNull();
    const deployed = deployedIntrosFor();
    const thread = deployed.find((intro) => intro.id === 'thread')!;
    expect(thread.steps.map((step) => step.id)).toEqual(['filePanel', 'memory', 'share']);
    expect(INTRO_VISUALS).not.toContain('chartPanel');
    for (const intro of deployed) expect(playableIntro(intro)).toBe(intro);
  });

  it('drops a step whose visual no scene is registered for', () => {
    const thread = PAGE_INTROS.find((intro) => intro.id === 'thread')!;
    const [first, ...rest] = thread.steps;
    const withChart = { ...thread, steps: [first, { id: 'chart', visual: 'chartPanel' }, ...rest] as typeof thread.steps };
    expect(playableIntro(withChart)?.steps.map((step) => step.id)).toEqual(['filePanel', 'memory', 'share']);
    expect(playableIntro({ ...thread, steps: [{ id: 'x', visual: 'nowhere' }] })).toBeNull();
  });

  it('has nothing new to show', async () => {
    expect(ANNOUNCEMENTS).toEqual([]);
    render(withProvider('/chat'));
    await act(async () => {});
    expect(screen.getByTestId('phase').textContent).not.toBe('whatsNew');
  });
});
