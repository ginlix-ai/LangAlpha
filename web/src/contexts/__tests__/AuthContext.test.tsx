import React, { useEffect, type ReactElement } from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { render, screen, waitFor, act } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { queryKeys } from '@/lib/queryKeys';
import { registerAuthReset } from '@/lib/authResets';

// Enable platform auth code path (AuthProvider checks VITE_HOST_MODE)
// Must be set before the dynamic import below.
vi.stubEnv('VITE_HOST_MODE', 'platform');
vi.stubEnv('VITE_SUPABASE_URL', 'https://test.supabase.co');

// Mock supabase with a functional mock auth object
const mockGetSession = vi.fn().mockResolvedValue({ data: { session: null } });
const mockOnAuthStateChange = vi.fn().mockReturnValue({
  data: { subscription: { unsubscribe: vi.fn() } },
});

const mockSignUp = vi.fn().mockResolvedValue({ data: { user: null, session: null }, error: null });
const mockSignInWithOtp = vi.fn().mockResolvedValue({ data: { user: null, session: null }, error: null });
const mockResetPasswordForEmail = vi.fn().mockResolvedValue({ data: {}, error: null });
const mockResend = vi.fn().mockResolvedValue({ data: { user: null, session: null }, error: null });
const mockVerifyOtp = vi.fn().mockResolvedValue({ data: { user: null, session: null }, error: null });
const mockUpdateUser = vi.fn().mockResolvedValue({ data: { user: null }, error: null });
const mockGetUser = vi.fn();
const mockSignOut = vi.fn().mockResolvedValue({ error: null });

vi.mock('../../lib/supabase', () => ({
  supabase: {
    auth: {
      getSession: (...args: unknown[]) => mockGetSession(...args),
      onAuthStateChange: (...args: unknown[]) => mockOnAuthStateChange(...args),
      signInWithPassword: vi.fn(),
      signUp: (...args: unknown[]) => mockSignUp(...args),
      signInWithOAuth: vi.fn(),
      signOut: (...args: unknown[]) => mockSignOut(...args),
      getUser: (...args: unknown[]) => mockGetUser(...args),
      signInWithOtp: (...args: unknown[]) => mockSignInWithOtp(...args),
      resetPasswordForEmail: (...args: unknown[]) => mockResetPasswordForEmail(...args),
      resend: (...args: unknown[]) => mockResend(...args),
      verifyOtp: (...args: unknown[]) => mockVerifyOtp(...args),
      updateUser: (...args: unknown[]) => mockUpdateUser(...args),
    },
  },
}));

// The shared token cache. AuthContext owns the only onAuthStateChange
// subscription, so it is the only thing that can keep this current.
const mockPublishSession = vi.fn();
const mockAdopt = vi.fn((_: unknown) => true);
const mockClearAuthToken = vi.fn();
const mockGetAccessToken = vi.fn();
let mockGeneration = 0;

vi.mock('../../lib/authToken', () => ({
  publishSession: (...args: unknown[]) => mockPublishSession(...args),
  // The fenced adopter the two *async* reads go through. The real one captures
  // the signed-in user before the read and drops a reply that lands after it
  // changed; here it only has to record what was adopted.
  sessionAdopter: () => (session: unknown) => mockAdopt(session),
  clearAuthToken: () => mockClearAuthToken(),
  authGeneration: () => mockGeneration,
  getAccessToken: () => mockGetAccessToken(),
}));

// Whether the page was given up to another account, which the token cache decides.
let leaving = false;
let heardLeaving = () => {};
const mockLoad = vi.fn();
vi.mock('../../lib/accountSwitch', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../lib/accountSwitch')>()),
  subscribeLeaving: (listener: () => void) => {
    heardLeaving = listener;
    return () => {};
  },
  leavingForNextAccount: () => leaving,
  loadForNextAccount: () => mockLoad(),
}));

// The platform call a password change makes to sign connected apps out.
const mockApiPost = vi.fn();
vi.mock('@/api/client', () => ({
  api: { post: (...args: unknown[]) => mockApiPost(...args) },
}));

const mockClearDrafts = vi.fn();
const mockWhileReadingHeaders = vi.fn();
vi.mock('../../lib/composerDrafts', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../lib/composerDrafts')>()),
  composerDraftsClearer: async () => {
    mockWhileReadingHeaders();
    return mockClearDrafts;
  },
}));

// Spy on the module-level nav stores so we can assert sign-out resets them.
const mockResetNavPanelExpansion = vi.fn();
const mockResetStableNavOrder = vi.fn();
const mockResetSharedWorkspaceThreads = vi.fn();

vi.mock('@/pages/ChatAgent/components/navExpansionStore', () => ({
  resetNavPanelExpansion: () => mockResetNavPanelExpansion(),
}));
vi.mock('@/pages/ChatAgent/hooks/navOrderFreeze', () => ({
  resetStableNavOrder: () => mockResetStableNavOrder(),
}));
vi.mock('@/lib/navThreadsStore', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/lib/navThreadsStore')>()),
  resetSharedWorkspaceThreads: () => mockResetSharedWorkspaceThreads(),
}));

// Dynamic import so mocks and env stubs are applied first
const { AuthProvider, useAuth } = await import('../AuthContext');
const { AuthApiError } = await import('@supabase/supabase-js');
type AuthContextValue = ReturnType<typeof useAuth>;

function TestConsumer() {
  const auth = useAuth();
  return (
    <div>
      <span data-testid="userId">{auth.userId ?? 'none'}</span>
      <span data-testid="isLoggedIn">{String(auth.isLoggedIn)}</span>
      <span data-testid="isInitialized">{String(auth.isInitialized)}</span>
    </div>
  );
}

function renderWithQueryClient(ui: ReactElement) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  });
  return render(
    <QueryClientProvider client={queryClient}>{ui}</QueryClientProvider>
  );
}

describe('AuthContext', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockGetSession.mockResolvedValue({ data: { session: null } });
    mockOnAuthStateChange.mockReturnValue({
      data: { subscription: { unsubscribe: vi.fn() } },
    });
    mockApiPost.mockResolvedValue({ data: { revoked: 0 }, status: 200 });
  });

  describe('when no session exists', () => {
    it('shows isInitialized true and isLoggedIn false after bootstrap', async () => {
      renderWithQueryClient(
        <AuthProvider>
          <TestConsumer />
        </AuthProvider>
      );

      await waitFor(() =>
        expect(screen.getByTestId('isInitialized').textContent).toBe('true')
      );
      expect(screen.getByTestId('isLoggedIn').textContent).toBe('false');
      expect(screen.getByTestId('userId').textContent).toBe('none');
    });
  });

  describe('when a session exists', () => {
    it('shows isLoggedIn true and exposes userId', async () => {
      mockGetSession.mockResolvedValue({
        data: {
          session: {
            user: { id: 'user-abc' },
            access_token: 'tok-123',
          },
        },
      });

      renderWithQueryClient(
        <AuthProvider>
          <TestConsumer />
        </AuthProvider>
      );

      await waitFor(() =>
        expect(screen.getByTestId('isLoggedIn').textContent).toBe('true')
      );
      expect(screen.getByTestId('userId').textContent).toBe('user-abc');
    });
  });

  describe('useAuth', () => {
    it('throws when used outside AuthProvider', () => {
      function BadConsumer() {
        useAuth();
        return null;
      }

      const spy = vi.spyOn(console, 'error').mockImplementation(() => {});
      expect(() => render(<BadConsumer />)).toThrow(
        'useAuth must be used within AuthProvider'
      );
      spy.mockRestore();
    });
  });

  describe('email-flow methods', () => {
    // Capture the context value so the wrappers can be called directly.
    let auth: AuthContextValue;
    function Capture() {
      auth = useAuth();
      return null;
    }

    const CONFIRM_URL = window.location.origin + '/auth/confirm';
    const RESET_URL = window.location.origin + '/reset-password';

    beforeEach(async () => {
      renderWithQueryClient(
        <AuthProvider>
          <Capture />
        </AuthProvider>
      );
      await waitFor(() => expect(auth?.isInitialized).toBe(true));
    });

    it('signupWithEmail passes emailRedirectTo to the confirm route', async () => {
      await auth.signupWithEmail('a@b.co', 'secret123', 'Alice');
      expect(mockSignUp).toHaveBeenCalledWith({
        email: 'a@b.co',
        password: 'secret123',
        options: { data: { name: 'Alice' }, emailRedirectTo: CONFIRM_URL },
      });
    });

    it('sendMagicLink creates accounts and redirects to the confirm route', async () => {
      await auth.sendMagicLink('a@b.co');
      expect(mockSignInWithOtp).toHaveBeenCalledWith({
        email: 'a@b.co',
        options: { shouldCreateUser: true, emailRedirectTo: CONFIRM_URL },
      });
    });

    it('sendPasswordReset lands recovery links on the reset form', async () => {
      await auth.sendPasswordReset('a@b.co');
      expect(mockResetPasswordForEmail).toHaveBeenCalledWith('a@b.co', {
        redirectTo: RESET_URL,
      });
    });

    it('resendConfirmation re-sends the signup email', async () => {
      await auth.resendConfirmation('a@b.co');
      expect(mockResend).toHaveBeenCalledWith({
        type: 'signup',
        email: 'a@b.co',
        options: { emailRedirectTo: CONFIRM_URL },
      });
    });

    it('verifyEmailOtp forwards the token hash and type', async () => {
      await auth.verifyEmailOtp('hash-123', 'recovery');
      expect(mockVerifyOtp).toHaveBeenCalledWith({ token_hash: 'hash-123', type: 'recovery' });
    });

    it('updatePassword forwards the new password', async () => {
      await auth.updatePassword('newpass123');
      expect(mockUpdateUser).toHaveBeenCalledWith({ password: 'newpass123' });
    });

    it('updatePassword signs connected apps out once the password is changed', async () => {
      await auth.updatePassword('newpass123');
      expect(mockApiPost).toHaveBeenCalledWith('/api/auth/connected-apps/revoke-all');
    });

    it('a refused password change leaves connected apps alone', async () => {
      const refused = { data: { user: null }, error: { message: 'Password is too weak' } };
      mockUpdateUser.mockResolvedValueOnce(refused);
      await expect(auth.updatePassword('weak')).resolves.toBe(refused);
      expect(mockApiPost).not.toHaveBeenCalled();
    });

    it('the password change neither waits on nor fails with the sign-out', async () => {
      const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
      const changed = { data: { user: null }, error: null };

      mockApiPost.mockReturnValueOnce(new Promise(() => {}));
      await expect(auth.updatePassword('newpass123')).resolves.toEqual(changed);

      mockApiPost.mockRejectedValueOnce(new Error('Network Error'));
      await expect(auth.updatePassword('newpass123')).resolves.toEqual(changed);
      await waitFor(() => expect(warn).toHaveBeenCalled());
      warn.mockRestore();
    });
  });

  describe('onAuthStateChange subscription', () => {
    // Regression: the module-level nav stores live on globalThis and survive
    // logout (no page reload), so they must be reset on sign-out or one user's
    // folders/thread lists leak into the next user's session on a shared tab.
    it('resets the module-level nav stores on sign-out', async () => {
      renderWithQueryClient(
        <AuthProvider>
          <TestConsumer />
        </AuthProvider>
      );

      await waitFor(() => expect(mockOnAuthStateChange).toHaveBeenCalled());

      const handler = mockOnAuthStateChange.mock.calls[0][0] as (
        event: string,
        session: unknown,
      ) => void;
      // Wrap in act(): the handler drives AuthProvider state updates, which
      // React 19 warns about if flushed outside an act() boundary.
      await act(async () => {
        handler('SIGNED_OUT', null);
      });

      expect(mockResetNavPanelExpansion).toHaveBeenCalledTimes(1);
      expect(mockResetStableNavOrder).toHaveBeenCalledTimes(1);
      expect(mockResetSharedWorkspaceThreads).toHaveBeenCalledTimes(1);
    });
  });

  // Regression #379: reading the session per outbound request turned one page
  // load into ~20 network refreshes, which exhausts Supabase's per-IP token
  // budget and ends in a forced sign-out. The cache is only correct if this
  // context keeps feeding it.
  describe('shared token cache', () => {
    const session = { user: { id: 'user-abc' }, access_token: 'tok-123', expires_at: 4102444800 };

    async function renderAndGetHandler() {
      renderWithQueryClient(
        <AuthProvider>
          <TestConsumer />
        </AuthProvider>
      );
      await waitFor(() => expect(mockOnAuthStateChange).toHaveBeenCalled());
      return mockOnAuthStateChange.mock.calls[0][0] as (
        event: string,
        session: unknown,
      ) => void;
    }

    it('adopts the session synchronously, before the callback yields', async () => {
      // The callback runs under an exclusive lock, so it must stay non-async.
      // Asserting without awaiting is what pins that.
      const handler = await renderAndGetHandler();
      mockPublishSession.mockClear();

      act(() => {
        handler('TOKEN_REFRESHED', session);
      });

      expect(mockPublishSession).toHaveBeenCalledWith(session);
    });

    it('adopts the bootstrap session through the fence, not around it', async () => {
      // The bootstrap read is async, so a cross-tab sign-out can land between
      // the request and the handler. Publishing straight into the cache there
      // would put the departed user's token back and send every request after
      // it out as them, which is what `sessionAdopter` is for.
      mockGetSession.mockResolvedValue({ data: { session } });

      renderWithQueryClient(
        <AuthProvider>
          <TestConsumer />
        </AuthProvider>
      );

      await waitFor(() => expect(mockAdopt).toHaveBeenCalledWith(session));
      expect(mockPublishSession).not.toHaveBeenCalledWith(session);
    });

    it('keeps the account that signed in while the first read was out', async () => {
      let answer: (v: unknown) => void = () => {};
      mockGetSession.mockReturnValue(new Promise((resolve) => { answer = resolve; }));
      mockAdopt.mockReturnValueOnce(false);
      renderWithQueryClient(<AuthProvider><TestConsumer /></AuthProvider>);
      const handler = mockOnAuthStateChange.mock.calls[0][0] as (event: string, session: unknown) => void;
      await act(async () => handler('INITIAL_SESSION', { user: { id: 'b' }, access_token: 'b' }));
      await act(async () => answer({ data: { session: { user: { id: 'a' }, access_token: 'a' } } }));
      expect(screen.getByTestId('isInitialized').textContent).toBe('true');
      expect(screen.getByTestId('userId').textContent).toBe('b');
    });

    it('syncs each account that signs in, and drops an answer for the one that left', async () => {
      const answers: Record<string, (row: object) => void> = {};
      vi.stubGlobal('fetch', vi.fn((_url: string, init: { headers: { Authorization: string } }) => new Promise((resolve) => {
        answers[init.headers.Authorization] = (preferences) => resolve({ ok: true, json: async () => ({ preferences }) });
      })));
      const queryClient = new QueryClient();
      render(<QueryClientProvider client={queryClient}><AuthProvider><TestConsumer /></AuthProvider></QueryClientProvider>);
      await waitFor(() => expect(mockOnAuthStateChange).toHaveBeenCalled());
      const handler = mockOnAuthStateChange.mock.calls[0][0] as (event: string, session: unknown) => void;
      const signIn = (id: string) => act(async () => {
        mockGeneration += 1;
        handler('SIGNED_IN', { user: { id }, access_token: id });
      });
      await signIn('a');
      await signIn('b');
      await act(async () => answers['Bearer b']({ of: 'b' }));
      await act(async () => answers['Bearer a']({ of: 'a' }));
      expect(queryClient.getQueryData(queryKeys.user.preferences())).toEqual({ of: 'b' });
      vi.unstubAllGlobals();
    });

    it('takes everything down, then loads the page, once another account has it', async () => {
      const order: string[] = [];
      const Editor = () => {
        useEffect(() => () => void order.push('closed'), []);
        return <p>open</p>;
      };
      mockLoad.mockImplementation(() => order.push('load'));
      registerAuthReset(() => void order.push('reset'));
      renderWithQueryClient(<AuthProvider><Editor /></AuthProvider>);
      expect(screen.getByText('open')).toBeTruthy();

      leaving = true;
      act(() => heardLeaving());
      leaving = false;

      expect(screen.queryByText('open')).toBeNull();
      expect(order).toEqual(['closed', 'reset', 'load']);
    });

    it('wipes the cache on sign-out', async () => {
      const handler = await renderAndGetHandler();

      await act(async () => {
        handler('SIGNED_OUT', null);
      });

      expect(mockClearAuthToken).toHaveBeenCalledTimes(1);
    });
  });

  describe('logging out', () => {
    const down = { error: new AuthApiError('down', 503, undefined) };
    const as = (id: string) => ({ user: { id }, access_token: `tok-${id}`, expires_at: 4102444800 });
    let auth: AuthContextValue;
    let emit: (event: string, session: unknown) => void;
    let queryClient: QueryClient;
    function Capture() {
      auth = useAuth();
      return null;
    }

    beforeEach(async () => {
      queryClient = new QueryClient();
      render(
        <QueryClientProvider client={queryClient}>
          <AuthProvider>
            <Capture />
          </AuthProvider>
        </QueryClientProvider>
      );
      await waitFor(() => expect(auth?.isInitialized).toBe(true));
      const handler = mockOnAuthStateChange.mock.calls[0][0] as typeof emit;
      emit = (event, session) => act(() => {
        mockGeneration += 1;
        handler(event, session);
      });
      emit('INITIAL_SESSION', as('a'));
    });

    it('signs out every device, and clears the drafts as the session goes', async () => {
      mockSignOut.mockImplementationOnce(async () => {
        expect(mockClearDrafts).not.toHaveBeenCalled();
        emit('SIGNED_OUT', null);
        return { error: null };
      });
      await auth.logout();
      expect(mockSignOut.mock.calls).toEqual([[]]);
      expect(mockClearDrafts).toHaveBeenCalledTimes(1);
    });

    it('still leaves this device when the server cannot be reached', async () => {
      mockSignOut.mockResolvedValueOnce(down).mockImplementationOnce(async () => {
        emit('SIGNED_OUT', null);
        return down;
      });
      await auth.logout();
      expect(mockSignOut.mock.calls).toEqual([[], [{ scope: 'local' }]]);
      expect(mockClearDrafts).toHaveBeenCalledTimes(1);
    });

    it('leaves alone an account that came in while the server was failing', async () => {
      mockSignOut.mockImplementationOnce(async () => {
        emit('SIGNED_IN', as('b'));
        return down;
      });
      await auth.logout();
      expect(mockSignOut).toHaveBeenCalledTimes(1);
      // Nor does that account's own lapsed session clear what the first one left.
      emit('SIGNED_OUT', null);
      expect(mockClearDrafts).not.toHaveBeenCalled();
    });

    it('clears the drafts of a session refused on the way out', async () => {
      mockWhileReadingHeaders.mockImplementationOnce(() => emit('SIGNED_OUT', null));
      await auth.logout();
      expect(mockSignOut).not.toHaveBeenCalled();
      expect(mockClearDrafts).toHaveBeenCalledTimes(1);
    });

    it('stops when another account came in before it could sign anyone out', async () => {
      mockWhileReadingHeaders.mockImplementationOnce(() => emit('SIGNED_IN', as('b')));
      await auth.logout();
      expect(mockSignOut).not.toHaveBeenCalled();
      expect(mockClearDrafts).not.toHaveBeenCalled();
    });

    it('touches nothing of the next account when the server answers late', async () => {
      let answer: (value: typeof down) => void = () => {};
      mockSignOut.mockResolvedValueOnce(down).mockImplementationOnce(() => {
        emit('SIGNED_OUT', null);
        return new Promise((resolve) => (answer = resolve));
      });
      const done = auth.logout();
      await waitFor(() => expect(mockClearDrafts).toHaveBeenCalledTimes(1));
      emit('SIGNED_IN', as('b'));
      queryClient.setQueryData(['b'], 'kept');
      answer(down);
      await done;
      expect(queryClient.getQueryData(['b'])).toBe('kept');
      expect(mockClearDrafts).toHaveBeenCalledTimes(1);
    });
  });

  describe('rechecking the session when the portal says it is signed out', () => {
    let auth: AuthContextValue;
    function Capture() {
      auth = useAuth();
      return null;
    }
    const refused = () => ({ data: { user: null }, error: new AuthApiError('JWT is invalid', 401, 'bad_jwt') });

    async function mount() {
      renderWithQueryClient(
        <AuthProvider>
          <Capture />
        </AuthProvider>
      );
      await waitFor(() => expect(auth?.isInitialized).toBe(true));
      mockSignOut.mockClear();
    }

    it('signs the refused session out, locally', async () => {
      mockGetAccessToken.mockResolvedValue('old');
      mockGetUser.mockResolvedValue(refused());
      await mount();

      await expect(auth.recheckSession()).resolves.toBe(false);
      expect(mockGetUser).toHaveBeenCalledWith('old');
      expect(mockSignOut).toHaveBeenCalledWith({ scope: 'local' });
    });

    it('keeps a session saved while the check was out', async () => {
      // The same user signing in again in another tab does not move the
      // generation, so only the token tells the two sessions apart.
      mockGetAccessToken.mockResolvedValue('old');
      mockGetUser.mockImplementation(async () => {
        mockGetAccessToken.mockResolvedValue('new');
        return refused();
      });
      await mount();

      await expect(auth.recheckSession()).resolves.toBe(true);
      expect(mockSignOut).not.toHaveBeenCalled();
    });

    it('keeps the session of another account its last read found', async () => {
      mockGetAccessToken.mockResolvedValueOnce('old').mockImplementationOnce(async () => {
        mockGeneration += 1;
        return null;
      });
      mockGetUser.mockResolvedValue(refused());
      await mount();

      await expect(auth.recheckSession()).resolves.toBe(true);
      expect(mockSignOut).not.toHaveBeenCalled();
    });
  });
});
