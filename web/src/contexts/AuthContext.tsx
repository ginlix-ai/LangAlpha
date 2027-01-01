import React, { createContext, useContext, useState, useEffect, useCallback, useRef, useSyncExternalStore } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { supabase } from '../lib/supabase';
import { publishSession, sessionAdopter, clearAuthToken, authGeneration, getAccessToken } from '../lib/authToken';
import { leavingForNextAccount, loadForNextAccount, signInHere, subscribeLeaving } from '../lib/accountSwitch';
import { setSentryUser } from '../lib/sentry';
import { trackRequest } from '../lib/reloadHolds';
import { queryKeys } from '../lib/queryKeys';
import { AUTH_BROADCAST_CHANNEL, OAUTH_POPUP_WINDOW_NAME, OAUTH_POPUP_FEATURES } from '../lib/oauthPopup';
import { resetNavPanelExpansion } from '@/pages/ChatAgent/components/navExpansionStore';
import { resetStableNavOrder } from '@/pages/ChatAgent/hooks/navOrderFreeze';
import { resetSharedWorkspaceThreads } from '@/lib/navThreadsStore';
import { runAuthResets } from '../lib/authResets';
import { composerDraftsClearer } from '../lib/composerDrafts';
import { detectedTimezone } from '@/lib/deviceTimezone';
import { revokeAllConnectedApps } from '@/api/connectedApps';

import type {
  AuthError,
  AuthOtpResponse,
  AuthResponse,
  EmailOtpType,
  OAuthResponse,
  Provider,
  Session,
  UserResponse,
} from '@supabase/supabase-js';
import { isAuthApiError, isAuthSessionMissingError } from '@supabase/supabase-js';

export interface AuthContextValue {
  userId: string | null;
  isInitialized: boolean;
  isLoggedIn: boolean;
  loginWithEmail: (email: string, password: string) => Promise<AuthResponse | void>;
  signupWithEmail: (email: string, password: string, name: string) => Promise<AuthResponse | void>;
  loginWithProvider: (provider: Provider) => Promise<OAuthResponse | void>;
  logout: () => Promise<void>;
  /** Emails a magic sign-in link; creates the account if the email is new. */
  sendMagicLink: (email: string) => Promise<AuthOtpResponse | void>;
  /** Emails a password-recovery link. */
  sendPasswordReset: (email: string) => Promise<{ data: object | null; error: AuthError | null } | void>;
  /** Re-sends the signup confirmation email (server-limited to one per 60s). */
  resendConfirmation: (email: string) => Promise<AuthOtpResponse | void>;
  /** Verifies a token_hash from an email link, establishing a session. */
  verifyEmailOtp: (tokenHash: string, type: EmailOtpType) => Promise<AuthResponse | void>;
  /** Sets a new password on the current (e.g. recovery) session. */
  updatePassword: (password: string) => Promise<UserResponse | void>;
  /** Asks the auth server whether this session still holds, for when another
   *  app on the shared cookie says it found none. A session the server no
   *  longer knows is signed out here, which sends the shell to sign-in; true
   *  while it holds or the server cannot be asked. */
  recheckSession: () => Promise<boolean>;
}

const AuthContext = createContext<AuthContextValue | null>(null);

/** The auth server's codes for a session it no longer honours. */
const SESSION_REFUSED = new Set(['session_not_found', 'user_not_found', 'user_banned', 'bad_jwt']);

import { isPlatformMode } from '@/config/hostMode';
import { LOCAL_USER_ID } from '@/config/localUser';
import { withShellReturn } from '../lib/desktopAuthHandoff';

const baseURL = (import.meta.env.VITE_API_BASE_URL as string) ?? '';

/**
 * Static provider value used when Supabase auth is disabled.
 * Presents the app as permanently logged-in with a local-dev identity.
 */
const _localDevValue: AuthContextValue = {
  userId: LOCAL_USER_ID,
  isInitialized: true,
  isLoggedIn: true,
  loginWithEmail: () => Promise.resolve(),
  signupWithEmail: () => Promise.resolve(),
  loginWithProvider: () => Promise.resolve(),
  logout: () => Promise.resolve(),
  sendMagicLink: () => Promise.resolve(),
  sendPasswordReset: () => Promise.resolve(),
  resendConfirmation: () => Promise.resolve(),
  verifyEmailOtp: () => Promise.resolve(),
  updatePassword: () => Promise.resolve(),
  recheckSession: () => Promise.resolve(true),
};

// Landing routes for Supabase email links. Both must be in the Supabase
// redirect-URL allow-list. Recovery links land directly on the reset form:
// the PKCE `?code=` a default email template produces is auto-exchanged and
// stripped from the URL before any component can read it, so the landing
// path is the only reliable carrier of the "reset password" intent.
// `withShellReturn` marks these when this window is the desktop app, so the
// browser that opens the mail passes the link back instead of redeeming it and
// stranding the app on "check your inbox".
const emailConfirmUrl = () => withShellReturn(window.location.origin + '/auth/confirm');
const passwordResetUrl = () => withShellReturn(window.location.origin + '/reset-password');

export function AuthProvider({ children }: { children: React.ReactNode }) {
  // Skip all Supabase logic in OSS mode. `supabase` is checked separately
  // because it keys on the two Supabase env vars, not on the host mode: a
  // platform build with those unset still has no client to talk to.
  if (!isPlatformMode || !supabase) {
    // Say so loudly in that second case. The fallback renders a signed-in
    // local-dev UI, which for a platform build is a misconfiguration wearing a
    // working app's face: requests go out unauthenticated and the backend
    // rejects them, with nothing on screen to explain why.
    if (isPlatformMode) {
      console.error(
        '[auth] VITE_HOST_MODE=platform but VITE_SUPABASE_URL/_KEY are unset, '
        + 'so there is no auth client. Falling back to the local-dev context; '
        + 'every authenticated request will be rejected.',
      );
    }
    return <AuthContext value={_localDevValue}>{children}</AuthContext>;
  }

  return <SupabaseAuthProvider>{children}</SupabaseAuthProvider>;
}

// Module-level — deduplicates concurrent syncUser calls within the same tab
let _sync: { account: number; done: Promise<void> } | null = null;

/** Inner provider that uses hooks — only rendered when Supabase auth is enabled. */
function SupabaseAuthProvider({ children }: { children: React.ReactNode }) {
  // supabase is guaranteed non-null here: AuthProvider checks it before
  // rendering this component.
  const sb = supabase!;
  const [session, setSession] = useState<Session | null>(null);
  const [isInitialized, setIsInitialized] = useState(false);
  // Tracks the signed-in user across auth events so an account switch (e.g.
  // an email link for account B opened while A is logged in) can be detected.
  const lastUserIdRef = useRef<string | null>(null);
  // Clears the drafts of whoever asked to log out, once they are signed out.
  const clearDraftsRef = useRef<(() => void) | null>(null);
  const queryClient = useQueryClient();

  /** Sync user on actual sign-in: create/migrate + backfill fields. Seed React Query cache. */
  const syncUser = useCallback(async (sess: Session) => {
    if (!sess) return;
    // The next account to come in does its own, and a late answer is not its.
    const account = authGeneration();
    if (_sync?.account === account) return _sync.done;
    const done = (async () => {
      // Outside the API client, so the stale-build reload a section switch
      // takes would not wait for it, and a load after sign-in does not sync.
      const settle = trackRequest(account);
      try {
        const token = sess.access_token;
        const meta = sess.user?.user_metadata ?? {};
        const res = await fetch(`${baseURL}/api/v1/auth/sync`, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            email: sess.user?.email,
            name: meta.name || meta.full_name || null,
            avatar_url: meta.avatar_url || null,
            timezone: detectedTimezone(),
            // `locale` deliberately omitted — only the Settings dropdown
            // writes it. The frontend detector reads browser locale on cold
            // load. See `useSyncUserLocale`.
          }),
        });
        if (res.ok) {
          const data = await res.json();
          // Seed preferences cache (auth/sync is authoritative for these).
          // Do NOT seed user.me() here — auth/sync omits fields like
          // access_tier, and seeding would overwrite the correct value
          // from the GET /users/me fetch already in-flight (triggered
          // by invalidateQueries in the getSession() handler).
          if (data.preferences !== undefined && account === authGeneration()) {
            queryClient.setQueryData(queryKeys.user.preferences(), data.preferences ?? null);
          }
        }
      } catch (err) {
        console.error('[auth] syncUser failed:', err);
      } finally {
        settle();
        if (_sync?.account === account) _sync = null;
      }
    })();
    _sync = { account, done };
    return done;
  }, [queryClient]);

  // Another account took over: nothing below renders any more, and once it has
  // all unmounted the page loads again. In that order, so the editors' "leave
  // this page?" has gone with them and nobody is asked about the last account's
  // edit; the resets drop what an editor kept as it closed, which would ask too.
  const takenOver = useSyncExternalStore(subscribeLeaving, leavingForNextAccount);
  useEffect(() => {
    if (!takenOver) return;
    // These two keep something in the browser, which a load would not clear.
    resetNavPanelExpansion();
    runAuthResets();
    loadForNextAccount();
  }, [takenOver]);

  // Bootstrap: read existing session and listen for auth changes.
  useEffect(() => {
    // Fenced, because this read is async: a cross-tab sign-out landing between
    // the request and this handler must not put the departed user's token back.
    const adopt = sessionAdopter();
    sb.auth.getSession().then(({ data: { session: sess } }) => {
      if (adopt(sess)) {
        setSession(sess);
        // Trigger background refetch of user data via React Query
        if (sess) queryClient.invalidateQueries({ queryKey: queryKeys.user.all });
      }
      setIsInitialized(true);
    }).catch((err) => {
      // A corrupt/undecryptable session cookie can reject here — surface it but
      // still initialize so the app renders the login screen instead of wedging.
      console.error('[auth] getSession bootstrap failed:', err);
      setIsInitialized(true);
    });

    const {
      data: { subscription },
    } = sb.auth.onAuthStateChange((event, sess) => {
      // First, and synchronously: every event that carries a session is the
      // freshest token we will be told about, including TOKEN_REFRESHED from
      // auth-js's own background timer. This callback must stay non-async: it
      // runs under an exclusive lock and an async one can deadlock across tabs.
      publishSession(sess);
      if (leavingForNextAccount()) return;
      // Before the next render, so an error in the next account's first render,
      // or the signed-out one's, is not filed under the account that left.
      setSentryUser(sess?.user?.id ?? null);
      // An email link's sign-in takes another account in place, and must not
      // render the new user against the old user's cached data.
      if (sess?.user && lastUserIdRef.current && sess.user.id !== lastUserIdRef.current) {
        queryClient.clear();
        resetNavPanelExpansion();
        resetStableNavOrder();
        resetSharedWorkspaceThreads();
        runAuthResets();
        clearDraftsRef.current = null;
      }
      lastUserIdRef.current = sess?.user?.id ?? null;
      setSession(sess);
      if (sess) {
        if (event === 'SIGNED_IN') {
          syncUser(sess);  // Full sync only on actual login
        } else if (event === 'INITIAL_SESSION' || event === 'TOKEN_REFRESHED') {
          // INITIAL_SESSION: getSession() above already triggers invalidation
          // TOKEN_REFRESHED: no backend call needed
        } else {
          queryClient.invalidateQueries({ queryKey: queryKeys.user.all });
        }
      } else {
        // Logged out — wipe all cached data
        queryClient.clear();
        // Module-level nav stores live on globalThis (no page reload on logout),
        // so they'd otherwise leak one user's folders/thread lists into the next
        // user's session on a shared tab. Reset them on every sign-out.
        resetNavPanelExpansion();
        resetStableNavOrder();
        resetSharedWorkspaceThreads();
        runAuthResets();
        clearAuthToken();
        // Here and not after signOut() resolves: a local one waits on the
        // server after this, long enough for the next account to come in.
        clearDraftsRef.current?.();
        clearDraftsRef.current = null;
      }
    });

    return () => subscription.unsubscribe();
  }, [sb, syncUser, queryClient]);

  const loginWithEmail = useCallback(
    (email: string, password: string) => sb.auth.signInWithPassword({ email, password }),
    [sb.auth]
  );

  const signupWithEmail = useCallback(
    (email: string, password: string, name: string) =>
      sb.auth.signUp({
        email,
        password,
        options: { data: { name }, emailRedirectTo: emailConfirmUrl() },
      }),
    [sb.auth]
  );

  const sendMagicLink = useCallback(
    (email: string) =>
      sb.auth.signInWithOtp({
        email,
        options: { shouldCreateUser: true, emailRedirectTo: emailConfirmUrl() },
      }),
    [sb.auth]
  );

  const sendPasswordReset = useCallback(
    (email: string) => sb.auth.resetPasswordForEmail(email, { redirectTo: passwordResetUrl() }),
    [sb.auth]
  );

  const resendConfirmation = useCallback(
    (email: string) =>
      sb.auth.resend({ type: 'signup', email, options: { emailRedirectTo: emailConfirmUrl() } }),
    [sb.auth]
  );

  const verifyEmailOtp = useCallback(
    (tokenHash: string, type: EmailOtpType) =>
      signInHere(() => sb.auth.verifyOtp({ token_hash: tokenHash, type })),
    [sb.auth]
  );

  const updatePassword = useCallback(
    async (password: string) => {
      const result = await sb.auth.updateUser({ password });
      // Outside apps keep their access through a password change unless told
      // otherwise, so whoever connected one with the old password would too.
      if (!result.error) revokeAllConnectedApps();
      return result;
    },
    [sb.auth]
  );

  const loginWithProvider = useCallback(
    async (provider: Provider) => {
      // Pop OAuth into a sized child window. Opening synchronously in the click
      // handler preserves the user-gesture so popup blockers don't fire; doing
      // it as a popup sidesteps the browsers/extensions that re-target a plain
      // window.location.href on cross-origin nav into a brand-new tab.
      const popup = window.open('about:blank', OAUTH_POPUP_WINDOW_NAME, OAUTH_POPUP_FEATURES);

      const result = await sb.auth.signInWithOAuth({
        provider,
        options: {
          redirectTo: window.location.origin + '/callback',
          skipBrowserRedirect: true,
        },
      });

      const url = result.data?.url;
      if (popup && url) {
        popup.location.href = url;
      } else if (url) {
        // Popup was blocked — fall back to same-tab navigation.
        window.location.href = url;
      } else if (popup) {
        // No auth URL came back — don't strand a blank popup.
        popup.close();
      }
      return result;
    },
    [sb.auth]
  );

  // The popup writes the session cookie then broadcasts here. Manually re-read
  // the session because cookie writes don't trigger storage events the way
  // localStorage would, so the opener's onAuthStateChange stays silent until
  // we ask.
  useEffect(() => {
    if (typeof BroadcastChannel === 'undefined') return;
    const channel = new BroadcastChannel(AUTH_BROADCAST_CHANNEL);
    const onMessage = (event: MessageEvent) => {
      if (event.data?.type === 'oauth-complete') {
        // Adopt the token here too: this is the one sign-in path that reaches
        // us without an auth event, so the cache would otherwise stay empty.
        const adopt = sessionAdopter();
        // A rejection here is survivable and must stay unhandled-free: the
        // popup has already written the cookie, so the next read picks the
        // session up even if this one could not.
        sb.auth.getSession().then(({ data }) => adopt(data.session)).catch(() => {});
      }
    };
    channel.addEventListener('message', onMessage);
    return () => {
      channel.removeEventListener('message', onMessage);
      channel.close();
    };
  }, [sb]);

  const logout = useCallback(async () => {
    // Taken while the user is still known, whose drafts these are. Only here,
    // on a sign-out the user asked for: a session that lapses keeps them for
    // the same user's return.
    const leaving = authGeneration();
    const clearDrafts = await composerDraftsClearer();
    // The client signs out whatever session is stored when it is asked, so an
    // account that came in meanwhile, from another tab, must stop this.
    if (leaving !== authGeneration()) {
      // Or nobody did: the session was refused as it was read, which signed
      // them out before the drafts could be waiting on it.
      if (!lastUserIdRef.current) clearDrafts();
      return;
    }
    clearDraftsRef.current = clearDrafts;
    const { error } = await sb.auth.signOut();
    // The server never heard it, so the client keeps this session. Whoever
    // asked to log out still leaves this device, which needs no server.
    if (error && leaving === authGeneration()) await sb.auth.signOut({ scope: 'local' });
  }, [sb.auth]);

  // One check at a time: the portal may say it again while one is asking. Not
  // shared across a change of user, whose session the earlier check never saw.
  const recheckInFlight = useRef<{ generation: number; done: Promise<boolean> } | null>(null);
  const recheckSession = useCallback(() => {
    const started = authGeneration();
    if (recheckInFlight.current?.generation === started) return recheckInFlight.current.done;
    const done: Promise<boolean> = (async () => {
      // Through the token cache, as every token is read: `getSession()`
      // would refresh past its single flight and cool-off.
      const checked = await getAccessToken();
      const { data, error } = await sb.auth.getUser(checked ?? undefined);
      if (data.user) return true;
      // Only the auth server refusing this session ends it. A network failure,
      // or a 401 from something in front of it, says nothing about it.
      const refused = isAuthSessionMissingError(error)
        || (isAuthApiError(error) && SESSION_REFUSED.has(error.code ?? ''));
      if (!refused || started !== authGeneration()) return true;
      // A session saved meanwhile, a refresh or the same user signing in
      // again in another tab, is one this did not check: only the refused
      // token is signed out. The generation moves only with the user.
      const current = await getAccessToken();
      // That read can also be what finds another account's, and answers null.
      if (started !== authGeneration() || (current !== null && current !== checked)) return true;
      // Local only, as a lapsed session ends: the drafts stay for this user's return.
      await sb.auth.signOut({ scope: 'local' });
      return false;
    })().finally(() => {
      if (recheckInFlight.current?.done === done) recheckInFlight.current = null;
    });
    recheckInFlight.current = { generation: started, done };
    return done;
  }, [sb.auth]);

  const value: AuthContextValue = {
    userId: session?.user?.id ?? null,
    isInitialized,
    isLoggedIn: !!session,
    loginWithEmail,
    signupWithEmail,
    loginWithProvider,
    logout,
    sendMagicLink,
    sendPasswordReset,
    resendConfirmation,
    verifyEmailOtp,
    updatePassword,
    recheckSession,
  };

  return <AuthContext value={value}>{takenOver ? null : children}</AuthContext>;
}

// eslint-disable-next-line react-refresh/only-export-components
export function useAuth(): AuthContextValue {
  const ctx = useContext(AuthContext);
  if (!ctx) throw new Error('useAuth must be used within AuthProvider');
  return ctx;
}
