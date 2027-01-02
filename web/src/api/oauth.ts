/**
 * Subscription sign-ins: the device flow ChatGPT and Grok share.
 *
 * Every refusal from these routes carries `{code, message, retryable}` in its
 * `error`, beside a plain `detail`; `readOAuthError` reads it, and the connect flows word each code
 * themselves rather than showing the server's sentence.
 */
import { api } from '@/api/client';
import type { PlanReading } from '@/api/model';
import { CLAUDE_CODE } from '@/lib/claudeCode';

/**
 * Every subscription, in the order they are offered: the provider it is saved
 * under, the short name its query key and copy (`modelAccess.<key>`) go by,
 * the name a connection row carries, its routes, and whether it says how much
 * of its plan is used.
 */
export const SUBSCRIPTIONS = [
  { provider: 'codex-oauth', key: 'codex', name: 'ChatGPT', path: '/api/v1/oauth/codex', usage: true },
  { provider: 'grok-oauth', key: 'grok', name: 'Grok', path: '/api/v1/oauth/grok', usage: false },
] as const;

/** Every plan a user signs in to, in the order they are offered: the
 *  subscriptions, with Claude Code after the first. */
export const SIGN_IN_PLANS = SUBSCRIPTIONS.flatMap((s, i) => (i === 0 ? [s.provider, CLAUDE_CODE] as const : [s.provider]));

export type Subscription = (typeof SUBSCRIPTIONS)[number];
export type SubscriptionProvider = Subscription['provider'];
export type SubscriptionKey = Subscription['key'];

function subscription(provider: SubscriptionProvider): Subscription {
  return SUBSCRIPTIONS.find((s) => s.provider === provider)!;
}

export function isSubscriptionProvider(provider: string): provider is SubscriptionProvider {
  return SUBSCRIPTIONS.some((s) => s.provider === provider);
}

export function subscriptionKey(provider: SubscriptionProvider): SubscriptionKey {
  return subscription(provider).key;
}

/** What the sign-in runs on, as its maker sells it: "ChatGPT Plus", or the
 *  account's name alone while the plan has none. */
export const planTitle = (provider: SubscriptionProvider, planName: string | null | undefined): string =>
  [subscription(provider).name, planName].filter(Boolean).join(' ');

export type ConnectionState = 'connected' | 'needs_reauth' | 'disconnected';

type ChatGPTChange =
  | { action: 'server'; computerId: string; accountId?: string | null; expectedRevision: string | null }
  | { action: 'prepare' | 'select' | 'logout' | 'remove'; computerId: string; method: 'codex' | 'official'; expectedAccount?: string; expectedRevision?: string | null };

export async function changeChatGPTComputer(
  change: ChatGPTChange,
): Promise<{ machine_id?: string; command?: string; revoked?: boolean }> {
  const path = '/api/v1/oauth/codex/relay';
  if (change.action === 'server') {
    await api.delete(path, {
      params: { computer_id: change.computerId, account_id: change.accountId, expected_revision: change.expectedRevision },
    });
    return {};
  }
  const { computerId, method, action, expectedAccount, expectedRevision } = change;
  const { data } = await api.post(path, {
    computer_id: computerId, action, method, expected_account: expectedAccount, expected_revision: expectedRevision,
  });
  return data;
}

export interface OAuthStatus {
  relay_enabled?: boolean;
  relay_revision?: string | null;
  relay_method?: 'official' | 'codex' | null;
  computer_id?: string | null;
  /** A connection is stored, whether or not it still works. */
  connected: boolean;
  /** Whether it still works: `needs_reauth` once its refresh was refused. */
  state: ConnectionState;
  account_id: string | null;
  email: string | null;
  plan_type: string | null;
  /** The plan's name after the account's ("Plus" of ChatGPT Plus); null for a
   *  code the server has no name for. */
  plan_name: string | null;
  expires_at: string | null;
  needs_reauth_at: string | null;
  last_error_code: string | null;
}

export interface DeviceCode {
  user_code: string;
  verification_url: string;
  /** The page arrives with the code already filled in, so the user only
   *  compares it rather than pasting it. */
  verification_url_has_code: boolean;
  /** Seconds between polls, as the provider asks. */
  interval: number;
  /** When the code stops working; null from a server that predates it. */
  expires_at: string | null;
}

export type DevicePollStatus = 'pending' | 'success' | 'denied' | 'expired';

export interface DevicePollResult {
  status: DevicePollStatus;
  /** Why a `denied` or `expired` ended, e.g. `no_pending_flow`. */
  code?: string;
  email?: string | null;
  plan_type?: string | null;
  account_id?: string | null;
}

export interface OAuthErrorDetail {
  code: string;
  message: string;
  /** Asking again (the same poll, the same pasted code) can succeed. */
  retryable: boolean;
  upstream_code?: string;
}

/** A status from an older server that sends only `connected`. */
function normalizeStatus(data: Partial<OAuthStatus> | null | undefined): OAuthStatus {
  const connected = data?.connected === true;
  return {
    ...(data?.relay_revision ? { relay_revision: data.relay_revision } : {}),
    ...(data?.relay_enabled ? { relay_enabled: true } : {}),
    ...(data?.relay_method ? { relay_method: data.relay_method } : {}),
    ...(data?.computer_id ? { computer_id: data.computer_id } : {}),
    connected,
    state: data?.state ?? (connected ? 'connected' : 'disconnected'),
    account_id: data?.account_id ?? null,
    email: data?.email ?? null,
    plan_type: data?.plan_type ?? null,
    plan_name: data?.plan_name ?? null,
    expires_at: data?.expires_at ?? null,
    needs_reauth_at: data?.needs_reauth_at ?? null,
    last_error_code: data?.last_error_code ?? null,
  };
}

export async function getOAuthStatus(provider: SubscriptionProvider): Promise<OAuthStatus> {
  const { data } = await api.get(`${subscription(provider).path}/status`);
  return normalizeStatus(data as Partial<OAuthStatus>);
}

/** A plan's use, and the account it was read for. */
export interface SubscriptionUsage extends PlanReading {
  account_id: string;
}

/** How much of the sign-in's plan is used, asked of the provider at no cost
 *  to the plan; null for one that does not say. */
export async function getSubscriptionUsage(provider: SubscriptionProvider): Promise<SubscriptionUsage | null> {
  const { data } = await api.get(`${subscription(provider).path}/usage`);
  return (data as SubscriptionUsage | null) ?? null;
}

export async function disconnectOAuth(provider: SubscriptionProvider): Promise<void> {
  await api.delete(subscription(provider).path);
}

export async function initiateDevice(provider: SubscriptionProvider): Promise<DeviceCode> {
  const { data } = await api.post(`${subscription(provider).path}/device/initiate`);
  const d = data as Partial<DeviceCode>;
  return {
    user_code: String(d.user_code ?? ''),
    verification_url: String(d.verification_url ?? ''),
    verification_url_has_code: d.verification_url_has_code === true,
    interval: typeof d.interval === 'number' && d.interval > 0 ? d.interval : 5,
    expires_at: typeof d.expires_at === 'string' ? d.expires_at : null,
  };
}

export async function pollDevice(provider: SubscriptionProvider): Promise<DevicePollResult> {
  const { data } = await api.post(`${subscription(provider).path}/device/poll`);
  const d = (data ?? {}) as Record<string, unknown>;
  // `status` is the contract; `success`/`pending` are what older servers sent.
  const status: DevicePollStatus =
    d.status === 'pending' || d.status === 'success' || d.status === 'denied' || d.status === 'expired'
      ? d.status
      : d.success === true
        ? 'success'
        : 'pending';
  return {
    status,
    ...(typeof d.code === 'string' ? { code: d.code } : {}),
    email: (d.email as string | null | undefined) ?? null,
    plan_type: (d.plan_type as string | null | undefined) ?? null,
    account_id: (d.account_id as string | null | undefined) ?? null,
  };
}

/** The coded detail of a refusal from these routes, or null for anything else
 *  (a dropped connection, a proxy's HTML page). */
export function readOAuthError(err: unknown): OAuthErrorDetail | null {
  const d = (err as { response?: { data?: { error?: Record<string, unknown> | null } } })?.response
    ?.data?.error;
  if (typeof d?.code !== 'string') return null;
  return {
    code: d.code,
    message: typeof d.message === 'string' ? d.message : '',
    retryable: d.retryable === true,
    ...(typeof d.upstream_code === 'string' ? { upstream_code: d.upstream_code } : {}),
  };
}
