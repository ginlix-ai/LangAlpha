import { type ReactNode, useCallback, useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { type OAuthStatus, readOAuthError } from '@/api/oauth';
import { DropdownMenu, DropdownMenuContent, DropdownMenuItem, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { SubscriptionBefore } from '@/components/modelAccess/SubscriptionBefore';
import { CopyButton } from '@/components/modelAccess/parts';
import { toast } from '@/components/ui/use-toast';
import { Button } from '@/components/ui/button';
import { useOAuthStatus } from '@/hooks/useConfiguredProviders';
import { authSessionCheck } from '@/lib/authResets';
import { desktop } from '@/lib/desktop';
import { useThisMac } from '@/pages/ChatAgent/hooks/useRemoteControl';
import { useChatGPTConnection } from '@/hooks/useModelAccessActions';
import { ComputerSelect } from '@/pages/ChatAgent/components/ComputerSelect';
import { useComputers } from '@/pages/ChatAgent/hooks/useComputers';
import { liveComputers } from '@/pages/ChatAgent/utils/computerStatus';

// The provider list, sign-in and Manage all share the same shell.
export const SUBSCRIPTION_DIALOG_HEIGHT = 608;

type Props = {
  /** The server's device flow, only when signing in for the first time or reconnecting. */
  children?: ReactNode;
  /** Saved models belong to the current route only, never a pending sign-in. */
  management?: ReactNode;
  removalOnly?: boolean;
  onConnected?: () => void;
};

export function ChatGPTComputer({ children, management, onConnected, removalOnly }: Props) {
  const { data: status } = useOAuthStatus('codex-oauth');
  if (!status?.relay_enabled && !status?.computer_id) return management ?? children;
  const active = status.computer_id ?? '';
  const route = active && status.relay_method === 'codex' ? 'codex:' + active : active;
  // A server sign-in refreshes its own account before DeviceConnect finishes.
  // Keep it mounted.
  const key = active ? JSON.stringify([route, status.account_id]) : 'server';
  return (
    <Location key={key} active={route} status={status}
      management={management} removalOnly={removalOnly} onConnected={onConnected}
    >
      {children}
    </Location>
  );
}

function Location({ active, status, children, management, onConnected, removalOnly }: Props & {
  active: string; status: OAuthStatus;
}) {
  const { connected, account_id: activeAccount } = status;
  const enabled = !!status.relay_enabled;
  const { t } = useTranslation('models', { keyPrefix: 'chatgptComputer' });
  const { mutateAsync: changeChatGPT, isPending: changing, reset } = useChatGPTConnection();
  const { data, isPending } = useComputers();
  const computers = liveComputers(data?.computers).filter(c => c.kind === 'ssh');
  const [target, setTarget] = useState(active);
  const codex = target.startsWith('codex:');
  const method = codex ? 'codex' : 'official';
  const computerId = target.replace(/^codex:/, '');
  const activeId = status.computer_id ?? '';
  const [command, setCommand] = useState('');
  const [notice, setNotice] = useState('');
  // Refreshing after a lost logout reply must reset consent but keep the error.
  const [confirmedRevision, setConfirmedRevision] = useState<string | null>();
  const revision = status.relay_revision ?? null;
  const confirm = confirmedRevision === revision;
  const setConfirm = (value: boolean) => setConfirmedRevision(value ? revision : undefined);
  const here = useThisMac({ enabled: !!desktop?.signInChatGPT && !!target && !removalOnly, poll: false });
  const computer = computers.find(c => c.computer_id === computerId);
  const fingerprint = computer && here.of(computer) && here.status?.helper === 'connected'
    ? here.status.fingerprint : null;
  const native = !!(fingerprint && desktop?.signInChatGPT && desktop.cancelChatGPTSignIn);
  const attempt = useRef<AbortController | null>(null);
  const [waiting, setWaiting] = useState(false);
  const busy = changing || waiting;
  const [code, setCode] = useState('');
  const cancelSignIn = useCallback(() => {
    if (!attempt.current) return;
    attempt.current.abort();
    attempt.current = null;
    reset();
    setWaiting(false);
    setCode('');
  }, [reset]);
  useEffect(() => cancelSignIn, [cancelSignIn, activeAccount, status.relay_revision]);
  if (!active && !computers.length) return management ?? children;

  async function signIn() {
    if (!desktop?.signInChatGPT || !fingerprint || attempt.current) return;
    const request = new AbortController();
    const { signal } = request;
    const sameSession = authSessionCheck();
    attempt.current = request;
    setWaiting(true);
    setNotice('');
    try {
      const prepared = await changeChatGPT({ computerId, method, action: 'prepare' });
      if (signal.aborted || !sameSession()) return;
      if (!prepared.machine_id) {
        setCommand(prepared.command ?? '');
        return;
      }
      signal.addEventListener('abort', () => desktop?.cancelChatGPTSignIn?.(), { once: true });
      const account = await desktop.signInChatGPT({ machine: prepared.machine_id, method, fingerprint },
        value => { if (!signal.aborted && sameSession()) setCode(value); });
      if (signal.aborted || !sameSession()) return;
      if (typeof account !== 'string' || !account) {
        const mismatch = codex ? 'accountChanged' : 'officialAccountChanged';
        setNotice(t(account ? mismatch : 'desktopFailed'));
        return;
      }
      attempt.current = null;
      setWaiting(false);
      setCode('');
      await change('select', account);
    } catch {
      if (!signal.aborted) setNotice(t('desktopFailed'));
    } finally {
      if (!signal.aborted) {
        attempt.current = null;
        setWaiting(false);
        setCode('');
      }
    }
  }

  async function change(action: 'prepare' | 'select' | 'logout' | 'remove', account?: string) {
    setNotice('');
    try {
      const restore = action === 'select' && (removalOnly || !computerId);
      const result = await changeChatGPT(restore
        ? { action: 'server', computerId: activeId, accountId: activeAccount, expectedRevision: status.relay_revision ?? null }
        : {
            action, computerId, method, expectedAccount: account,
            expectedRevision: action === 'select' || action === 'remove' ? status.relay_revision ?? null : undefined,
          });
      if (action === 'prepare') setCommand(result.command ?? '');
      if (action === 'logout') {
        setConfirm(false);
        setCommand('');
        setNotice(t(codex ? 'removed' : result.revoked ? 'signedOut' : 'revocation'));
      }
      if (action === 'remove' && result.revoked === false) toast({ description: t('revocation') });
      if (action === 'select' || action === 'remove') {
        setCommand('');
        setConfirm(false);
        onConnected?.();
      }
    } catch (err) {
      const code = readOAuthError(err)?.code;
      if (code === 'connection_changed') return;
      if (!code && action === 'select') {
        setNotice(t('switchUnconfirmed'));
        return;
      }
      if (code === 'relay_setup_failed') {
        setNotice(t('setupFailed'));
        return;
      }
      setNotice(t(!removalOnly && action === 'select' && target ? 'checkFailed' : 'failed'));
    }
  }

  const available = (id: string) => enabled && computers.some(c => c.computer_id === id);
  if (removalOnly) {
    if (!active) return null;
    return (
      <section className="space-y-3 text-sm">
        <p className="font-medium">{computers.find(c => c.computer_id === activeId)?.name ?? t('missing')} · {t(codex ? 'codex' : 'official')}</p>
        <p style={{ color: 'var(--color-text-secondary)' }}>{t('restricted')}</p>
        <div className="flex flex-wrap gap-2">
          {available(activeId) && <Button size="sm" variant="outline" tone="danger" disabled={busy}
            onClick={() => confirm ? change('remove', activeAccount ?? undefined) : setConfirm(true)}>{t(confirm ? 'confirm' : 'signOut')}</Button>}
          {confirm
            ? <Button size="sm" variant="ghost" disabled={busy} onClick={() => setConfirm(false)}>{t('cancel')}</Button>
            : <Button size="sm" variant="outline" disabled={busy} onClick={() => change('select')}>{t('disconnect')}</Button>}
        </div>
        {notice && <p role="status" className="text-xs">{notice}</p>}
      </section>
    );
  }
  const missing = active && !available(activeId);
  const missingChoice = target && !available(computerId);
  const isCurrent = active === target;
  const canPrepare = target && !missingChoice;
  const switching = !isCurrent && !confirm && !missingChoice;
  const showPlan = (children || management) && !command && !confirm &&
    (switching || (canPrepare && (waiting || !!children)));
  const route = (id: string, title: string, disabled = false) => ({
    value: id || 'server',
    title,
    facts: [t(!id || id.startsWith('codex:') ? 'codex' : 'official')],
    note: connected && active === id && !disabled ? t('current') : null,
    disabled,
  });
  const routes = [
    route('', t('server')),
    ...(missing ? [route(active, t(isPending && enabled ? 'working' : 'missing'), true)] : []),
    ...(missingChoice && !isCurrent ? [route(target, t('missing'), true)] : []),
    ...(enabled ? computers.flatMap(c => [
      route('codex:' + c.computer_id, c.name),
      route(c.computer_id, c.name),
    ]) : []),
  ];

  return (
    <section className="flex min-w-0 grow flex-col gap-3 text-sm" style={{ color: 'var(--color-text-primary)' }}>
      <ComputerSelect
        label={t('title')}
        options={routes}
        value={target || 'server'}
        disabled={busy}
        onChange={(choice) => {
          setTarget(choice === 'server' ? '' : choice);
          setCommand('');
          setNotice('');
          setConfirm(false);
        }}
      />
      {showPlan && <SubscriptionBefore provider="codex-oauth" />}
      {!waiting && (target || active) && !(isPending && enabled && missingChoice) && (
        <p className="text-xs leading-relaxed" style={{ color: 'var(--color-text-secondary)' }}>
          {missingChoice ? t(isCurrent ? 'unavailable' : 'failed') : target ? t('localNote') : t('switchNote')}
          {canPrepare && <> {t(codex ? 'codexUsage' : 'officialUsage')}</>}
          {isCurrent && active && !codex && <> <a className="whitespace-nowrap underline" href="https://chatgpt.com/settings/usage" target="_blank" rel="noreferrer">{t('usage')}</a></>}
        </p>
      )}
      {!target && !active && children}
      {command && canPrepare && <div className="space-y-2 rounded-lg p-3 text-xs leading-relaxed" style={{ background: 'var(--color-bg-card)' }}>
        <p>{t(codex ? 'deviceInstructions' : 'instructions')}</p>
        <div className="flex items-center gap-2 rounded-md border px-2 py-1" style={{ borderColor: 'var(--color-border-muted)' }}>
          <code className="min-w-0 flex-1 select-all break-all">{command}</code>
          <CopyButton text={command} />
        </div>
        {!codex && <p>{t('headless')} <code className="block mt-1 select-all break-all">{t('forward', { port: 14563 })}</code></p>}
      </div>}
      {waiting && <div className="flex flex-wrap items-center gap-2 rounded-lg p-3" style={{ background: 'var(--color-bg-card)' }}>
        <p role="status" className="basis-full">{t(code ? 'enterCode' : 'browserWait')}</p>
        {code && <div className="flex items-center gap-2">
          <code className="select-all font-mono text-lg">{code}</code><CopyButton text={code} />
        </div>}
        <Button size="sm" className="ml-auto" variant="outline" onClick={cancelSignIn}>{t('cancel')}</Button>
      </div>}
      {!waiting && native && canPrepare && !command && !confirm && (
        <div className="flex flex-wrap items-center gap-2">
          <Button size="sm" disabled={busy} onClick={signIn}>{t(isCurrent ? 'reconnect' : 'desktopSignIn')}</Button>
          <DropdownMenu>
            <DropdownMenuTrigger asChild>
              <Button size="sm" variant="ghost" disabled={busy}>{t('more')}</Button>
            </DropdownMenuTrigger>
            <DropdownMenuContent align="start" side="top">
              {!isCurrent && <DropdownMenuItem onSelect={() => change('select')}>{t('useExisting')}</DropdownMenuItem>}
              <DropdownMenuItem onSelect={() => change('prepare')}>{t('manual')}</DropdownMenuItem>
              {!isCurrent && <DropdownMenuItem variant="destructive" onSelect={() => setConfirm(true)}>{t('signOut')}</DropdownMenuItem>}
            </DropdownMenuContent>
          </DropdownMenu>
        </div>
      )}
      {!waiting && (canPrepare || switching) && (!native || command || confirm) &&
      <div className="flex flex-wrap items-center gap-2">
        {canPrepare && !command && !confirm && <Button size="sm" variant="outline" disabled={busy} onClick={() => change('prepare')}>
          {t(isCurrent ? 'reconnect' : 'signIn')}
        </Button>}
        {(confirm || command) && <Button size="sm" variant="ghost" disabled={busy} onClick={() => {
          setConfirm(false);
          setCommand('');
          setNotice('');
        }}>{t('cancel')}</Button>}
        {canPrepare && !isCurrent && !command && <Button size="sm" variant="ghost" disabled={busy} onClick={() => confirm ? change('logout') : setConfirm(true)}>{t(confirm ? 'confirm' : 'signOut')}</Button>}
        {(switching || command) && <Button className="ml-auto" size="sm" disabled={busy}
          onClick={() => change('select')}>{t(busy ? 'working' : target ? 'use' : 'useServer')}</Button>}
      </div>}
      {notice && <p role="status" className="text-xs">{notice}</p>}
      {isCurrent && !waiting && !command && !confirm && management}
    </section>
  );
}
