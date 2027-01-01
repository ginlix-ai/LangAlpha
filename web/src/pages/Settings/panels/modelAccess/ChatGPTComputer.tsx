import { type ReactNode, useState } from 'react';
import { useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import { changeChatGPTComputer } from '@/api/oauth';
import { CopyButton } from '@/components/modelAccess/parts';
import { toast } from '@/components/ui/use-toast';
import { Button } from '@/components/ui/button';
import { useOAuthStatus } from '@/hooks/useConfiguredProviders';
import { queryKeys } from '@/lib/queryKeys';
import { ComputerSelect } from '@/pages/ChatAgent/components/ComputerSelect';
import { useComputers } from '@/pages/ChatAgent/hooks/useComputers';
import { liveComputers } from '@/pages/ChatAgent/utils/computerStatus';

type Props = {
  /** The server's device flow, only when signing in for the first time or reconnecting. */
  children?: ReactNode;
  removalOnly?: boolean;
  onConnected?: () => void;
};

export function ChatGPTComputer({ children, onConnected, removalOnly }: Props) {
  const { data: status } = useOAuthStatus('codex-oauth');
  if (!status?.relay_enabled && !status?.computer_id) return children;
  const active = status.computer_id ?? '';
  const route = active && status.relay_method === 'codex' ? 'codex:' + active : active;
  return (
    <Location key={route} active={route} enabled={!!status.relay_enabled}
      removalOnly={removalOnly} connected={status.connected} onConnected={onConnected}>
      {children}
    </Location>
  );
}

function Location({ active, enabled, connected, children, onConnected, removalOnly }: Props & {
  active: string; enabled: boolean; connected: boolean;
}) {
  const { t } = useTranslation('models', { keyPrefix: 'chatgptComputer' });
  const client = useQueryClient();
  const { data, isPending } = useComputers();
  const computers = liveComputers(data?.computers).filter(c => c.kind === 'ssh');
  const [target, setTarget] = useState(active);
  const codex = target.startsWith('codex:');
  const computerId = target.replace(/^codex:/, '');
  const activeId = active.replace(/^codex:/, '');
  const [command, setCommand] = useState('');
  const [busy, setBusy] = useState(false);
  const [notice, setNotice] = useState('');
  const [confirm, setConfirm] = useState(false);
  if (!active && !computers.length) return children;

  async function change(action: 'prepare' | 'select' | 'logout' | 'remove') {
    setBusy(true);
    setNotice('');
    try {
      const result = await changeChatGPTComputer(
        removalOnly && action === 'select' ? '' : computerId,
        codex ? 'codex' : 'official',
        action,
      );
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
        await Promise.all([
          client.invalidateQueries({ queryKey: queryKeys.oauth.status('codex'), exact: true }),
          client.invalidateQueries({ queryKey: queryKeys.user.me() }),
          client.invalidateQueries({ queryKey: queryKeys.platform.models() }),
          client.resetQueries({ queryKey: queryKeys.providerModels.availableFor('codex-oauth') }),
        ]);
        onConnected?.();
      }
    } catch {
      setNotice(t(!removalOnly && action === 'select' && target ? 'checkFailed' : 'failed'));
    } finally {
      setBusy(false);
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
            onClick={() => confirm ? change('remove') : setConfirm(true)}>{t(confirm ? 'confirm' : 'signOut')}</Button>}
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
    <section className="flex min-w-0 flex-col gap-3 text-sm" style={{ color: 'var(--color-text-primary)' }}>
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
      {(target || active) && !(isPending && enabled && missingChoice) && (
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
      {(canPrepare || switching) && <div className="flex flex-wrap items-center gap-2">
        {canPrepare && !command && !confirm && <Button size="sm" variant="outline" disabled={busy} onClick={() => change('prepare')}>{t(isCurrent ? 'reconnect' : 'signIn')}</Button>}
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
    </section>
  );
}
