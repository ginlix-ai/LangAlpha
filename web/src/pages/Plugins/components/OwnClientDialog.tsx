import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { Input } from '@/components/ui/input';
import { ModalShell } from '@/components/ui/ModalShell';
import { CopyButton } from '@/components/modelAccess/parts';
import { isDesktopShell } from '@/lib/desktop';
import { cn } from '@/lib/utils';
import type { OwnClientAsk, OwnOauthClient } from '@/pages/ChatAgent/utils/api/mcpOauth';
import { SecretValueInput } from './secrets/SecretValueInput';

const INPUT_CLASS =
  'w-full h-9 px-3 rounded-md border border-input bg-background font-mono text-base sm:text-xs';

/**
 * The form for an OAuth client the user registered at the vendor, for a vendor
 * (Google, Snowflake) whose sign-in takes only one made there in advance.
 *
 * It opens when a start is refused for want of one, so nobody is asked before
 * it is known to be needed. The callback address comes first, because the
 * vendor's form asks for it before it gives out the ID and the secret.
 */
export function OwnClientDialog({
  label,
  ask,
  pending,
  onConfirm,
  onCancel,
}: {
  label: string;
  ask: OwnClientAsk;
  /** The sign-in is starting and the page is about to leave. */
  pending: boolean;
  onConfirm: (client: OwnOauthClient) => void;
  onCancel: () => void;
}) {
  const { t } = useTranslation();
  const id = useId();
  const [clientId, setClientId] = useState('');
  const [secret, setSecret] = useState('');
  const [visible, setVisible] = useState(false);
  const [scope, setScope] = useState(ask.scope ?? '');
  // A start that finds another address asks again in this same form: say so,
  // and have the secret entered again for where it now goes.
  const [address, setAddress] = useState(ask.tokenEndpoint);
  const [moved, setMoved] = useState(false);
  if (ask.tokenEndpoint !== address) {
    setAddress(ask.tokenEndpoint);
    setMoved(true);
    setSecret('');
  }
  const ready = !!clientId.trim() && !pending;

  const submit = () => {
    if (!ready) return;
    onConfirm({
      client_id: clientId.trim(),
      token_endpoint: ask.tokenEndpoint,
      ...(secret.trim() ? { client_secret: secret.trim() } : {}),
      ...(scope.trim() ? { scope: scope.trim() } : {}),
    });
  };

  return (
    <ModalShell
      labelId={`${id}-title`}
      title={t('plugins:signin.ownClient.title', { label })}
      onClose={onCancel}
      dismissable={!pending}
      width="narrow"
      // Over the install dialogs, as the step before leaving is.
      zIndex={1020}
      footer={
        <div className="flex items-center justify-end gap-2">
          <Button type="button" variant="ghost" size="sm" onClick={onCancel}>
            {t('common.cancel')}
          </Button>
          <Button type="submit" form={`${id}-form`} size="sm" disabled={!ready}>
            {pending ? t('plugins:signin.leave.opening') : t('plugins:signin.leave.continue')}
          </Button>
        </div>
      }
    >
      <form
        id={`${id}-form`}
        className="flex flex-col gap-4 text-sm"
        onSubmit={(e) => {
          e.preventDefault();
          submit();
        }}
      >
        <p className="leading-relaxed" style={{ color: 'var(--color-text-secondary)' }}>
          {t('plugins:signin.ownClient.body', { label })}{' '}
          {ask.docsUrl && (
            <a href={ask.docsUrl} target="_blank" rel="noreferrer" className="underline">
              {t('plugins:signin.ownClient.docs')}
            </a>
          )}
        </p>
        <div className="flex flex-col gap-1.5">
          <span id={`${id}-redirect`}>{t('plugins:signin.ownClient.redirect')}</span>
          <div className="flex items-center gap-2">
            <code
              aria-labelledby={`${id}-redirect`}
              className="flex-1 min-w-0 break-all text-xs"
              style={{ color: 'var(--color-text-secondary)' }}
            >
              {ask.redirectUri}
            </code>
            <CopyButton text={ask.redirectUri} />
          </div>
          {isDesktopShell() && (
            <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {t('plugins:signin.ownClient.desktop')}
            </p>
          )}
        </div>
        <div className="flex flex-col gap-1.5">
          <label htmlFor={`${id}-client`}>{t('plugins:signin.ownClient.clientId')}</label>
          <Input
            id={`${id}-client`}
            className={INPUT_CLASS}
            value={clientId}
            onChange={(e) => setClientId(e.target.value)}
            maxLength={512}
            autoComplete="off"
            spellCheck={false}
            autoFocus
          />
        </div>
        <div className="flex flex-col gap-1.5">
          <label htmlFor={`${id}-secret`}>{t('plugins:signin.ownClient.clientSecret')}</label>
          <SecretValueInput
            id={`${id}-secret`}
            value={secret}
            onChange={setSecret}
            visible={visible}
            onToggleVisible={() => setVisible((v) => !v)}
            labels={{
              show: t('plugins:connectorsPage.callout.keyShow'),
              hide: t('plugins:connectorsPage.callout.keyHide'),
            }}
            maxLength={2048}
            aria-describedby={`${id}-sent-to`}
            className={cn(INPUT_CLASS, 'pr-8')}
          />
          <p
            id={`${id}-sent-to`}
            role={moved ? 'alert' : undefined}
            className="text-xs break-words"
            style={{ color: moved ? 'var(--color-warning)' : 'var(--color-text-tertiary)' }}
          >
            {t(moved ? 'plugins:signin.ownClient.sentToMoved' : 'plugins:signin.ownClient.sentTo', {
              address: ask.tokenEndpoint,
            })}
          </p>
        </div>
        <div className="flex flex-col gap-1.5">
          <label htmlFor={`${id}-scope`}>{t('plugins:signin.ownClient.scope')}</label>
          <Input
            id={`${id}-scope`}
            className={INPUT_CLASS}
            value={scope}
            onChange={(e) => setScope(e.target.value)}
            maxLength={2048}
            autoComplete="off"
            spellCheck={false}
            aria-describedby={`${id}-scope-hint`}
          />
          <p
            id={`${id}-scope-hint`}
            className="text-xs"
            style={{ color: 'var(--color-text-tertiary)' }}
          >
            {t('plugins:signin.ownClient.scopeHint')}
          </p>
        </div>
      </form>
    </ModalShell>
  );
}
