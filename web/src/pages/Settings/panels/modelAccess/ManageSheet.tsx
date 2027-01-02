import { useId, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { cn } from '@/lib/utils';
import { Button } from '@/components/ui/button';
import { SERVER_KEY, type ConfiguredProvider } from '@/hooks/useConfiguredProviders';
import { isSubscriptionProvider } from '@/api/oauth';
import { DeviceConnect } from '@/components/modelAccess/DeviceConnect';
import { ModelPickerList } from '@/components/modelAccess/ModelPicker';
import { useModelPicker } from '@/components/modelAccess/useModelPicker';
import { SubscriptionSummary } from '@/components/modelAccess/SubscriptionSummary';
import { QuietNote } from '@/components/modelAccess/parts';
import type { KeyOption } from '@/components/modelAccess/providerOptions';
import { ChatGPTComputer } from './ChatGPTComputer';
import { KeySheet } from './KeySheet';
import { keyDetail } from './keyDetail';

/** A connection's own view: its account or key, then which of its models are on the list. */
export function ManageSheet({
  p,
  option,
  configured,
  onClose,
  onRemove,
  justConnected = false,
  allowChatGPTRelay = false,
}: {
  p: ConfiguredProvider;
  /** The catalog's place for this connection: for a key, the plan and region
   *  it is for, so changing it edits this key and no sibling's. Null for a
   *  provider of the user's own, whose key is not changed here. */
  option: KeyOption | null;
  configured: ConfiguredProvider[];
  onClose: () => void;
  onRemove: () => void;
  /** The sheet before this one made the connection, so its models start picked. */
  justConnected?: boolean;
  allowChatGPTRelay?: boolean;
}) {
  const { t } = useTranslation();
  const modelsHeadingId = useId();
  const subscription = isSubscriptionProvider(p.provider) ? p.provider : null;
  const picker = useModelPicker({ provider: p.provider, modelsFrom: option?.models_from ?? p.brand_key, justConnected });
  const [reconnecting, setReconnecting] = useState(false);
  const [editingKey, setEditingKey] = useState(false);
  const [saved, setSaved] = useState(false);
  const chatgpt = allowChatGPTRelay && subscription === 'codex-oauth';
  const needsReauth = !!subscription && p.state === 'needs_reauth';
  const local = p.access_type === 'local';
  // The deployment's own key has no row of the user's to delete.
  const removable = !p.computer_id && p.masked_key !== SERVER_KEY;

  if (subscription === 'codex-oauth' && !allowChatGPTRelay && p.computer_id) {
    return <ChatGPTComputer removalOnly onConnected={onClose} />;
  }

  if (subscription && (needsReauth || reconnecting)) {
    const done = () => setReconnecting(false);
    const device = <DeviceConnect provider={subscription} onConnected={done} onCancel={needsReauth ? undefined : done} />;
    return (
      <div className="flex flex-col gap-4">
        {needsReauth && <QuietNote>{t('models:modelAccess.reconnectNote')}</QuietNote>}
        {chatgpt && needsReauth ? <ChatGPTComputer>{device}</ChatGPTComputer> : device}
        {needsReauth && (
          <div className="border-t pt-4" style={{ borderColor: 'var(--color-border-muted)' }}>
            <Button type="button" variant="ghost" size="sm" tone="danger" onClick={onRemove} style={{ color: 'var(--color-loss)' }}>
              {t('models:modelAccess.remove.disconnect')}
            </Button>
          </div>
        )}
      </div>
    );
  }

  const management = (
    <div className={chatgpt ? 'flex grow flex-col gap-3' : 'flex flex-col gap-5'}>
      {subscription ? (
        <SubscriptionSummary provider={subscription} compact={chatgpt} />
      ) : option && editingKey ? (
        <KeySheet option={option} configured={configured} onSaved={() => setEditingKey(false)} onCancel={() => setEditingKey(false)} />
      ) : (
        <div className="shell-box flex items-center justify-between gap-3 p-4">
          <div className="flex min-w-0 flex-col gap-0.5">
            <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
              {local ? t('setup:baseUrlLabel') : t('models:modelAccess.apiKey.savedKey')}
            </span>
            <span className="truncate font-mono text-sm" style={{ color: 'var(--color-text-primary)' }}>
              {keyDetail(p, t)}
            </span>
            {!local && p.base_url && (
              <span className="truncate font-mono text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
                {p.base_url}
              </span>
            )}
          </div>
          {option && (
            <Button type="button" variant="outline" size="sm" onClick={() => setEditingKey(true)}>
              {local ? t('models:modelAccess.apiKey.edit') : t('models:modelAccess.apiKey.change')}
            </Button>
          )}
        </div>
      )}

      <section className="flex flex-col gap-2">
        <h3 id={modelsHeadingId} className={chatgpt ? 'sr-only' : 'text-sm font-medium'} style={{ color: 'var(--color-text-primary)' }}>
          {t('models:modelAccess.models.title')}
        </h3>
        <ModelPickerList picker={picker} labelledBy={modelsHeadingId} />
      </section>

      <div
        className={cn('flex flex-wrap items-center gap-2 border-t pt-3', chatgpt && 'sticky bottom-0 mt-auto')}
        style={{ borderColor: 'var(--color-border-muted)', background: 'var(--color-shell-float, var(--color-bg-elevated))' }}
      >
        {removable && (
          <Button type="button" variant="ghost" size="sm" tone="danger" onClick={onRemove} style={{ color: 'var(--color-loss)' }}>
            {subscription ? t('models:modelAccess.remove.disconnect') : t('models:modelAccess.remove.remove')}
          </Button>
        )}
        {subscription && !p.computer_id && (
          <Button type="button" variant="ghost" size="sm" onClick={() => setReconnecting(true)}>
            {t('models:modelAccess.reconnect')}
          </Button>
        )}
        <span className="ml-auto text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          {saved && !picker.saving ? t('common.saved') : null}
        </span>
        <Button
          type="button"
          disabled={picker.loading || picker.saving}
          aria-busy={picker.saving}
          onClick={async () => {
            setSaved(false);
            if (await picker.save()) {
              setSaved(true);
              onClose();
            }
          }}
        >
          {picker.saving ? t('setup:saving') : t('models:modelAccess.models.save')}
        </Button>
      </div>
    </div>
  );
  return chatgpt ? <ChatGPTComputer management={management} /> : management;
}
