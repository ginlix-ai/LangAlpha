import type { ReactNode } from 'react';
import { useTranslation } from 'react-i18next';
import PageLoading from '@/components/PageLoading/PageLoading';

/** Why there is no bot to show settings for. */
export function BotMissing({ failed }: { failed: boolean }) {
  const { t } = useTranslation();
  return (
    <div className="settings-column">
      <header className="settings-head">
        <h1 className="page-head-title">{t(failed ? 'bots:settings.loadFailed' : 'bots:settings.notFound')}</h1>
      </header>
    </div>
  );
}

/** A bot's settings page around its rows; with no `children`, the wait for the bot or why it is missing. */
export function BotSettingsPage({ isPending, isError, children }: {
  isPending: boolean;
  isError: boolean;
  children?: ReactNode;
}) {
  return (
    <div className="settings-page">
      <div className="chrome-drag-strip" aria-hidden="true" />
      <div className="settings-body">
        <div className="settings-scroll">
          {children ?? (isPending ? <PageLoading variant="pane" /> : <BotMissing failed={isError} />)}
        </div>
      </div>
    </div>
  );
}
