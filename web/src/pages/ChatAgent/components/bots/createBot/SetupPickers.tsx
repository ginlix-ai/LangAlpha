/**
 * The short menu: where a new bot works and what it runs on, as the composer
 * picks them, side by side where both names fit.
 */
import { useId } from 'react';
import { useTranslation } from 'react-i18next';
import type { BotSetup } from './draft';
import type { BotModelChoice } from '../botModel';
import { BotModelMenu, BotWorkspaceMenu } from '../BotPickers';
import { FIELD_LABEL } from './layout';

export function SetupPickers({ disabled, livesIn, model, modelError, onLivesIn, onModel, onLeave, shared = false, sharedWith = null }: {
  disabled: boolean;
  /** A bot made in a shared workspace, which runs there: it has no
   *  workspace to pick. `sharedWith` names that workspace. */
  shared?: boolean;
  sharedWith?: string | null;
  livesIn: BotSetup['livesIn'];
  model: BotModelChoice;
  /** The server's refusal of the model or effort, said under the pair. */
  modelError: string | null;
  onLivesIn: (workspaceId: string | null) => void;
  onModel: (choice: BotModelChoice) => void;
  /** Before the model picker's "Manage models" leaves for Settings. */
  onLeave: () => void;
}) {
  const { t } = useTranslation();
  const ids = { where: useId(), whereLabel: useId(), model: useId(), modelLabel: useId(), note: useId() };
  return (
    <fieldset disabled={disabled} className="@container min-w-0">
      <div className={shared ? 'grid grid-cols-1 gap-3' : 'grid grid-cols-1 gap-3 @md:grid-cols-2'}>
        {!shared && <div className="flex min-w-0 flex-col gap-1.5">
          <span id={ids.whereLabel} className={FIELD_LABEL} style={{ color: 'var(--color-text-primary)' }}>
            {t('bots:create.whereLabel')}
          </span>
          <BotWorkspaceMenu
            id={ids.where}
            labelledBy={`${ids.whereLabel} ${ids.where}`}
            value={livesIn}
            onChange={onLivesIn}
            describedBy={ids.note}
          />
        </div>}
        <div className="flex min-w-0 flex-col gap-1.5">
          <span id={ids.modelLabel} className={FIELD_LABEL} style={{ color: 'var(--color-text-primary)' }}>
            {t('bots:model.label')}
          </span>
          <BotModelMenu
            id={ids.model}
            labelledBy={`${ids.modelLabel} ${ids.model}`}
            value={model}
            onChange={onModel}
            inHome={!livesIn && !shared}
            describedBy={ids.note}
            invalid={!!modelError}
            onLeave={onLeave}
          />
        </div>
      </div>
      {/* A workspace's bot is everyone's there, so what that means takes the note's place. */}
      <p id={ids.note} data-testid={shared ? 'shared-bot-disclosure' : undefined} className="mt-1.5 text-xs leading-relaxed" style={{ color: 'var(--color-text-tertiary)' }}>
        {shared ? t('bots:create.sharedDisclosure', { workspace: sharedWith ?? '' }) : t(livesIn ? 'bots:create.shortNoteInWorkspace' : 'bots:create.shortNote')}
      </p>
      {modelError && (
        <p role="alert" className="mt-1 text-xs leading-relaxed" style={{ color: 'var(--color-loss)' }}>{modelError}</p>
      )}
    </fieldset>
  );
}
