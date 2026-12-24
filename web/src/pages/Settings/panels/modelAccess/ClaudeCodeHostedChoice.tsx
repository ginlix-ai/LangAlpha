import { useEffect, useId, useState } from 'react';
import { OverlayPortal } from '@/components/ui/overlay-portal';
import { ExternalLink } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { ModalShell } from '@/components/ui/ModalShell';
import type { ClaudeCodeCustodyMode } from '@/api/model';
import { readOAuthError } from '@/api/oauth';
import { useClaudeCodeStatus } from '@/hooks/useClaudeCode';
import { useClaudeCodeCustody } from '@/hooks/useClaudeCodeCustody';
import { CLAUDE_CODE_DISCLOSURE, CLAUDE_CODE_DOCS, CLAUDE_CODE_MODE_LABELS } from '@/lib/claudeCode';
import { MediumActionButton } from '@/pages/ChatAgent/components/MediumActionLink';
import { useMediumAction } from '@/pages/ChatAgent/hooks/useMediumAction';
import { useSaveFailedToast } from '../usePreferenceWrite';
import { ModeCard } from './ModeCard';
import { ConsentDialog } from '@/components/modelAccess/ClaudeCodeConsentDialog';

const MODES: readonly { mode: ClaudeCodeCustodyMode; label: string; detail: string }[] = [
  { mode: 'local', label: CLAUDE_CODE_MODE_LABELS.local, detail: 'models:modelAccess.claudeCode.hosted.localDetail' },
  { mode: 'stored', label: CLAUDE_CODE_MODE_LABELS.stored, detail: 'models:modelAccess.claudeCode.hosted.storedDetail' },
];

/** What the choice is asking before it switches: consent to store the token,
 *  or leaving the stored token for running only on their own computers. */
type Asking = { kind: 'consent' } | { kind: 'leave' };

/**
 * How the user's Claude Code runs on cloud computers, where the server lets
 * them choose: only on their own computers, or on a setup token they let
 * app store. Each is listed while the server offers it or while it is
 * the one chosen; where the server runs no turn on a cloud computer, a line
 * under the choice says it is paused, and the user can still move to the
 * other. Where storing is blocked for the user, a line says so in its place.
 *
 * Storing the token needs consent to the version of its text the server
 * names first, then opens the token's sheet (`onAddToken`) when none is
 * saved. Leaving it deletes a token stored there, so it is confirmed first, and
 * a failed switch says the token is still stored, or that it is deleted where
 * only a turn on it did not stop; with none stored it applies
 * at once. A pick made while
 * another saves is dropped, so the one shown is the server's last write. Its dialogs open over the sheet it is in
 * (``onAsking``), portaled out of that sheet's panel, which goes inert and
 * fades while covered.
 *
 * Until the user runs it on cloud computers, each of theirs too small for it
 * (`tooSmall`) is named under that choice, with what gets it to Medium and
 * the computers of their own it could run on instead, so they learn of it
 * before adding a token rather than at their first turn.
 */
export function ClaudeCodeHostedChoice({ tooSmall, onAddToken, onAsking }: {
  tooSmall: { computer_id: string; name: string }[];
  onAddToken: () => void;
  /** Whether it is asking, in a dialog over its sheet, before it switches. */
  onAsking: (asking: boolean) => void;
}) {
  const { t } = useTranslation();
  const headingId = useId();
  const groupName = useId();
  const status = useClaudeCodeStatus();
  const { custody, choose, choosing } = useClaudeCodeCustody();
  const toastSaveFailed = useSaveFailedToast();
  const [asking, setAsking] = useState<Asking | null>(null);
  const [leaveFailed, setLeaveFailed] = useState<'failed' | 'turnsRunning' | null>(null);
  useEffect(() => onAsking(asking !== null), [asking, onAsking]);
  if (!custody) return null;
  const shown = choosing ?? custody.mode;
  const paused = custody.refusal === 'needs_own_computer';
  const modes = MODES.filter(({ mode }) => mode === 'local' || mode === custody.mode || custody.offered.includes(mode));

  const apply = (mode: ClaudeCodeCustodyMode, disclosure?: string) => {
    const leaving = custody.mode === 'stored' && status.saved;
    setLeaveFailed(null);
    return choose({ mode, disclosure }).then(() => true, (error: unknown) => {
      if (leaving) setLeaveFailed(readOAuthError(error)?.code === 'turns_running' ? 'turnsRunning' : 'failed');
      else toastSaveFailed();
      return false;
    });
  };
  const select = (mode: ClaudeCodeCustodyMode) => {
    if (choosing) return;
    if (mode === 'stored') setAsking({ kind: 'consent' });
    else if (custody.mode !== 'stored' || !status.saved) void apply(mode);
    else setAsking({ kind: 'leave' });
  };
  const consent = async () => {
    setAsking(null);
    if (await apply('stored', CLAUDE_CODE_DISCLOSURE) && !status.saved) onAddToken();
  };
  const leave = async () => {
    await apply('local');
    setAsking(null);
  };

  return (
    <section aria-labelledby={headingId} className="flex flex-col gap-1.5">
      <div className="flex items-baseline justify-between gap-3">
        <h3 id={headingId} className="text-xs font-medium" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('models:modelAccess.claudeCode.hosted.heading')}
        </h3>
        {choosing ? <span className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t('common.saving')}</span> : CLAUDE_CODE_DOCS && (
          <a
            href={CLAUDE_CODE_DOCS.whereItRuns}
            target="_blank"
            rel="noopener noreferrer"
            className="tap-target inline-flex items-center gap-0.5 text-xs underline underline-offset-2 hover:opacity-80"
            style={{ color: 'var(--color-text-tertiary)' }}
          >
            {t('modelAccess.claudeCode.setup.learnMore')}
            <ExternalLink aria-hidden="true" className="h-3 w-3" />
          </a>
        )}
      </div>
      <div role="radiogroup" aria-labelledby={headingId} className="flex flex-col gap-2">
        {modes.map(({ mode, label, detail }) => (
          <ModeCard key={mode} name={groupName} mode={mode} checked={shown === mode} label={t(label)} detail={t(detail)} onSelect={select} />
        ))}
      </div>
      {shown !== 'stored' && custody.offered.includes('stored') && tooSmall.length > 0 && (
        <div className="flex flex-col gap-2 rounded-md px-3 py-2.5" style={{ backgroundColor: 'var(--color-bg-card)' }}>
          {tooSmall.map((c) => <TooSmallNote key={c.computer_id} computerId={c.computer_id} name={c.name} />)}
          <Note>{t('models:modelAccess.claudeCode.medium.ownInstead')}</Note>
        </div>
      )}
      {custody.blocked && <Note>{t('models:modelAccess.claudeCode.hosted.blocked')}</Note>}
      {paused && <Note>{t('models:modelAccess.claudeCode.hosted.paused')}</Note>}
      {leaveFailed && <p role="alert" className="text-xs" style={{ color: 'var(--color-loss)' }}>{t(leaveFailed === 'turnsRunning' ? 'models:modelAccess.claudeCode.turnsRunning' : 'models:modelAccess.claudeCode.leaveStored.failed')}</p>}

      {asking?.kind === 'consent' && <OverlayPortal><ConsentDialog onConfirm={consent} onClose={() => setAsking(null)} /></OverlayPortal>}
      {asking?.kind === 'leave' && <OverlayPortal><LeaveStoredDialog busy={choosing !== null} onConfirm={leave} onClose={() => setAsking(null)} /></OverlayPortal>}
    </section>
  );
}

/** A cloud computer too small for Claude Code, said where its turns could
 *  be chosen to run there, with what gets it to Medium. */
function TooSmallNote({ computerId, name }: { computerId: string; name: string }) {
  const { t } = useTranslation();
  const action = useMediumAction(computerId);
  const next = !action ? null
    : action.kind === 'plan' ? 'models:modelAccess.claudeCode.medium.notOnPlan'
      : action.kind === 'resizing' ? 'models:modelAccess.claudeCode.medium.changing' : 'models:modelAccess.claudeCode.medium.restarts';
  return (
    <div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-2">
      <p className="min-w-0 flex-1 basis-60 text-xs leading-relaxed" style={{ color: 'var(--color-text-primary)' }}>
        {t('models:modelAccess.claudeCode.medium.isSmall', { name })}
        {next && <> {t(next)}</>}
      </p>
      {action && <MediumActionButton action={action} className="tap-target" />}
    </div>
  );
}

function Note({ children }: { children: string }) {
  return <p className="text-xs leading-relaxed" style={{ color: 'var(--color-text-secondary)' }}>{children}</p>;
}

/** Leaving the stored token deletes it, and stops the turns running on it. */
function LeaveStoredDialog({ busy, onConfirm, onClose }: { busy: boolean; onConfirm: () => void; onClose: () => void }) {
  const { t } = useTranslation();
  const titleId = useId();
  return (
    <ModalShell
      labelId={titleId}
      title={t('models:modelAccess.claudeCode.leaveStored.title')}
      onClose={onClose}
      stacked
      closeDisabled={busy}
      width="narrow"
      footer={
        <div className="flex items-center justify-end gap-2">
          <Button type="button" variant="ghost" onClick={onClose} disabled={busy}>{t('common.cancel')}</Button>
          <Button type="button" variant="destructive" onClick={onConfirm} disabled={busy} aria-busy={busy}>
            {t('models:modelAccess.claudeCode.leaveStored.confirm')}
          </Button>
        </div>
      }
    >
      <p className="text-sm" style={{ color: 'var(--color-text-secondary)' }}>{t('models:modelAccess.claudeCode.leaveStored.body')}</p>
    </ModalShell>
  );
}
