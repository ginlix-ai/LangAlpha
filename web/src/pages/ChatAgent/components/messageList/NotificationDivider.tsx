import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useModelName, usePaidByLabel } from '@/hooks/useModelName';
import type { HandOffNotice, ModelFallbackNotice, NotificationDetailKind, NotificationMessage } from '@/types/chat';
import type { MessageRecord } from './types';

// --- NotificationDivider ---

interface NotificationDividerProps {
  message?: MessageRecord;
  content?: string;
  fallback?: ModelFallbackNotice;
  handoff?: HandOffNotice;
  detail?: string;
  /** Picks the expander toggle label: 'summary' (default), 'brief', 'error'
   *  or 'message'. */
  detailKind?: NotificationDetailKind;
}

const TOGGLE_LABELS: Record<NotificationDetailKind, readonly [string, string]> = {
  summary: ['chatView:chat.viewSummary', 'chatView:chat.hideSummary'],
  brief: ['chatView:chat.viewBrief', 'chatView:chat.hideBrief'],
  error: ['chatView:chat.viewErrorDetail', 'chatView:chat.hideErrorDetail'],
  message: ['chatView:chat.viewFullText', 'chatView:chat.hideFullText'],
};

/**
 * NotificationDivider -- centered inline divider for system events
 * (e.g. compaction, offload, model fallback, a hand-off to Claude Code). Renders as a muted horizontal
 * rule with text, similar to date dividers in chat apps. When ``detail`` is
 * set, a "View summary"/"View error" toggle reveals the full text in a muted
 * panel below the divider.
 */
export function NotificationDivider({ message, content, fallback, handoff, detail, detailKind }: NotificationDividerProps): React.ReactElement {
  const { t } = useTranslation();
  const row = message as Partial<Pick<NotificationMessage, 'content' | 'detail' | 'detailKind' | 'labelKey'>> | undefined;
  const text = fallback
    ? <ModelFallbackLabel notice={fallback} />
    : handoff
      ? <HandOffLabel notice={handoff} />
      : content ?? (row?.labelKey ? t(row.labelKey) : row?.content);
  const effectiveDetail = detail ?? row?.detail;
  const hasDetail = typeof effectiveDetail === 'string' && effectiveDetail.trim().length > 0;
  const [expanded, setExpanded] = useState(false);
  const [viewLabel, hideLabel] = TOGGLE_LABELS[detailKind ?? row?.detailKind ?? 'summary'];

  return (
    <div className="my-1">
      <div className="flex items-center gap-3 py-2">
        <div className="flex-1" style={{ borderTop: '1px solid var(--color-border-muted)' }} />
        <span
          className="text-xs whitespace-nowrap"
          style={{ color: 'var(--color-text-tertiary)' }}
        >
          {text}
        </span>
        {hasDetail && (
          <button
            type="button"
            onClick={() => setExpanded((v) => !v)}
            className="text-xs underline-offset-2 hover:underline whitespace-nowrap"
            style={{ color: 'var(--color-text-tertiary)' }}
          >
            {t(expanded ? hideLabel : viewLabel)}
          </button>
        )}
        <div className="flex-1" style={{ borderTop: '1px solid var(--color-border-muted)' }} />
      </div>
      {hasDetail && expanded && (
        <div
          className="mt-1 mb-2 mx-auto max-w-3xl rounded-md px-3 py-2 text-sm whitespace-pre-wrap wrap-break-word"
          style={{
            color: 'var(--color-text-secondary)',
            background: 'var(--color-bg-subtle)',
            border: '1px solid var(--color-border-muted)',
          }}
        >
          {effectiveDetail}
        </div>
      )}
    </div>
  );
}

/** A model switch's label, written from the catalog the composer loaded, so a
 *  notice replayed before the catalog arrives names the models once it does. */
function ModelFallbackLabel({ notice }: { notice: ModelFallbackNotice }): string {
  const { t } = useTranslation();
  const name = useModelName();
  const paidBy = usePaidByLabel();
  if (notice.leftSpeed === 'flex') return t('chatView:chat.flexUnavailableNotification');
  if (notice.leftSpeed) return t('chatView:chat.fastUnavailableNotification');
  const from = name(notice.from);
  const to = name(notice.to);
  const payer = paidBy(notice.paidBy, notice.to, notice.provider);
  return payer
    ? t('chatView:chat.modelFallbackNotificationPaid', { from, to, payer })
    : t('chatView:chat.modelFallbackNotification', { from, to });
}

/** A hand-off's label, named from the catalog as a model switch's is. */
function HandOffLabel({ notice }: { notice: HandOffNotice }): string {
  const { t } = useTranslation();
  const name = useModelName();
  const to = name(notice.to);
  return notice.from
    ? t('chatView:chat.handOffNotification', { from: name(notice.from), to })
    : t('chatView:chat.handOffNotificationDigest', { to });
}
