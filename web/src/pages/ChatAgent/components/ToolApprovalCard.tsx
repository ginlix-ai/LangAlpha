import React, { useState } from 'react';
import { Check, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import chatParts from 'virtual:packs/chat';
import { Loader } from '@/components/ui/loader';
import { useBotChatMode } from '@/lib/transcriptDisplay';
import { mergeLookup } from '@/packs/merge';
import type { ApprovalCardProps } from '@/packs/slots/chat';
import type { ToolApprovalState } from '@/types/chat';
import { ArgsTable } from './mcp/ArgsTable';
import { DirectToolTileMark } from './mcp/DirectToolMark';
import { useDirectToolVendorLabel } from './mcp/useDirectToolVendor';
import { SettledStep } from './SettledStep';
import { ResolveSwap } from './decisionCardMotion';
import { humanizeKey } from '../utils/structuredResult';
import { BotCardFrame } from './bots/botDeliverables';

/** The packs' cards, by the field of a call's state that claims it, in pack order. */
const APPROVAL_CARDS = mergeLookup(
  'chat.approvals',
  {},
  chatParts.map(({ pack, part }) => ({ pack, entries: part.approvals })),
);
const CLAIMING_FIELDS = Object.keys(APPROVAL_CARDS);

/** The field of this call's state a pack's card claims it by, or null for the generic card. */
function claimingField(data: ToolApprovalState): string | null {
  const fields = data as unknown as Readonly<Record<string, unknown>>;
  return CLAIMING_FIELDS.find((field) => fields[field]) ?? null;
}

interface ToolApprovalCardProps extends Omit<ApprovalCardProps, 'data'> {
  data: ToolApprovalState | null;
}

/**
 * Inline card for a direct MCP tool call that stopped for approval. Pending
 * shows the vendor, the tool and every argument exactly as it will be sent,
 * with Approve and Reject plus an optional reason; a settled card collapses to
 * a status row that still opens to the arguments. Read-only replay passes no
 * handlers, and a pending card there is a record of a stop nobody can answer
 * now, so it names that rather than asking.
 *
 * A call a pack claims is a different question and gets the pack's card (an
 * order is a trade to decide on, not a JSON frame to check). One nothing in
 * this build claims draws this card, so the person still sees the call.
 */
function ToolApprovalCard({ data, onApprove, onReject, resultPending, resultLost }: ToolApprovalCardProps): React.ReactElement | null {
  const { t } = useTranslation();
  const [reason, setReason] = useState('');
  const vendorLabel = useDirectToolVendorLabel(data?.server || '');
  // A bot's chat holds the card to a bubble's width, and boxes it unless a
  // pack's card draws a box of its own.
  const { bot } = useBotChatMode();

  if (!data) return null;

  const field = claimingField(data);
  if (field) {
    const Claimed = APPROVAL_CARDS[field];
    const card = (
      <Claimed
        data={data}
        onApprove={onApprove}
        onReject={onReject}
        resultPending={resultPending}
        resultLost={resultLost}
      />
    );
    return bot ? <BotCardFrame bare>{card}</BotCardFrame> : card;
  }

  const { status, server, tool, args } = data;
  const toolLabel = humanizeKey(tool);
  // A call the server runs itself has no vendor to name.
  const subject = vendorLabel ? `${vendorLabel} ${toolLabel}` : toolLabel;
  const isApproved = status === 'approved';
  const isRejected = status === 'rejected';

  const detailBlock = (
    <div className="rounded-lg px-4 py-3" style={{ border: '1px solid var(--color-border-muted)' }}>
      <ArgsTable args={args || {}} emptyLabel={t('toolArtifact:directTool.noArguments')} />
    </div>
  );

  const canAct = !!onApprove || !!onReject;

  const card = (
    <ResolveSwap
      resolved={isApproved || isRejected}
      settled={
        <SettledStep
          verdict={isApproved ? 'approved' : 'rejected'}
          reason={isRejected ? data.reason : null}
          label={
            isApproved
              ? t('toolArtifact:directTool.approvedAction', { subject })
              : t('toolArtifact:directTool.rejectedAction', { subject })
          }
        >
          {detailBlock}
        </SettledStep>
      }
    >
      <div data-testid="tool-approval-card">
        <div className="flex items-center gap-3 pb-3">
          <DirectToolTileMark server={server} />
          <div className="min-w-0 flex-1">
            <div className="text-[0.9375rem] font-medium truncate" style={{ color: 'var(--color-text-primary)' }}>
              {canAct
                ? t('toolArtifact:directTool.approvalTitle')
                : t('toolArtifact:directTool.unansweredTitle')}
            </div>
            <div className="text-xs truncate" style={{ color: 'var(--color-text-tertiary)' }}>
              {vendorLabel ? `${vendorLabel} · ${toolLabel}` : toolLabel}
            </div>
          </div>
          {canAct && (
            <Loader size={14} className="ml-auto shrink-0 text-(--color-icon-muted)" />
          )}
        </div>

        {detailBlock}

        {canAct && (
          <div className="pt-3 flex flex-wrap items-center gap-2">
            <button
              type="button"
              onClick={(e: React.MouseEvent) => { e.stopPropagation(); onApprove?.(); }}
              disabled={!onApprove}
              className="press flex items-center gap-1.5 text-sm px-4 py-2 rounded-md font-medium hover:brightness-110 disabled:opacity-50"
              style={{ backgroundColor: 'var(--color-btn-primary-bg)', color: 'var(--color-btn-primary-text)' }}
            >
              <Check className="h-3.5 w-3.5 stroke-[2.5]" />
              {t('toolArtifact:directTool.approve')}
            </button>
            <button
              type="button"
              onClick={(e: React.MouseEvent) => { e.stopPropagation(); onReject?.(reason.trim() || undefined); }}
              disabled={!onReject}
              className="press flex items-center gap-1.5 text-sm px-4 py-2 rounded-md font-medium disabled:opacity-50"
              style={{ backgroundColor: 'var(--color-border-muted)', color: 'var(--color-text-tertiary)' }}
            >
              <X className="h-3.5 w-3.5" />
              {t('toolArtifact:directTool.reject')}
            </button>
            <input
              type="text"
              value={reason}
              onChange={(e) => setReason(e.target.value)}
              maxLength={200}
              placeholder={t('toolArtifact:directTool.reasonPlaceholder')}
              aria-label={t('toolArtifact:directTool.reasonPlaceholder')}
              className="flex-1 min-w-40 text-sm px-3 py-2 rounded-md bg-transparent outline-hidden"
              style={{ border: '1px solid var(--color-border-muted)', color: 'var(--color-text-primary)' }}
            />
          </div>
        )}
      </div>
    </ResolveSwap>
  );
  return bot ? <BotCardFrame>{card}</BotCardFrame> : card;
}

export default ToolApprovalCard;
