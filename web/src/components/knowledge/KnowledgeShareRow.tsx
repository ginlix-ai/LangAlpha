import { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { LibraryBig } from 'lucide-react';
import { useShareOut } from '@/hooks/useSharedWorkspaces';
import type { KnowledgeTarget } from '@/types/knowledge';
import { sharedRuleWords } from './knowledgeRefusal';
import { PublishForm } from './PublishToKnowledgeDialog';

/**
 * A conversation's way into a knowledge base, under its link in the share
 * panel: a copy published for the organization or a team to read, which
 * needs no link on. In a shared workspace whose managers keep its work in,
 * or let only managers take it out, a member is told so in place of the way
 * in, in the words a refused publish uses.
 */
export default function KnowledgeShareRow({ target, workspaceId }: { target: KnowledgeTarget; workspaceId: string | null }) {
  const { t } = useTranslation();
  const shareOut = useShareOut(workspaceId);
  const [open, setOpen] = useState(false);
  const held = shareOut && !shareOut.canShareOut ? sharedRuleWords(t, shareOut.rule === 'none' ? 'none' : 'managers') : null;
  return (
    <div className="pt-3 mt-1 border-t space-y-2" style={{ borderColor: 'var(--color-border-muted)' }}>
      <div className="flex flex-wrap items-center justify-between gap-x-2 gap-y-1">
        <span className="flex items-start gap-2 min-w-0 text-xs" style={{ color: 'var(--color-text-tertiary)' }}>
          <LibraryBig aria-hidden="true" className="h-3.5 w-3.5 shrink-0 mt-px" style={{ color: 'var(--color-icon-muted)' }} />
          <span className="min-w-0 wrap-break-word">{t('knowledge:share.label')}</span>
        </span>
        {!open && !held && (
          <button
            type="button"
            onClick={() => setOpen(true)}
            className="tap-target text-xs px-2 py-1 rounded-md shrink-0 transition-colors hover:bg-foreground/10"
            style={{ color: 'var(--color-text-primary)', border: '1px solid var(--color-border-muted)' }}
          >
            {t('knowledge:share.publish')}
          </button>
        )}
      </div>
      {held ? (
        <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{held}</p>
      ) : open ? (
        <PublishForm target={target} onClose={() => setOpen(false)} />
      ) : (
        <p className="text-xs" style={{ color: 'var(--color-text-tertiary)' }}>{t('knowledge:share.hint')}</p>
      )}
    </div>
  );
}
