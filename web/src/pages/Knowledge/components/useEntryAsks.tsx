import { useEffect, useEffectEvent, useState } from 'react';
import { useNavigate } from 'react-router';
import { useTranslation } from 'react-i18next';
import { apiErrorStatus } from '@/api/errors';
import ConfirmDialog from '@/components/ui/confirm-dialog';
import { toast } from '@/components/ui/use-toast';
import { PublishToKnowledge } from '@/components/knowledge/LazyPublishToKnowledge';
import { useDriveEntryById, useDriveSpaces } from '@/hooks/useDrive';
import { useUnpublishKnowledgeEntry } from '@/hooks/useKnowledge';
import { driveHref } from '@/lib/driveLinks';
import { PlaceDialog } from '@/pages/Drive/components/DriveDialogs';
import { spaceInView } from '@/pages/Drive/driveSpaces';
import { useDriveActions } from '@/pages/Drive/useDriveActions';
import type { KnowledgeEntry } from '@/types/knowledge';

type Ask = { kind: 'save' | 'update' | 'unpublish'; entry: KnowledgeEntry };

/**
 * Its publisher may publish an update from the source the server keeps,
 * which only they are shown. A Drive source the server cannot compare
 * (`source_changed` null) is gone or in a space they no longer reach, so an
 * update read from it is refused or reads whatever took its path; they
 * publish one from a file's own menu instead, where "Publish as" offers
 * this entry.
 */
export function canUpdate(entry: KnowledgeEntry): boolean {
  if (!entry.may_change || !entry.source) return false;
  return entry.source.kind === 'thread' || entry.source_changed !== null;
}

const STAYS = { onMoved: () => {}, onLeft: () => {}, unsaved: () => false };

/**
 * "Save to Drive": the Drive's own Copy of the entry's file or folder, as
 * published now, starting in the person's own Drive, since nothing lands
 * in a knowledge base. Opens once the entry is read as a Drive entry.
 */
function SaveToDrive({ space, entry, onClose }: { space: string; entry: KnowledgeEntry; onClose: () => void }) {
  const { t } = useTranslation();
  const navigate = useNavigate();
  const spaces = useDriveSpaces();
  const here = spaceInView(t, spaces.data, space);
  const actions = useDriveActions(space, null, { ...STAYS, open: (to) => navigate(driveHref(to)) });
  const { data: root, isError } = useDriveEntryById(space, entry.root_entry_id);
  // A read that failed would leave nothing open and nothing said.
  const failed = isError || spaces.isError;
  const tell = useEffectEvent(() => {
    toast({ variant: 'destructive', title: t('knowledge:entry.saveFailed', { title: entry.title }) });
    onClose();
  });
  useEffect(() => {
    if (failed) tell();
  }, [failed]);
  return <PlaceDialog here={here} ask={root ? { mode: 'copy', entry: root } : null} onClose={onClose} onSubmit={actions.place} />;
}

export type EntryAsks = ReturnType<typeof useEntryAsks>;

/**
 * What can be asked of an entry from its row or its header: a copy into the
 * person's Drive, an update published from its source, an unpublish, each
 * with its dialog, rendered by `dialogs`.
 */
export function useEntryAsks(space: string, onUnpublished?: () => void) {
  const { t } = useTranslation();
  const [ask, setAsk] = useState<Ask | null>(null);
  const unpublish = useUnpublishKnowledgeEntry();
  const close = () => setAsk(null);
  const dialogs = (
    <>
      {ask?.kind === 'save' && <SaveToDrive space={space} entry={ask.entry} onClose={close} />}
      {ask?.kind === 'update' && <PublishToKnowledge update={{ space, entry: ask.entry }} onClose={close} />}
      <ConfirmDialog
        open={ask?.kind === 'unpublish'}
        title={t('knowledge:entry.unpublishConfirm', { title: ask?.entry.title ?? '' })}
        message={t('knowledge:entry.unpublishBody')}
        confirmLabel={t('knowledge:entry.unpublish')}
        surface="page"
        onConfirm={async () => {
          if (!ask) return;
          const { title, root_entry_id: root } = ask.entry;
          try {
            await unpublish.mutateAsync({ space, root });
          } catch (err) {
            // Gone already (unpublished elsewhere, or a second press) is what was asked for.
            if (apiErrorStatus(err) !== 404) {
              toast({ variant: 'destructive', title: t('knowledge:entry.unpublishFailed', { title }) });
              return;
            }
          }
          toast({ description: t('knowledge:entry.unpublished', { title }) });
          onUnpublished?.();
        }}
        onOpenChange={(open) => { if (!open) close(); }}
      />
    </>
  );
  return {
    save: (entry: KnowledgeEntry) => setAsk({ kind: 'save', entry }),
    update: (entry: KnowledgeEntry) => setAsk({ kind: 'update', entry }),
    unpublish: (entry: KnowledgeEntry) => setAsk({ kind: 'unpublish', entry }),
    dialogs,
  };
}
