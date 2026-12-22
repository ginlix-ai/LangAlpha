import { useTranslation } from 'react-i18next';
import { BookUp, Copy, Download, FileText, FolderInput, Link2, ListTree, Pencil, Trash2 } from 'lucide-react';
import { useCanPublishKnowledge } from '@/hooks/useKnowledge';
import type { ContextMenuItem, ContextMenuSeparator } from '@/components/ui/context-menu';
import type { DropdownMenuItem, DropdownMenuSeparator } from '@/components/ui/dropdown-menu';
import type { DriveEntry } from '@/types/drive';
import { useDriveContext } from '../driveContext';
import { memoState } from '../memoMarks';

/** The item and separator of the menu the entries render in: a dropdown or a context menu. */
export interface MenuParts {
  Item: typeof DropdownMenuItem | typeof ContextMenuItem;
  Separator: typeof DropdownMenuSeparator | typeof ContextMenuSeparator;
}

/**
 * What can be done to an entry, the same in a row's menu, its context menu
 * and the file's header. Where nothing changes (a knowledge base) that is a
 * copy out and a download.
 */
export function EntryMenuItems({ entry, parts: { Item, Separator } }: { entry: DriveEntry; parts: MenuParts }) {
  const { t } = useTranslation();
  const { actions, ask, trash, go, here } = useDriveContext();
  const canPublish = useCanPublishKnowledge();
  const file = entry.kind === 'file';
  const state = memoState(entry);
  if (!here.allows.change) {
    return (
      <>
        <Item onSelect={() => ask.copy(entry)}>
          <Copy className="h-3.5 w-3.5" aria-hidden="true" />
          {t('drive:actions.copy')}
        </Item>
        {file && (
          <Item onSelect={() => void actions.download(entry)}>
            <Download className="h-3.5 w-3.5" aria-hidden="true" />
            {t('drive:actions.download')}
          </Item>
        )}
      </>
    );
  }
  return (
    <>
      {file && (
        <>
          <Item onSelect={() => ask.share(entry)}>
            <Link2 className="h-3.5 w-3.5" aria-hidden="true" />
            {t('drive:actions.share')}
          </Item>
          <Separator />
        </>
      )}
      <Item onSelect={() => ask.rename(entry)}>
        <Pencil className="h-3.5 w-3.5" aria-hidden="true" />
        {t('drive:actions.rename')}
      </Item>
      <Item onSelect={() => ask.move(entry)}>
        <FolderInput className="h-3.5 w-3.5" aria-hidden="true" />
        {t('drive:actions.move')}
      </Item>
      <Item onSelect={() => ask.copy(entry)}>
        <Copy className="h-3.5 w-3.5" aria-hidden="true" />
        {t('drive:actions.copy')}
      </Item>
      {file && (
        <Item onSelect={() => void actions.download(entry)}>
          <Download className="h-3.5 w-3.5" aria-hidden="true" />
          {t('drive:actions.download')}
        </Item>
      )}
      {file && (
        <>
          <Separator />
          {state.kind === 'memo' ? (
            <Item onSelect={() => ask.memo(entry, 'unmark')}>
              <FileText className="h-3.5 w-3.5" aria-hidden="true" />
              {t('drive:actions.unmarkMemo')}
            </Item>
          ) : (
            <Item onSelect={() => ask.memo(entry, 'mark')}>
              <FileText className="h-3.5 w-3.5" aria-hidden="true" />
              {t('drive:actions.markMemo')}
            </Item>
          )}
          {/* Un-marked, a former memo keeps its record, reached from here. */}
          {state.kind === 'former' && (
            <Item onSelect={() => go({ file: entry.path, tab: 'record' })}>
              <ListTree className="h-3.5 w-3.5" aria-hidden="true" />
              {t('drive:actions.record')}
            </Item>
          )}
        </>
      )}
      {canPublish && (
        <>
          <Separator />
          <Item onSelect={() => ask.publish(entry)}>
            <BookUp className="h-3.5 w-3.5" aria-hidden="true" />
            {t('drive:actions.publish')}
          </Item>
        </>
      )}
      <Separator />
      <Item variant="destructive" onSelect={() => trash(entry)}>
        <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
        {t('drive:actions.trash')}
      </Item>
    </>
  );
}
