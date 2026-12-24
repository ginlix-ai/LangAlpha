import { useTranslation } from 'react-i18next';
import { HardDriveDownload, RefreshCw, Trash2 } from 'lucide-react';
import { KebabTrigger } from '@/components/mcp/McpPrimitives';
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from '@/components/ui/dropdown-menu';
import type { KnowledgeEntry } from '@/types/knowledge';
import { canUpdate, type EntryAsks } from './useEntryAsks';

/**
 * An entry's menu: a copy into the person's Drive for anyone, and for its
 * publisher or a manager an update from its source (where they published
 * its latest version) and an unpublish.
 */
export function EntryMenu({ entry, asks, withSave = true }: {
  entry: KnowledgeEntry;
  asks: EntryAsks;
  /** Off where Save to Drive is a button of its own beside the menu. */
  withSave?: boolean;
}) {
  const { t } = useTranslation();
  const update = canUpdate(entry);
  if (!withSave && !entry.may_change) return null;
  return (
    <DropdownMenu>
      <DropdownMenuTrigger asChild>
        <KebabTrigger aria-label={t('knowledge:entry.actions', { title: entry.title })} />
      </DropdownMenuTrigger>
      <DropdownMenuContent align="end">
        {withSave && (
          <DropdownMenuItem onSelect={() => asks.save(entry)}>
            <HardDriveDownload className="h-3.5 w-3.5" aria-hidden="true" />
            {t('knowledge:entry.saveToDrive')}
          </DropdownMenuItem>
        )}
        {update && (
          <DropdownMenuItem onSelect={() => asks.update(entry)}>
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            {t('knowledge:entry.publishUpdate')}
          </DropdownMenuItem>
        )}
        {entry.may_change && (
          <>
            {(withSave || update) && <DropdownMenuSeparator />}
            <DropdownMenuItem variant="destructive" onSelect={() => asks.unpublish(entry)}>
              <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
              {t('knowledge:entry.unpublish')}
            </DropdownMenuItem>
          </>
        )}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
