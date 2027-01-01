import { useEffect, useEffectEvent, useId, useRef, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router';
import { useTranslation } from 'react-i18next';
import { HardDrive, Trash2, Upload } from 'lucide-react';
import { apiErrorStatus } from '@/api/errors';
import { HeaderButton, ListError, ListSkeleton } from '@/components/mcp/McpPrimitives';
import { SidebarReveal } from '@/components/Sidebar/SidebarReveal';
import { InfoHint } from '@/components/ui/info-hint';
import { PublishToKnowledge } from '@/components/knowledge/LazyPublishToKnowledge';
import { knowledgeHref } from '@/components/knowledge/knowledgeLinks';
import { useAccount } from '@/hooks/useAccount';
import { spaceLink } from '@/hooks/useDrive';
import { useIsMobile } from '@/hooks/useIsMobile';
import { entriesOf, useKnowledgeEntries, useKnowledgeEntry } from '@/hooks/useKnowledge';
import { DRIVE_ROUTE, driveHref, readDriveLocation } from '@/lib/driveLinks';
import { useScrollMemory } from '@/lib/scrollMemory';
import { PaneAction } from '@/pages/Drive/components/PaneFrame';
import { SpaceMenu } from '@/pages/Drive/components/SpaceSwitcher';
import { spaceName, useDriveSpace } from '@/pages/Drive/driveSpaces';
import { EmptyState } from '@/pages/Plugins/components/EmptyState';
import type { DriveSpace } from '@/types/drive';
import { EntryRow } from './components/EntryRow';
import { EntryView } from './components/EntryView';
import { useEntryAsks } from './components/useEntryAsks';
import '@/pages/Drive/Drive.css';
import './Knowledge.css';

/** A space path's first name, or null for the space's root. */
const topName = (path: string | null | undefined) => path?.split('/')[0] || null;

/**
 * A knowledge base as the Drive page shows it: the organization's or a
 * team's shelf of what members published for each other to read. Entries are
 * copies with versions; members read them, and an entry changes only by
 * publishing it again. `?entry=` opens one (by id or path) over the Drive's
 * own read-only view of its file or folder, and so does a Drive address of a
 * place in it (`?file=`, `?dir=`). The header stands where the
 * Drive's files pane has its own, so switching spaces moves no title.
 */
export function KnowledgeBaseView({ space }: { space: DriveSpace }) {
  const { t } = useTranslation();
  const { organizationLabel } = useAccount();
  const navigate = useNavigate();
  const isMobile = useIsMobile();
  const [params] = useSearchParams();
  const scrollRef = useRef<HTMLDivElement>(null);
  const aboutId = useId();
  const [publishing, setPublishing] = useState(false);
  useScrollMemory(scrollRef, `page:knowledge:${space.id}`);
  const { here } = useDriveSpace(space.id);
  const at = readDriveLocation(params);
  // A Drive link to a place in a base, such as an agent's link to a file in
  // `.agents/drive/kb-org/`, names no entry: the place's first name is its entry.
  const entryRoot = params.get('entry') ?? topName(at.file || at.dir);
  const entries = useKnowledgeEntries(space.id);
  const items = entriesOf(entries.data?.pages);
  const asks = useEntryAsks(space.id);
  // An entry linked to is read on its own; one the list holds shows at once.
  const linked = useKnowledgeEntry(
    space.id,
    entryRoot,
    items.find((e) => e.root_entry_id === entryRoot || e.path === entryRoot),
  );

  // A base named by its folder (an agent's link) is written by its id, so one base has one address.
  const respelled = params.get('space') === space.folder && space.folder !== space.id;
  const respell = useEffectEvent(() => {
    const next = new URLSearchParams(params);
    next.set('space', space.id);
    navigate(`${DRIVE_ROUTE}?${next.toString()}`, { replace: true });
  });
  useEffect(() => {
    if (respelled) respell();
  }, [respelled]);

  const toList = () => navigate(knowledgeHref({ space: space.id }));

  // A refetch that finds the entry gone keeps the entry it had, so a 404 outranks it.
  if (entryRoot && linked.data && apiErrorStatus(linked.error) !== 404) {
    return (
      <div className="knowledge-page is-entry">
        <div className="chrome-drag-strip" aria-hidden="true" />
        <EntryView
          // A new entry is a new view: no open history or dialog carried over.
          key={linked.data.root_entry_id}
          space={space.id}
          entry={linked.data}
          at={at}
          onBack={toList}
        />
      </div>
    );
  }

  const description = space.kind === 'team'
    ? t('knowledge:descriptionTeam', { team: spaceName(t, space) })
    : t('knowledge:description', { org: organizationLabel });
  let body: React.ReactNode;
  if (entryRoot && apiErrorStatus(linked.error) === 404) {
    body = (
      <EmptyState
        message={t('knowledge:entry.gone')}
        action={<HeaderButton onClick={toList}>{t('knowledge:entry.back')}</HeaderButton>}
      />
    );
  } else if (entryRoot && linked.error) body = <ListError onRetry={() => void linked.refetch()}>{t('knowledge:loadFailed')}</ListError>;
  else if (entries.error && items.length === 0) body = <ListError onRetry={() => void entries.refetch()}>{t('knowledge:loadFailed')}</ListError>;
  else if (entries.isPending || entryRoot) body = <ListSkeleton rows={4} />;
  else if (items.length === 0) {
    body = (
      <EmptyState
        message={t('knowledge:empty')}
        action={space.can_publish && (
          <HeaderButton icon={HardDrive} onClick={() => setPublishing(true)}>{t('knowledge:chooseFromDrive')}</HeaderButton>
        )}
      />
    );
  } else {
    body = (
      <>
        <div className="knowledge-rows">
          {items.map((e) => (
            <EntryRow
              key={e.root_entry_id}
              entry={e}
              asks={asks}
              onOpen={() => navigate(knowledgeHref({ space: space.id, entry: e.root_entry_id }))}
            />
          ))}
        </div>
        {entries.hasNextPage && (
          <div className="flex flex-col items-center gap-2 mt-4">
            {entries.isFetchNextPageError && (
              <span className="text-sm" style={{ color: 'var(--color-text-tertiary)' }}>{t('knowledge:loadFailed')}</span>
            )}
            <HeaderButton variant="secondary" onClick={() => void entries.fetchNextPage()} disabled={entries.isFetchingNextPage}>
              {entries.isFetchingNextPage ? t('knowledge:loading') : entries.isFetchNextPageError ? t('common.retry') : t('knowledge:loadMore')}
            </HeaderButton>
          </div>
        )}
      </>
    );
  }

  return (
    <div className="drive-page">
      <div className="chrome-drag-strip" aria-hidden="true" />
      <div className="drive-shell">
        <div className="drive-pane">
          <div className="drive-pane-head">
            <div className="drive-pane-title-row">
              <SidebarReveal />
              <h1 className="drive-title mr-0!">
                <SpaceMenu
                  spaces={here.spaces ?? []}
                  bases={here.bases ?? [space]}
                  current={space}
                  title={spaceName(t, space)}
                  orgName={here.orgName}
                  testid="drive-space-switcher"
                  onPick={(to) => navigate(driveHref({ space: spaceLink(to) }))}
                />
              </h1>
              <InfoHint id={aboutId} name={t('knowledge:title')}>{description}</InfoHint>
              {(space.manager || space.can_publish) && (
                <div className="drive-pane-actions">
                  {/* What was unpublished or withdrawn waits in the base's trash, which its managers keep. */}
                  {space.manager && (
                    <PaneAction compact={isMobile} icon={Trash2} label={t('drive:trash.title')} onClick={() => navigate(driveHref({ space: space.id, trash: true }))} />
                  )}
                  {space.can_publish && (
                    <PaneAction compact={isMobile} variant="primary" icon={Upload} label={t('knowledge:publish.submit')} onClick={() => setPublishing(true)} />
                  )}
                </div>
              )}
            </div>
          </div>
          <div ref={scrollRef} className="drive-pane-scroll">
            <div className="knowledge-list">{body}</div>
          </div>
        </div>
      </div>
      {asks.dialogs}
      {publishing && <PublishToKnowledge into={space.id} onClose={() => setPublishing(false)} />}
    </div>
  );
}
