import { useEffect, useRef, useState, type ComponentType, type ReactElement } from 'react';
import { ArrowDown, ChevronDown } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import statusParts from 'virtual:packs/chatStatus';
import { scrollMotion } from '@/lib/reducedMotion';
import { useNow } from '@/hooks/useNow';
import { mergeSlot } from '@/packs/merge';
import { offeredParts, perOffered, type OfferedPacks } from '@/packs/offered';
import { useServerPacks } from '@/hooks/useServerPacks';
import type { StatusSectionProps } from '@/packs/slots/chatStatus';
import { WakeupListRows } from './wakeups/WakeupList';
import { isPending } from './wakeupLabels';
import { AgentPlan } from './messageList/AgentPlan';
import { planHeading } from './messageList/requestPlans';
import { AnalystRow, TaskRow, TRAY_ROW } from './chatView/statusRows';
import { CommandListRows } from './commands/CommandListRows';
import { useThreadStatus, type ThreadStatus } from './chatView/threadStatus';
import { useOpenDispatchedThread } from '../hooks/useOpenDispatchedThread';
import { shareInOrder, shownCount } from './chatView/statusFold';
import { cn } from '@/lib/utils';
import type { RosterAnalyst } from './chatView/useAnalystRoster';
import { StatusSection } from './StatusSection';

const TERTIARY = { color: 'var(--color-text-tertiary)' as const };

/** Opens an Analyst's thread from the panel's rows. */
function useOpenAnalyst(status: ThreadStatus): (thread: RosterAnalyst) => void {
  const openDispatchedThread = useOpenDispatchedThread(status.from);
  return (thread: RosterAnalyst) => openDispatchedThread(thread.threadId, thread.workspaceId);
}

/** One section's fold: how many of its rows show, and whether it can fold at
 *  all. Each section keeps its own while the Status tab stays open; the file
 *  panel draws only the tab in front, so coming back to it starts folded. */
interface Fold {
  shown: number;
  hidden: number;
  expanded: boolean;
  foldable: boolean;
  toggle: () => void;
  expand: () => void;
}

function useFold(total: number): Fold {
  const [expanded, setExpanded] = useState(false);
  const shown = shownCount(total, expanded);
  return {
    shown,
    hidden: total - shown,
    expanded,
    // It stays foldable while unfolded, to fold the list away again.
    foldable: shownCount(total, false) < total,
    toggle: () => setExpanded((was) => !was),
    expand: () => setExpanded(true),
  };
}

/** A folded list's last row: how many more there are, or a way to fold them
 *  away again. Nothing for a list too short to fold. */
function FoldToggle({ fold }: { fold: Fold }): ReactElement | null {
  const { t } = useTranslation();
  if (!fold.foldable) return null;
  return (
    <li>
      <button
        type="button"
        aria-expanded={fold.expanded}
        data-testid="status-fold-toggle"
        // A finger's box, moved down off the row above onto the section's
        // own spacing (or Cancel all's padding, under the wakeups).
        className={cn(TRAY_ROW, 'tap-target py-1.5 text-xs [--tap-target-y:4px]')}
        style={TERTIARY}
        onClick={fold.toggle}
      >
        <span className="flex h-6 w-6 shrink-0 items-center justify-center">
          <ChevronDown aria-hidden="true" className={cn('h-3.5 w-3.5 transition-transform', fold.expanded && 'rotate-180')} />
        </span>
        {fold.expanded ? t('chat.status.showLess') : t('chat.status.showMore', { count: fold.hidden })}
      </button>
    </li>
  );
}

function NeedsSection({ status }: StatusSectionProps): ReactElement | null {
  const { t } = useTranslation();
  const openAnalyst = useOpenAnalyst(status);
  const { work } = status;
  if (work.counts.needs === 0) return null;
  return (
    <StatusSection id="needs" title={t('chat.status.needsYou')} caption={String(work.counts.needs)}>
      <ul className="-mx-2.5 flex flex-col gap-0.5">
        {work.awaitingAnswer && (
          <li>
            <button type="button" className={TRAY_ROW} onClick={status.onJumpToLatest}>
              <span className="min-w-0 flex-1 truncate text-[0.8125rem]" style={{ color: 'var(--color-text-primary)' }}>
                {t('chat.status.awaitingAnswer')}
              </span>
              <ArrowDown aria-hidden="true" className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-text-quaternary)' }} />
            </button>
          </li>
        )}
        {work.needs.map((thread) => (
          <li key={thread.threadId}><AnalystRow thread={thread} onOpen={() => openAnalyst(thread)} /></li>
        ))}
      </ul>
    </StatusSection>
  );
}

function PlanSection({ status }: StatusSectionProps): ReactElement | null {
  const { t } = useTranslation();
  const plan = status.latestPlan;
  if (!plan) return null;
  return (
    <StatusSection
      id="plan"
      title={t('chat.plan.label')}
      caption={planHeading(plan.steps, plan.state, t)}
      live={false}
    >
      <AgentPlan steps={plan.steps} state={plan.state} />
    </StatusSection>
  );
}

function WorkingSection({ status }: StatusSectionProps): ReactElement | null {
  const { t } = useTranslation();
  const openAnalyst = useOpenAnalyst(status);
  const { working, counts } = status.work;
  const fold = useFold(counts.working);
  // A fold hides subagent tasks first, the oldest first: a command carries its
  // Stop, and an Analyst's hand-off is fewer and the reader's own.
  const [commands, analysts, tasks] = shareInOrder(
    [working.commands.length, working.analysts.length, working.tasks.length], fold.shown,
  );
  if (counts.working === 0) return null;
  return (
    <StatusSection id="working" title={t('chat.status.workingNow')} caption={String(counts.working)} live={false}>
      <ul className="-mx-2.5 flex flex-col gap-0.5">
        {working.tasks.slice(0, tasks).map((row) => (
          <li key={row.id}><TaskRow row={row} onOpen={status.onOpenTask} /></li>
        ))}
        {working.analysts.slice(0, analysts).map((thread) => (
          <li key={thread.threadId}><AnalystRow thread={thread} onOpen={() => openAnalyst(thread)} /></li>
        ))}
        {commands > 0 && (
          <CommandListRows rows={working.commands} limit={commands} onOpen={status.onOpenCommand} />
        )}
        <FoldToggle fold={fold} />
      </ul>
    </StatusSection>
  );
}

function WakeupsSection({ status, hasOther }: StatusSectionProps): ReactElement | null {
  const { t } = useTranslation();
  const { allWakeups: wakeups, threadId } = status;
  const items = wakeups?.items ?? [];
  const pendingCount = items.filter(isPending).length;
  // Only a pending wakeup's time left moves.
  const now = useNow(60_000, pendingCount > 0);
  const fold = useFold(items.length);
  if (!wakeups || (items.length === 0 && hasOther)) return null;
  return (
    <StatusSection id="wakeups" title={t('chat.wakeups.panelTitle')} live={pendingCount > 0}>
      {items.length === 0 ? (
        <p className="text-sm" style={TERTIARY}>{t('chat.wakeups.panelEmpty')}</p>
      ) : (
        <ul className="-mx-2.5 divide-y divide-(--color-border-muted)">
          <WakeupListRows
            threadId={threadId}
            wakeups={items}
            now={now}
            userTimezone={wakeups.userTimezone}
            limit={fold.shown}
            more={<FoldToggle fold={fold} />}
            onHiddenError={fold.expand}
          />
        </ul>
      )}
    </StatusSection>
  );
}

function DoneSection({ status }: StatusSectionProps): ReactElement | null {
  const { t } = useTranslation();
  const openAnalyst = useOpenAnalyst(status);
  const { done, counts } = status.work;
  const fold = useFold(counts.done);
  const [analysts, tasks] = shareInOrder([done.analysts.length, done.tasks.length], fold.shown);
  if (counts.done === 0) return null;
  return (
    <StatusSection id="done" title={t('chat.status.done')} caption={String(counts.done)} live={false}>
      <ul className="-mx-2.5 flex flex-col gap-0.5">
        {done.tasks.slice(0, tasks).map((row) => (
          <li key={row.id}><TaskRow row={row} onOpen={status.onOpenTask} /></li>
        ))}
        {done.analysts.slice(0, analysts).map((thread) => (
          <li key={thread.threadId}><AnalystRow thread={thread} onOpen={() => openAnalyst(thread)} /></li>
        ))}
        <FoldToggle fold={fold} />
      </ul>
    </StatusSection>
  );
}

interface PanelSection {
  id: string;
  Section: ComponentType<StatusSectionProps>;
}

/**
 * What waits on the reader comes first, then the plan, the work running now,
 * the wakeups, and the work that has ended; a pack the server runs places
 * its own among them.
 */
const sectionsFor = perOffered((offered: OfferedPacks): readonly PanelSection[] => mergeSlot<PanelSection>(
  'status sections',
  [
    { id: 'needs', Section: NeedsSection },
    { id: 'plan', Section: PlanSection },
    { id: 'working', Section: WorkingSection },
    { id: 'wakeups', Section: WakeupsSection },
    { id: 'done', Section: DoneSection },
  ],
  offeredParts(statusParts, offered).flatMap(({ pack, part }) => part.sections.map(({ place, ...entry }) => ({ pack, place, entry }))),
  (section) => section.id,
));

/**
 * The file panel's Status tab: what the thread is doing and whether it needs
 * the reader, in full where the tray above the composer only counts, in the
 * order `sectionsFor` gives. A section with nothing in it is left out. A long
 * list folds after its first few rows (`statusFold.ts`), except what needs the
 * reader, which is never hidden. Everything it shows is the chat view's
 * `ThreadStatus`, which the tray reads too; the tab opens only on a chat's
 * own thread, so there is always one.
 */
export default function StatusPanel(): ReactElement | null {
  const status = useThreadStatus();
  return status && <StatusPanelBody status={status} />;
}

function StatusPanelBody({ status }: { status: ThreadStatus }): ReactElement {
  const { latestPlan: plan, work } = status;
  const { counts } = work;
  // An empty section says so only when nothing else is here, so a thread
  // with work going on does not read as idle beside it.
  const hasOther = counts.needs + counts.working + counts.done > 0 || !!plan;
  const sections = sectionsFor(useServerPacks());

  // A chip asked for a section: bring it to the top of the panel.
  const rootRef = useRef<HTMLDivElement>(null);
  const { focus } = status;
  useEffect(() => {
    if (!focus) return;
    if (focus.section === null) {
      rootRef.current?.scrollTo?.({ top: 0, behavior: scrollMotion() });
      return;
    }
    rootRef.current
      ?.querySelector(`[data-status-section="${focus.section}"]`)
      ?.scrollIntoView({ block: 'start', behavior: scrollMotion() });
  }, [focus]);

  return (
    <div ref={rootRef} className="h-full overflow-y-auto px-4 py-4">
      {sections.map(({ id, Section }) => <Section key={id} status={status} hasOther={hasOther} />)}
    </div>
  );
}
