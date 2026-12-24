import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { ArrowUp, Check, CircleAlert, List, MessageSquarePlus } from 'lucide-react';
import { useQueryClient } from '@tanstack/react-query';
import type { TFunction } from 'i18next';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { buttonClass, buttonSlot } from '@/components/ui/button-class';
import { SwapCell } from '@/components/ui/crossfade';
import { InPlaceSwap } from '@/components/ui/inPlaceSwap';
import { useLocale } from '@/hooks/useLocale';
import { ALL, refreshArtifactComments } from '@/lib/artifactCache';
import { unreadComments } from '@/lib/artifactCommentReads';
import { formatList } from '@/lib/format';
import { AnimatePresence, motion } from '@/lib/framer';
import { TWEEN } from '@/lib/motion';
import { cn } from '@/lib/utils';
import type { ArtifactComment, ArtifactTarget } from '@/types/api';
import { useWorkspaceFolders } from '../../../../contexts/WorkspaceContext';
import type { CommentSendStore } from '../../../artifactComments/commentSendStore';
import { useArtifactCommentSender, type ArtifactCommentSender } from '../../../artifactComments/sendContext';
import { oneLine, openComments } from '../../../artifactComments/commentModel';
import { queuedBatches, refusalReason, sendBatches, type BatchOutcome } from '../../../artifactComments/commentSends';
import { SendingGlyph } from './SendingGlyph';
import { sameTarget, targetKey, threadOf } from '../../../artifactComments/destinations';
import { useCommentDestinations } from '../../../artifactComments/useCommentDestinations';
import { useCommentStore } from './artifactCommentStore';
import { placeFor, type CommentPlace, type CommentStore } from './commentStore';
import { useCommentSurface } from './commentSurface';
import type { CommentUi } from './useCommentUi';
import './CommentTools.css';

interface CommentToolsProps {
  tabId: string;
  workspaceId: string;
  /**
   * What the comments are on, as the tab holds it: an HTML file, or a chart.
   * How they read is the surface's, as for the layer (`CommentSurface`): read
   * only offers no mode and no Send all, and only the comments it shows count.
   * Where they are kept is the surface's store's (`CommentStore`).
   */
  target: CommentPlace;
  ui: CommentUi;
  /**
   * `crumb` sits in the file panel's crumb row, `bar` in the standalone
   * view's top bar, `chart` among a chart's own tool buttons.
   */
  variant?: 'crumb' | 'bar' | 'chart';
  /** Comment mode is not offered: a published version is read only. */
  modeDisabled?: boolean;
  /** The mode button's tooltip; left out, a page's. */
  modeTitle?: string;
}

interface Half {
  button: string;
  /** What the card styles draw the button by, and the mode's while on. */
  slot?: ReturnType<typeof buttonSlot>;
  slotOn?: ReturnType<typeof buttonSlot>;
  modeOn: string;
  listOn: string;
  /** Classes of the mode's word, which folds away where room is short; left out, its icon alone. */
  words?: string;
}

/** The two halves as the buttons beside them are drawn. */
const HALVES: Record<NonNullable<CommentToolsProps['variant']>, Half> = {
  crumb: { button: 'page-comment-half', modeOn: 'is-on', listOn: 'is-open', words: 'page-comment-mode-words' },
  // The bar's other actions; on a phone the word folds away like theirs.
  bar: {
    button: buttonClass({ variant: 'outline', size: 'sm', className: 'h-[30px] gap-1.5 px-2 text-xs sm:px-2.5' }),
    slot: buttonSlot('outline'),
    slotOn: buttonSlot('default'),
    modeOn: 'is-on',
    listOn: 'is-open',
    words: 'hidden sm:inline',
  },
  // A chart's own tool buttons, its other tools' size.
  chart: { button: 'chart-tool-btn', modeOn: 'chart-tool-btn-active', listOn: 'chart-tool-btn-active' },
};

/** How long Send all's outcome stays in the toolbar before the queue, if any, comes back. */
const OUTCOME_MS = 6000;

/** A new number rises in from below as the old one lifts out. */
const ROLL = { y: 4 };

function Tally({ n }: { n: number }): React.ReactElement {
  return <SwapCell swapKey={String(n)} shift={ROLL} className="tabular-nums">{n}</SwapCell>;
}

/**
 * A count arriving or leaving opens or closes its own width, so the row it
 * sits in eases over rather than jumping.
 */
function Grow({ className, children }: { className?: string; children: React.ReactNode }): React.ReactElement {
  return (
    <motion.span
      className={cn('inline-flex overflow-hidden', className)}
      initial={{ width: 0, opacity: 0 }}
      animate={{ width: 'auto', opacity: 1, transition: TWEEN.fold }}
      exit={{ width: 0, opacity: 0, transition: TWEEN.exit }}
    >
      <span className="inline-flex shrink-0 items-center whitespace-nowrap">{children}</span>
    </motion.span>
  );
}

/** `text` either side of its count, so the number alone rolls; null where the locale writes it otherwise. */
function aroundCount(text: string, count: number): [string, string] | null {
  const n = String(count);
  const at = text.indexOf(n);
  return at < 0 ? null : [text.slice(0, at), text.slice(at + n.length)];
}

/** Classes that fold a control's words away where room is short, and show its number alone there. */
interface Fold {
  words: string;
  number: string;
}

/** In the page's top bar on a phone, or the page's title beside it is left one letter wide. */
const BAR_FOLD: Fold = { words: 'hidden sm:inline', number: 'sm:hidden' };
/** In a narrow panel's crumb row (CommentTools.css), or the file's actions are pushed out of it. */
const CRUMB_FOLD: Fold = { words: 'page-comment-queue-words', number: 'page-comment-queue-number' };

/**
 * A count in words, as a badge: the number rolls alone where the locale writes
 * it inside the words. With `fold` it keeps only its number where room is short.
 */
function CountBadge({ text, count, fold, className, title }: {
  text: string;
  count: number;
  fold?: Fold;
  className: string;
  title: string;
}): React.ReactElement {
  const parts = aroundCount(text, count);
  return (
    <span className={className} title={title}>
      {parts ? (
        <>
          {parts[0] ? <span className={fold?.words}>{parts[0]}</span> : null}
          <Tally n={count} />
          {parts[1] ? <span className={fold?.words}>{parts[1]}</span> : null}
        </>
      ) : (
        <SwapCell swapKey={String(count)} shift={ROLL}>
          {fold ? (
            <>
              <span className={fold.number}>{count}</span>
              <span className={fold.words}>{text}</span>
            </>
          ) : text}
        </SwapCell>
      )}
    </span>
  );
}

/**
 * What the list half holds, one thing at a time, since each number is of the
 * same comments: how many have a reply the owner has not read, else how many
 * are open, else the list's own icon where all are resolved. The half is
 * mounted once the comments are in, so the count a tab opens with draws
 * settled, and only a change after that moves.
 */
function ListMark({ open, unread, bar, failed }: { open: number; unread: number; bar: boolean; failed: boolean }): React.ReactElement {
  const { t } = useTranslation();
  return (
    <AnimatePresence initial={false}>
      {/* No count where the comments could not be read, which would read as none. */}
      {failed ? (
        <Grow key="failed">
          <CircleAlert className="h-3 w-3" style={{ color: 'var(--color-icon-danger)' }} aria-hidden />
        </Grow>
      ) : unread > 0 ? (
        <Grow key="unread">
          <CountBadge
            className="page-comment-unread-badge"
            text={t('pageViewer:comments.unreadBadge', { count: unread })}
            count={unread}
            fold={bar ? BAR_FOLD : CRUMB_FOLD}
            title={t('pageViewer:comments.unreadTitle', { count: unread })}
          />
        </Grow>
      ) : open > 0 ? (
        <Grow key="open"><Tally n={open} /></Grow>
      ) : (
        <Grow key="list"><List className="h-3.5 w-3.5" aria-hidden /></Grow>
      )}
    </AnimatePresence>
  );
}

/** How much of each thread's title the outcome keeps when it names several, so each shows. */
const THREAD_CHARS = 24;

/** What Send all did, as the toolbar says it for a moment. */
interface SendAllOutcome {
  /** "Sent 3 to <thread>", or each thread's share; null when nothing went. */
  sent: string | null;
  /** "1 not sent"; each card says why. */
  refused: string | null;
}

function summarize(t: TFunction, locale: string, outcomes: readonly BatchOutcome[], { beside }: ArtifactCommentSender): SendAllOutcome {
  const parts: string[] = [];
  let refused = 0;
  // A destination's full batches went to one thread, so they read as one share.
  const went = new Map<string, { first: BatchOutcome; count: number }>();
  for (const outcome of outcomes) {
    const size = outcome.batch.comments.length;
    if (outcome.reason !== null) {
      refused += size;
      continue;
    }
    const key = targetKey(outcome.batch.to);
    const held = went.get(key);
    if (held) held.count += size;
    else went.set(key, { first: outcome, count: size });
  }
  for (const { first: { batch, threadId }, count } of went.values()) {
    if (sameTarget(beside, batch.to)) {
      parts.push(t('pageViewer:comments.sentAllPartHere', { count }));
    } else if ('newThreadIn' in batch.to) {
      parts.push(t('pageViewer:comments.sentAllPartNew', { count }));
    } else {
      // A comment whose thread was archived names that one, not this.
      const title = batch.comments.find((c) => c.thread_id === threadId)?.thread_title?.trim();
      const thread = title
        ? (went.size > 1 ? oneLine(title, THREAD_CHARS) : title)
        : t('pageViewer:comments.untitledThread');
      parts.push(t('pageViewer:comments.sentAllPart', { count, thread }));
    }
  }
  return {
    sent: parts.length > 0 ? t('pageViewer:comments.sentAll', { parts: formatList(parts, locale) }) : null,
    refused: refused > 0 ? t('pageViewer:comments.notSentCount', { count: refused }) : null,
  };
}

/**
 * The file's queued comments with the way to send them: the count in the
 * dashed edge queued wears on pins and cards, and Send all, which sends them
 * now, one send per thread they wait for. The button shows the sends going,
 * each card shows its own, and the outcome takes the control's place for a
 * moment; a refused comment stays queued with the reason on its card. Gone
 * once nothing waits and the outcome has been said.
 */
function SendAll({ comments, artifactId, workspaceId, doc, sends, bar, besideHolds = false }: {
  comments: readonly ArtifactComment[];
  artifactId: string;
  workspaceId: string;
  doc: ArtifactTarget;
  sends: CommentSendStore;
  bar: boolean;
  /** The composer beside shows its thread's queue, so what waits for that thread is sent from there. */
  besideHolds?: boolean;
}): React.ReactElement {
  const { t } = useTranslation();
  const locale = useLocale();
  const queryClient = useQueryClient();
  const sender = useArtifactCommentSender();
  const destinations = useCommentDestinations(workspaceId, doc);
  // One waiting for a thread the viewer cannot open is not theirs to send.
  const beside = besideHolds ? threadOf(sender.beside) : null;
  const queued = comments.filter((c) => c.status === 'open' && c.delivery === 'queued' && !c.thread_hidden
    && (beside === null || c.thread_id !== beside));
  const [busy, setBusy] = useState(false);
  const [outcome, setOutcome] = useState<SendAllOutcome | null>(null);
  useEffect(() => {
    if (!outcome) return;
    const timer = setTimeout(() => setOutcome(null), OUTCOME_MS);
    return () => clearTimeout(timer);
  }, [outcome]);

  // Where Send all takes them, named as the "To:" menu names each thread.
  const goesTo = [...new Set(
    queuedBatches(queued.map((c) => ({ ...c, workspace_id: workspaceId })), destinations.targetFor).map(({ to, comments: batch }) =>
      destinations.nameOf(to, 'threadId' in to ? batch.find((c) => c.thread_id === to.threadId)?.thread_title : null)),
  )];
  const sendAllTitle = goesTo.length > 0
    ? t('pageViewer:comments.sendAllTo', { count: queued.length, threads: formatList(goesTo, locale) })
    : t('pageViewer:comments.sendAllTitle', { count: queued.length });

  const sendAll = () => {
    if (busy) return;
    // A card already sending its comment keeps that send.
    const waiting = queued
      .filter((c) => sends.get(c.comment_id)?.phase !== 'sending')
      .map((c) => ({ ...c, workspace_id: workspaceId }));
    const batches = queuedBatches(waiting, destinations.targetFor);
    if (batches.length === 0) return;
    setBusy(true);
    setOutcome(null);
    void sendBatches(batches, { sender, sends, reasonOf: (err) => refusalReason(t, err, true) }).then((outcomes) => {
      setBusy(false);
      setOutcome(summarize(t, locale, outcomes, sender));
      refreshArtifactComments(queryClient, [{ artifactId, workspaceId, kind: doc.kind }], ALL);
    });
  };

  const said = outcome ? [outcome.sent, outcome.refused].filter(Boolean).join(' · ') : '';
  const fold = bar ? BAR_FOLD : CRUMB_FOLD;
  return (
    <>
      {/* Mounted before anything is said in it, so the outcome is read out. */}
      <span className="sr-only" role="status">{said}</span>
      <AnimatePresence initial={false}>
        {(queued.length > 0 || outcome) && (
          <Grow key="queue" className="shrink-0">
            <SwapCell swapKey={outcome ? 'outcome' : 'queue'} className="shrink-0">
              {outcome ? (
                <span className="page-comment-queue-outcome" data-bar={bar || undefined} title={said} aria-hidden>
                  {outcome.sent && <Check className="h-3.5 w-3.5 shrink-0" style={{ color: 'var(--color-accent-primary)' }} />}
                  {/* Where room is short it keeps one word, or the row's other actions are pushed out. */}
                  {outcome.sent && <span className={cn('min-w-0 truncate', fold.words)}>{outcome.sent}</span>}
                  {outcome.sent && !outcome.refused && <span className={fold.number}>{t('pageViewer:comments.sentShort')}</span>}
                  {outcome.sent && outcome.refused && <span className={cn('shrink-0', fold.words)}>·</span>}
                  {outcome.refused && (
                    <span className="shrink-0" style={{ color: 'var(--color-icon-danger)' }}>{outcome.refused}</span>
                  )}
                </span>
              ) : (
                <span className="page-comment-queue" data-bar={bar || undefined}>
                  <CountBadge
                    className="page-comment-queue-count"
                    text={t('pageViewer:comments.queuedBadge', { count: queued.length })}
                    count={queued.length}
                    fold={fold}
                    title={t('pageViewer:comments.queuedTitle')}
                  />
                  <Button
                    type="button"
                    size="sm"
                    className="page-comment-queue-send gap-1 text-xs"
                    // Held while the sends go, without the faded look of a control that cannot act.
                    aria-disabled={busy || undefined}
                    // Its name where its words fold away.
                    aria-label={busy ? t('pageViewer:comments.sending') : t('pageViewer:comments.sendAll')}
                    title={sendAllTitle}
                    onClick={sendAll}
                  >
                    <InPlaceSwap
                      swapped={busy}
                      className="justify-items-center"
                      from={(
                        <>
                          <ArrowUp className="h-3 w-3" aria-hidden />
                          <span className={fold.words}>{t('pageViewer:comments.sendAll')}</span>
                        </>
                      )}
                      to={(
                        <>
                          <SendingGlyph on={busy} />
                          <span className={fold.words}>{t('pageViewer:comments.sending')}</span>
                        </>
                      )}
                    />
                  </Button>
                </span>
              )}
            </SwapCell>
          </Grow>
        )}
      </AnimatePresence>
    </>
  );
}

/**
 * A file's or a chart's comment controls: one button in two halves, and what
 * waits for a send, with Send all. The first half is the mode that turns
 * clicks into picks (dark while on, and it stays on from one comment to the
 * next); the second is a count that opens the list, there once it has
 * something to list. They count the file the frame is on, as the
 * layer over it shows: the one the tab opened, or another a link led to.
 */
export function CommentTools(props: CommentToolsProps): React.ReactElement | null {
  const store = useCommentStore(props.target.kind);
  return store && <Tools store={store} {...props} />;
}

function Tools({
  store, tabId, workspaceId, target, ui, variant = 'crumb', modeDisabled: modeOff = false, modeTitle,
}: CommentToolsProps & { store: CommentStore }): React.ReactElement {
  const { t } = useTranslation();
  const { readOnly, shows } = useCommentSurface();
  const modeDisabled = modeOff || readOnly;
  const rootDir = useWorkspaceFolders()?.rootDir;
  const path = ui.docOf(tabId, placeFor(target.kind, target.path, rootDir).path);
  // A chart's other timeframes count here too; this one's comes from its
  // comments, which move first.
  const { comments: recorded, failed, record } = store.useTally({ workspaceId, path, chart: variant === 'chart' });
  const comments = useMemo(() => (recorded && shows ? recorded.filter(shows) : recorded), [recorded, shows]);
  const open = (comments ? openComments(comments).length : 0) + (record?.extraOpen ?? 0);
  const unread = (comments ? unreadComments(comments) : 0) + (record?.extraUnread ?? 0);
  const mode = ui.modeTab === tabId && !modeDisabled;
  const listOpen = ui.listTab === tabId;
  const openLabel = t('pageViewer:comments.listLabel', { count: open });
  const listLabel = failed
    ? t('pageViewer:comments.loadFailedLabel')
    : unread > 0
      ? t('pageViewer:comments.listLabelUnread', { label: openLabel, unread: t('pageViewer:comments.unreadTitle', { count: unread }) })
      : openLabel;
  // Whatever the list would show keeps a way to it, counted here or not: a
  // comment being written that waits there, or a chart's other timeframes,
  // whose comments may all be resolved.
  const listed = failed || listOpen || open + unread > 0 || !!comments?.length || !!record?.elsewhere
    || ui.draftTabs.has(tabId);
  // The list half goes with the last thing to list, often on the press that
  // shuts an empty list. The focus it held goes to the half that stays.
  const modeButton = useRef<HTMLButtonElement>(null);
  const listButton = useCallback((button: HTMLButtonElement) => () => {
    if (document.activeElement === button) modeButton.current?.focus();
  }, []);
  // Queues are the owner's records' alone.
  // What waits for the thread beside a chart waits in its composer, so Send
  // all there takes only what waits elsewhere: another thread the chart is
  // bound to, or all of it with no chat beside (a phone).
  const sendAll = !readOnly && comments && record?.artifact && (
    <SendAll
      comments={comments}
      artifactId={record.artifact.artifact_id}
      workspaceId={workspaceId}
      doc={record.target}
      sends={ui.sends}
      bar={variant === 'bar'}
      besideHolds={variant === 'chart'}
    />
  );

  const half = HALVES[variant];
  return (
    <>
      <span className="comment-tools">
        <button
          ref={modeButton}
          type="button"
          onClick={() => {
            if (!modeDisabled) ui.setMode(tabId, !mode);
          }}
          // Not `disabled`, which could not take the focus from the other half.
          aria-disabled={modeDisabled || undefined}
          {...(mode ? half.slotOn : half.slot)}
          className={cn('comment-tools-half tap-target', half.button, mode && half.modeOn)}
          aria-pressed={mode}
          aria-keyshortcuts="C"
          aria-label={t('pageViewer:comments.comment')}
          title={modeTitle ?? t('pageViewer:comments.modeTitle')}
        >
          <MessageSquarePlus className="h-3.5 w-3.5" />
          {half.words && <span className={half.words}>{t('pageViewer:comments.comment')}</span>}
        </button>
        {listed && (
          <button
            ref={listButton}
            type="button"
            onClick={() => ui.setList(tabId, !listOpen)}
            {...half.slot}
            className={cn('comment-tools-half comment-tools-list tap-target', half.button, listOpen && half.listOn)}
            aria-pressed={listOpen}
            aria-label={listLabel}
            title={listLabel}
          >
            <ListMark open={open} unread={unread} bar={variant === 'bar'} failed={failed} />
          </button>
        )}
      </span>
      {sendAll}
    </>
  );
}
