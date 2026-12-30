import { useMemo } from 'react';
import { useQuery } from '@tanstack/react-query';
import { apiErrorStatus } from '@/api/errors';
import { linkOpensQuery } from '@/api/linkOpens';
import type { SearchKind } from '@/api/search';
import { localDayStart, mediumDate } from '@/lib/format';
import { inBounds, readDates, type DateBounds } from '@/lib/searchDates';
import { readSharedLink } from '@/lib/sharedLinks';
import { queryWords } from '@/lib/textMatch';
import { isFeatureEnabled, useFeatures } from '@/hooks/useFeatures';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { useServerPacks } from '@/hooks/useServerPacks';
import { recentThreadsQuery, workspaceThreadsQuery } from '@/pages/ChatAgent/utils/threadQueries';
import { packKind, PACK_KINDS, usePackFinds } from './packKinds';
import type { Found } from '@/pages/ChatAgent/utils/findRoute';
import { askRow, fileRow, foundOf, sharedLinkRow, threadOfHit, threadOfList, threadRow, turnRow, type Verbs } from './rows';
import { searchWithin } from './scope';
import { arrangeSearch, findItems, mergeThreads, serverGroup } from './search';
import type { LocalSources } from './useLocalSources';
import { useConversationSearch, useSearchPages, type SearchFailure } from './useServerSearch';
import { isTermLens, type PaletteGroup, type PaletteItem, type PreviewTarget, type ViewSpec } from './types';

/** How many rows each group of a view of everything shows. */
const CAP = { threads: 5, turns: 4, files: 4, workspaces: 4, skills: 4, places: 5, actions: 4 } as const;
/** One more than a server group shows, so a full group knows it has more. */
const SERVER_LIMIT = Math.max(CAP.threads, CAP.turns, CAP.files) + 1;
/** How many recent threads the palette reads: the newest shown before a word is typed, and the titles matched at once while the server answers. */
const RECENT_THREADS = 50;
/** How many of them a view of threads shows before a word is typed. */
const RECENT_SHOWN = 10;
const ABOUT_FIRST: readonly SearchKind[] = ['threads'];

/** What a view shows for its query, however it was reached. */
export interface ViewResult {
  groups: PaletteGroup[];
  /** Rows may still arrive above the first, so Enter on it waits. */
  rowsPending: boolean;
  /**
   * Only Ask matched here while the server answers, so rows may still land
   * above it; Enter waits for them, but only for a moment, since a stalled
   * request would otherwise hold it for good.
   */
  serverMayLead: boolean;
  /** Rows are on their way: the field shows it's busy. */
  pending: boolean;
  /** Said above the rows: what went wrong, why there are none, or what to type. */
  note: string | null;
  /** What ⌘↵ hands to the agent. */
  ask: PaletteItem | null;
  /** The words searched for, bolded in the preview. */
  words: string[];
  /** Asks for the next page as the list nears its end; null for a view that is not paged. */
  loadMore: (() => void) | null;
  /** A preview pane beside the rows, and what it shows with no row's preview; null for none. */
  preview: { fallback?: PreviewTarget } | null;
}

/** What one view's rows came to, before the parts every view shares. */
interface Shown {
  groups: PaletteGroup[];
  rowsPending?: boolean;
  serverMayLead?: boolean;
  pending?: boolean;
  failure?: SearchFailure | null;
  /** Kinds the server's answer came back without (it ran out of time on them). */
  failedKinds?: readonly SearchKind[];
  hint?: string | null;
}

const group = (id: string, label: string, items: PaletteItem[]): PaletteGroup[] => (items.length > 0 ? [{ id, label, items }] : []);

/** The dates a search keeps to, in words. `until` is the first day left out. */
function datesNote({ since, until }: DateBounds, locale: string, t: Verbs['t']): string | null {
  if (!since && !until) return null;
  const last = until && new Date(until.getFullYear(), until.getMonth(), until.getDate() - 1);
  if (!since) return t('commandPalette:palette.dates.until', { until: mediumDate(last!, locale) });
  if (!last) return t('commandPalette:palette.dates.since', { since: mediumDate(since, locale) });
  return t('commandPalette:palette.dates.between', { since: mediumDate(since, locale), until: mediumDate(last, locale) });
}

/** A user's newest threads, everywhere or in one workspace (the list the sidebar reads). */
function useRecentThreads(workspaceId: string | null) {
  const { data, isLoading } = useQuery(
    workspaceId
      ? workspaceThreadsQuery(workspaceId, RECENT_THREADS)
      : recentThreadsQuery(RECENT_THREADS),
  );
  return { threads: data?.threads ?? [], loading: isLoading };
}

/**
 * The rows of one view of the palette. Every source is mounted once and
 * asked only for what the view shows: the newest threads (everywhere or in
 * the view's workspace), each pack's kind, the server's capped search for a
 * view of everything, its pages of one kind for a view of that kind, and
 * what the browser holds (`local`). A kind shows the same whether its prefix
 * asked for it or its group opened it. Local rows answer on every keystroke;
 * Enter waits (`rowsPending`) only for rows that may land above the first
 * the reader saw: what a pack's kind says the words most likely name (the
 * chart of a typed ticker), the recent threads on a cold open, and the
 * server where it is the only source, or where nothing but Ask matched while
 * it answers. Dates typed with the words (`after:7d`) keep it to threads and
 * what was said in them, and files, since nothing else has a date.
 */
export function useViewResult({ place, lens }: ViewSpec, query: string, v: Verbs, local: LocalSources): ViewResult {
  const { t } = v;
  // A term's view searches for the term, and for what is typed with it.
  const about = isTermLens(lens) ? lens : null;
  const typed = about ? `${about.term} ${query}`.trim() : query;
  const locale = useLocale();
  const today = localDayStart(useNow());
  const dated = useMemo(() => readDates(typed, new Date(today)), [typed, today]);
  const { text } = dated;
  const inDates = !!dated.since || !!dated.until;
  // One array per query, not per render: the preview pane parses its turn
  // again, and scrolls back to the first match, when its words change.
  const words = useMemo(() => queryWords(text), [text]);
  const searching = words.length > 0;
  const within = searchWithin(place, dated);
  // A share link pasted whole is the one thing it names, whatever is being
  // searched, so nothing else is looked for.
  const link = readSharedLink(query);
  const opens = useQuery({ ...linkOpensQuery(link?.code ?? ''), enabled: !!link });
  const features = useFeatures();
  const view = link ? 'link' : isTermLens(lens) ? 'about' : lens ? lens.kind : place?.kind === 'thread' ? 'thread' : 'all';

  const recent = useRecentThreads(place?.kind === 'workspace' ? place.workspaceId : null);
  const offered = useServerPacks();
  const kinds = usePackFinds({ query: inDates ? '' : query, view, inPlace: !!place, verbs: v, offered });
  const capped = useConversationSearch(text, SERVER_LIMIT, view === 'all' && searching, within);
  const threadPages = useSearchPages(text, 'threads', view === 'threads', within);
  // A term's view asks for its threads with its first page of
  // conversations, in one request: its threads never page.
  const turnPages = useSearchPages(text, 'turns', view === 'turns' || view === 'about' || view === 'thread', within, view === 'about' ? ABOUT_FIRST : undefined);
  const filePages = useSearchPages(text, 'files', view === 'files', within);

  const pages = view === 'threads' ? threadPages : view === 'files' ? filePages : view === 'turns' || view === 'about' || view === 'thread' ? turnPages : null;
  // What the server searched instead of words nothing says: the ones its rows hold.
  const corrected = view === 'all' ? capped.corrected : (pages?.corrected ?? null);
  const said = useMemo(() => (corrected ? queryWords(corrected) : words), [corrected, words]);
  // Where each thread with a conversation match has its first, for its own row to open.
  const foundIn = new Map<string, Found>();
  for (const hit of view === 'all' ? capped.answer.turns : view === 'about' ? turnPages.turns : []) {
    if (!foundIn.has(hit.thread_id)) foundIn.set(hit.thread_id, foundOf(hit, said));
  }

  const recentThreads = recent.threads.filter((thread) => inBounds(thread.updated_at, dated));
  const recentRows = recentThreads.map((thread) => threadRow(threadOfList(thread, v), v, foundIn.get(thread.thread_id)));
  const kindsWaiting = !inDates && kinds.some((found) => found.waits);
  const noMatches = (rows: readonly unknown[], pending: boolean, failure: SearchFailure | null = null) =>
    searching && rows.length === 0 && !pending && !failure ? t('commandPalette:palette.noMatches') : null;
  // Before a word is typed, a view of threads (or a workspace) lists its newest.
  const newest = (): Shown => ({
    groups: group('recent', t('commandPalette:palette.group.recent'), recentRows.slice(0, RECENT_SHOWN)),
    pending: recent.loading,
    hint: recent.loading || (recentRows.length > 0 && !inDates) ? null : t(`commandPalette:palette.${inDates ? 'dates.wordsNeeded' : 'scope.noThreads'}`),
  });
  // Every thread whose title matches: the recent ones at once, the server's pages after them.
  const allThreads = (served: typeof threadPages.threads) =>
    mergeThreads(
      findItems(recentRows, words, RECENT_THREADS),
      served.map((hit) => threadRow(threadOfHit(hit, v), v, foundIn.get(hit.thread_id))),
      said,
      Infinity,
    ).hits.map((hit) => hit.item);
  const turnRows = (inThread = false) => turnPages.turns.map((hit) => turnRow(hit, said, v, { inThread }));

  const shown = ((): Shown => {
    switch (view) {
      case 'link': {
        if (!link) return { groups: [] };
        if (apiErrorStatus(opens.error) === 404) return { groups: [], hint: t('commandPalette:palette.link.unavailable') };
        const read = { opens: opens.data, hasDrive: isFeatureEnabled(features.data, 'drive'), pending: opens.isLoading || features.isLoading };
        return { groups: group('link', t('commandPalette:palette.group.link'), [sharedLinkRow(link, read, v)]), pending: read.pending };
      }
      case 'all': {
        if (!searching && (place || inDates)) return newest();
        if (!searching) {
          // Recent places, newest first: threads and what each pack's kind used lately.
          const mixed = [
            ...recentRows.slice(0, 5).map((item, i) => ({ item, at: Date.parse(recentThreads[i].updated_at ?? '') || 0 })),
            ...kinds.flatMap((found) => found.recent),
          ].sort((a, b) => b.at - a.at);
          return {
            groups: [
              ...group('recent', t('commandPalette:palette.group.recent'), mixed.slice(0, 6).map((row) => row.item)),
              ...group('actions', t('commandPalette:palette.group.actions'), local.actions.slice(0, 3)),
            ],
          };
        }
        const { answer } = capped;
        const localThreads = findItems(recentRows, words, CAP.threads);
        const threads = mergeThreads(
          localThreads,
          answer.threads.map((hit) => threadRow(threadOfHit(hit, v), v, foundIn.get(hit.thread_id))),
          said,
          CAP.threads,
        );
        const turns = answer.turns.map((hit, rank) => ({ item: turnRow(hit, said, v), rank }));
        const files = answer.files.map((hit, rank) => ({ item: fileRow(hit, v), rank }));
        const more = {
          threads: threads.more || !!answer.next_cursor.threads,
          turns: turns.length > CAP.turns || !!answer.next_cursor.turns,
          files: files.length > CAP.files || !!answer.next_cursor.files,
        };
        // With nothing but Ask found here, Enter waits for the server's
        // answer rather than asking: what was typed most likely names
        // something it holds. A row found here stays the one Enter takes.
        const onlyAsk = (found: number) => found === 0 && capped.settling;
        const serverShown = { failure: capped.failure, failedKinds: capped.failedKinds };
        if (place || inDates) {
          // A workspace's own (or those dates') threads, conversations and files, each group opening whole.
          const items = { threads: threads.hits, turns: turns.slice(0, CAP.turns), files: files.slice(0, CAP.files) };
          const groups = (['threads', 'turns', 'files'] as const).map((kind) =>
            serverGroup(kind, items[kind].map((hit) => hit.item), more[kind], t),
          );
          return {
            groups: groups.filter((g) => g.items.length > 0),
            rowsPending: recent.loading,
            serverMayLead: onlyAsk(localThreads.length),
            ...serverShown,
          };
        }
        const found = {
          threads: threads.hits,
          turns: turns.slice(0, CAP.turns),
          files: files.slice(0, CAP.files),
          kinds: PACK_KINDS.flatMap(({ kind, pack, entry }, i) => (offered.has(pack) ? [{ kind, label: entry.words(t).group, hits: kinds[i].hits }] : [])),
          workspaces: findItems(local.workspaces, words, CAP.workspaces),
          skills: findItems(local.skills, words, CAP.skills),
          places: findItems([...local.pages, ...local.settings], words, CAP.places),
          actions: findItems(local.actions, words, CAP.actions),
        };
        const here = [localThreads, ...found.kinds.map((kind) => kind.hits), found.workspaces, found.skills, found.places, found.actions];
        return {
          groups: arrangeSearch(found, more, t),
          rowsPending: kindsWaiting || recent.loading,
          serverMayLead: onlyAsk(here.reduce((n, hits) => n + hits.length, 0)),
          ...serverShown,
        };
      }
      case 'thread': {
        // What was said in the thread, a page at a time with nothing capped.
        if (!searching) return { groups: [], hint: t('commandPalette:palette.scope.threadHint') };
        const rows = turnRows(true);
        const { settling, pending, failure } = turnPages;
        return { groups: group('turns', t('commandPalette:palette.group.turns'), rows), rowsPending: settling, pending, failure, hint: noMatches(rows, pending, failure) };
      }
      case 'about': {
        // The threads that name it come first and stay at their first page,
        // so a page of conversations added at the end never lands above them.
        const term = about?.term ?? '';
        const aboutKind = about ? packKind(about.of)?.about : undefined;
        const words = aboutKind?.words(term, t);
        return {
          groups: [
            ...(aboutKind && words ? group('about', words.head, [aboutKind.row(term, v)]) : []),
            ...group('threads', words?.threads ?? t('commandPalette:palette.group.threads'), allThreads(turnPages.threads)),
            ...group('turns', t('commandPalette:palette.group.turns'), turnRows()),
          ],
          pending: turnPages.pending,
          failure: turnPages.failure,
          failedKinds: turnPages.failedKinds,
        };
      }
      case 'threads': {
        if (!searching) return newest();
        // The recent threads matched at once lead, so Enter waits for nothing.
        const rows = allThreads(threadPages.threads);
        const { pending, failure } = threadPages;
        return { groups: group('threads', t('commandPalette:palette.group.threads'), rows), pending, failure, hint: noMatches(rows, pending, failure) };
      }
      case 'turns':
      case 'files': {
        if (!searching) return { groups: [], hint: t(view === 'files' ? 'commandPalette:palette.scope.filesHint' : 'commandPalette:palette.scope.turnsHint') };
        // The server is their only source, so Enter waits for it.
        const pages = view === 'files' ? filePages : turnPages;
        const rows = view === 'files' ? filePages.files.map((hit) => fileRow(hit, v)) : turnRows();
        const { settling, pending, failure } = pages;
        return { groups: group(view, t(`commandPalette:palette.group.${view}`), rows), rowsPending: settling, pending, failure, hint: noMatches(rows, pending, failure) };
      }
      case 'workspaces': {
        const rows = searching ? findItems(local.workspaces, words, Infinity).map((hit) => hit.item) : local.workspaces;
        return { groups: group('workspaces', t('commandPalette:palette.group.workspaces'), rows), hint: noMatches(rows, false) };
      }
      case 'actions': {
        // The app's actions and pages; settings are found by name.
        const matched = (items: PaletteItem[]) => (searching ? findItems(items, words, Infinity).map((hit) => hit.item) : items);
        const groups = [
          ...group('actions', t('commandPalette:palette.group.actions'), matched(local.actions)),
          ...group('places', t('commandPalette:palette.group.places'), searching ? matched([...local.pages, ...local.settings]) : local.pages),
        ];
        return { groups, hint: groups.length === 0 ? t('commandPalette:palette.noMatches') : null };
      }
      default: {
        // A pack's kind alone: what it used lately until a word is typed.
        const at = PACK_KINDS.findIndex((entry) => entry.kind === view);
        if (at < 0) return { groups: [] };
        const found = kinds[at];
        const words = PACK_KINDS[at].entry.words(t);
        const rows = searching ? found.hits.map((hit) => hit.item) : found.recent.map(({ item }) => item);
        return {
          groups: group(view, searching ? words.group : t('commandPalette:palette.group.recent'), rows),
          rowsPending: found.waits,
          hint: searching ? noMatches(rows, found.loading) : rows.length === 0 ? words.hint : null,
        };
      }
    }
  })();

  // ⌘↵ asks the place's agent, or where new work goes; a prefix says what is
  // being looked for, so it asks nothing. The Ask row is a view of
  // everything's (a place's included) last row.
  const ask = lens?.via === 'prefix' ? null : askRow(place, typed, v);
  const failure = shown.failure ?? null;
  // A kind the server ran out of time on is said once, above the rows; the others still show.
  const kindsNote = (shown.failedKinds ?? []).map((kind) => t(`commandPalette:palette.kindFailed.${kind}`)).join(' ') || null;
  const answer = failure === 'busy' ? t('commandPalette:palette.busy') : failure ? t('commandPalette:palette.searchFailed') : (kindsNote ?? shown.hint ?? null);
  const notes = [
    datesNote(dated, locale, t),
    corrected && shown.groups.length > 0 ? t('commandPalette:palette.corrected', { query: text.trim(), corrected }) : null,
    answer,
  ];
  return {
    groups: lens || !ask ? shown.groups : [...shown.groups, { id: 'ask', label: t('commandPalette:palette.group.ask'), items: [ask] }],
    rowsPending: searching && !!shown.rowsPending,
    serverMayLead: searching && !!shown.serverMayLead,
    pending: !!shown.pending,
    note: notes.filter(Boolean).join(' ') || null,
    ask,
    words: said,
    loadMore: pages?.loadMore ?? null,
    // A file has no preview; a thread's own search shows its latest exchange until a row is picked.
    preview: !pages || view === 'files' ? null : { fallback: place?.kind === 'thread' ? { kind: 'thread', threadId: place.threadId, conversationOf: place.conversationOf } : undefined },
  };
}
