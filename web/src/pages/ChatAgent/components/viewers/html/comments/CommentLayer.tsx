import React, { useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useArtifactStatus, useMarkArtifactCommentsRead } from '@/hooks/useArtifact';
import { unreadComments } from '@/lib/artifactCommentReads';
import { storageUser } from '@/lib/userStorage';
import { AnimatePresence } from '@/lib/framer';
import { useStableHandler } from '@/hooks/useStableHandler';
import type { ArtifactComment, ArtifactCommentAnchor } from '@/types/api';
import type { Draft } from './boxReducer';
import type { Pictured } from '../../comments/region/regionPictures';
import { basename } from '../../../../utils/fileRefResolver';
import { useWorkspaceFolders } from '../../../../contexts/WorkspaceContext';
import type { FrameView } from '../BridgedFrame';
import type { PageAnchorItem, PagePick } from '../pageProtocol';
import type { PageBridge } from '../usePageBridge';
import { inHand, pressAnswer, type BoxOf } from './boxReducer';
import { CommentCard, type CardPlace } from './CommentCard';
import { CommentComposer, type ComposerMode } from './CommentComposer';
import { CommentDestination } from './CommentDestination';
import { CommentLayerContext } from './commentLayerContext';
import { useCommentStore } from './artifactCommentStore';
import { placeFor, type CommentPlace, type CommentStore, type OwnerMoves } from './commentStore';
import { useCommentSurface } from './commentSurface';
import { CommentList, DraftCard } from './CommentList';
import { CommentPins } from './CommentPin';
import { CommentPopover } from './CommentPopover';
import { draftHeading, partEntries, partLabels } from '../../../artifactComments/anchorKinds';
import { ModeHintBar } from './ModeHintBar';
import { PickOverlays } from './PickOverlays';
import { DRAFT_ID, placePins } from './pinPlaces';
import { spotOutlines } from './spotOutlines';
import type { CommentIntent } from '../../../artifactComments/destinations';
import { useBoxPlacement } from './useBoxPlacement';
import { dropSentDraft } from './commentDrafts';
import { openingBox, useKeptDraft } from './useKeptDraft';
import type { CommentUi } from './useCommentUi';
import { useContentSize } from './useContentSize';
import { useHeldModifier } from './useHeldModifier';
import { useBoxMachine } from './useBoxMachine';
import { useEachKeptWhileFading } from './useKeptWhileFading';
import { useListView } from './useListView';
import { useModeKeys } from './useModeKeys';
import { usePageReports, type PickHow } from './usePageReports';
import { useReadWhileOpen } from './useReadWhileOpen';
import { useReplyPulse } from './useReplyPulse';
import './CommentLayer.css';

/** Below this width the card opens under its pin, and the list covers the page. */
const NARROW = 560;
/**
 * The box over a pin, in px. The English ticked footer ("For the agent",
 * Send now, "Add to queue ↵") measures 297 px in the UI face, and a card's
 * reply box gives it 44 px less than the box; this leaves both some slack.
 * Narrower, the buttons wrap below the label rather than squeeze it.
 */
const BOX_WIDTH = 352;
const EMPTY: ArtifactComment[] = [];
const OVER: CardPlace = { kind: 'over' };

/** A box over the page, with what it is called and what it holds: kept as it was while it leaves. */
interface Box {
  key: string;
  label: string;
  of: BoxOf;
}

export interface CommentLayerProps {
  tabId: string;
  workspaceId: string;
  /**
   * What the frame was opened on, as the tab holds it: a workspace file,
   * which a link inside it can move the frame from (`bridge.path`), or a
   * chart, a Drive file or a group chat's file, which stays what was opened.
   * How its comments read is the surface's (`CommentSurface`); where they
   * are kept, its store's (`CommentStore`).
   */
  target: CommentPlace;
  bridge: PageBridge;
  view: FrameView;
  /** The tab is the one in front of an active panel: keys and asks are its. */
  active: boolean;
  ui: CommentUi;
  /** What a click picks in this viewer, said while the mode is on; left out, a page's. */
  modeHint?: string;
  /** What a tap picks, said in its place on a touch screen; left out, a page's. */
  touchHint?: string;
  /** The viewer's scroll bars, which the hint at the pane's foot stays clear of; none over a framed page. */
  insets?: { bottom: number; right: number } | null;
  /**
   * Words in a viewer drawn in the app as a pick, for the selection
   * toolbar's Comment (`ui.commentOnWords`); left out where the viewer takes
   * none. A framed page offers its own words, through the chip.
   */
  pickWords?: (range: Range) => PagePick | null;
  /** Whether words are in the viewer, so the toolbar offers Comment only on them. */
  holdsWords?: (range: Range) => boolean;
  /**
   * Readies a new comment's anchor as it is saved: a viewer whose boxes are
   * pictured for the agent writes the pictures then, so a box let go writes
   * none. Asked only for a draft on the document on screen. Left out, the
   * anchor is saved as picked.
   */
  beforeSave?: (anchor: ArtifactCommentAnchor) => Promise<Pictured>;
  /**
   * The live file's hash where the surface already holds it (a Drive file's
   * `sha256`), stored with a new comment on it. Left out, a workspace file's
   * is read off its computer while a comment is written.
   */
  fileSha?: string | null;
  /**
   * A comment's box opens over or under its spot rather than beside its pin,
   * so what was boxed or selected stays in view, wherever the pane has the
   * room. False opens it beside its pin.
   */
  keepSpotClear?: boolean;
  /**
   * Shows a comment on another timeframe of the chart: the chart moves there
   * and its card opens. Given, the list names the ticker's other timeframes'
   * comments after the chart's own; left out (a file), it names none.
   */
  openOther?: (path: string, commentId: string) => void;
}

/**
 * The comment layer over the owner's live HTML file: pins where the owner
 * commented, the outline of what a click would pick while comment mode is
 * on, the offer to comment on selected words, the boxes a new comment is
 * written in and a comment's card opens in, and the list of every comment.
 *
 * The comments are the record's of the file the frame holds: the one the tab
 * opened, or another its links led to. The layer makes that file's record if
 * it has none, as opening it in a tab would, so where its comments go is the
 * server's answer from the start; the toolbar hears which file it is.
 *
 * The document only reports (`usePageReports`), and a comment is only ever
 * written from the owner's own action here. What is open over the page and
 * in the list moves through `boxReducer`. Where the comments are read from
 * and written to is the surface's store (`CommentStore`): the owner's records
 * unless it provides another.
 */
export default function CommentLayer(props: CommentLayerProps): React.ReactElement | null {
  const store = useCommentStore(props.target.kind);
  // A store's hooks are the layer's: another store is another layer.
  return store && <Layer key={store.key} store={store} {...props} />;
}

function Layer({
  store, tabId, workspaceId, target, bridge, view, active, ui, modeHint, touchHint, insets, pickWords, holdsWords, beforeSave, fileSha, keepSpotClear = true, openOther,
}: CommentLayerProps & { store: CommentStore }): React.ReactElement {
  const { t } = useTranslation();
  const { readOnly, shows } = useCommentSurface();
  const [root, setRoot] = useState<HTMLDivElement | null>(null);
  const size = useContentSize(root);
  const narrow = size.width > 0 && size.width < NARROW;

  // The file the frame holds, as its hello named it; until it says, the one
  // opened. Only a workspace file's frame moves between files: a Drive file or
  // a chart is the record it was opened on, whatever its page says, since a
  // page's script can send a hello of its own naming another record.
  const rootDir = useWorkspaceFolders()?.rootDir;
  const opened = placeFor(target.kind, target.path, rootDir).path;
  const held = placeFor(target.kind, (target.kind === 'file' ? bridge.path : null) ?? target.path, rootDir);
  const docPath = held.path;
  const { showDoc } = ui;
  useEffect(() => showDoc(tabId, opened, docPath), [showDoc, tabId, opened, docPath]);
  // Read only, there is no mode: nothing on the page is picked, and C does nothing.
  const setMode = readOnly ? null : (on: boolean) => ui.setMode(tabId, on);
  const mode = setMode !== null && ui.modeTab === tabId;
  // A chart is looked at far more often than commented on: its record is
  // made once comment mode is on, and only read until then.
  const listOpen = ui.listTab === tabId;
  const stored = store.useComments({
    workspaceId,
    path: docPath,
    ensure: held.kind === 'file' || mode,
    others: openOther ? { listed: listOpen } : null,
  });
  const { loaded, record } = stored;
  const elsewhere = record?.elsewhere ?? null;
  const artifactId = record?.artifact?.artifact_id ?? null;
  const recorded = stored.comments ?? EMPTY;
  const comments = useMemo(() => (shows ? recorded.filter(shows) : recorded), [recorded, shows]);
  const byId = useMemo(() => new Map(comments.map((c) => [c.comment_id, c])), [comments]);

  // A comment the chat or the list asked to show on what the frame holds.
  const askedHere = ui.focus?.kind === held.kind && placeFor(ui.focus.kind, ui.focus.path, rootDir).path === docPath;
  const doc = `${bridge.session}:${view.key}`;
  // A store that files its drafts apart keeps them under its own name.
  const place = { workspaceId, kind: store.drafts ? `${store.drafts}:${held.kind}` : held.kind, path: docPath };
  // Words picked in comment mode stay selected in a page that cannot mark
  // them, until their draft goes.
  const { box, dispatch, dispatchBox } = useBoxMachine(() => openingBox({ doc, listOpen, mode }, place, readOnly), {
    openList: () => ui.setList(tabId, true),
    clearSelection: () => bridge.post({ type: 'page:clear-selection' }),
  });
  if (box.doc !== doc) dispatchBox({ type: 'docChanged', doc });
  if (box.listOpen !== listOpen) dispatchBox({ type: 'listShown', open: listOpen, comments });
  if (box.mode !== mode) dispatchBox({ type: 'modeShown', on: mode });
  const { open } = box;
  const boxDraft = open?.kind === 'draft' ? open.draft : null;
  // The comment being written, in its box over the page or waiting in the list.
  const draft = boxDraft ?? box.listed?.draft ?? null;
  // Shut, the list still holds words written there, and only it leads back to them.
  const draftWaits = box.listed !== null && box.text.trim() !== '';
  const { showDraft } = ui;
  useEffect(() => {
    showDraft(tabId, draftWaits);
    return () => showDraft(tabId, false);
  }, [showDraft, tabId, draftWaits]);
  useKeptDraft({ ...place, box, draft, dispatchBox, askedHere });
  // The live file's hash, stored with a new comment. Read only once one is
  // being written: each read copies the file's whole list off the computer.
  const { data: status } = useArtifactStatus(record?.artifact, { enabled: !!record?.hashable && !!draft });
  const sending = store.useSending({
    workspaceId,
    path: docPath,
    draftPath: draft?.path ?? docPath,
    ui,
    to: box.to,
    onTo: (target) => dispatch({ type: 'to', target }),
  });
  const list = useListView(comments, byId, listOpen, box.filter, box.expandedId);

  // Words picked in comment mode stay marked in the page while their spot
  // shows: under the box, or in the list. Words the chip offered keep the
  // reader's own selection, as they always have; a mark under it would show
  // through only where the quote grew past it.
  const draftMarked = draft?.selected === true && (boxDraft !== null || listOpen);
  // The spots to find on this document: every comment on its file, and the
  // draft's while the frame shows the file it was picked on, so its outline
  // follows the document as it scrolls.
  const draftHere = !!draft && draft.path === docPath;
  const anchors = useMemo(() => {
    const items: PageAnchorItem[] = comments.map((c) => ({ id: c.comment_id, anchor: c.anchor }));
    if (draft && draftHere) {
      items.push(draftMarked
        ? { id: DRAFT_ID, anchor: draft.anchor, mark: true, draft: true }
        : { id: DRAFT_ID, anchor: draft.anchor, draft: true });
    }
    return items;
  }, [comments, draft, draftHere, draftMarked]);

  // A save that writes pictures first takes a moment: a pick meanwhile would
  // change a draft the save is about to end, so the page waits for it.
  const saving = useRef(false);
  // What `beforeSave` made of the draft's anchor: a retry after a failed save
  // sends it again rather than writing a second set of pictures.
  const prepared = useRef<{ from: ArtifactCommentAnchor; to: Pictured } | null>(null);
  // Every new comment starts here: a pick (comment mode), the words chip and
  // the selection toolbar, none of which a layer that only reads offers.
  const startDraft = (pick: PagePick, how: PickHow) => {
    if (!saving.current) dispatch({ type: 'pick', pick, path: docPath, ...how });
  };
  const closeBox = (of: BoxOf) => dispatch({ type: 'closeBox', of, keepHover: false });
  const leaveDraft = () => dispatch({ type: 'leave' });
  const escapeDraft = () => dispatch({ type: 'escape' });
  const exitMode = () => ui.setMode(tabId, false);
  const closeList = () => ui.setList(tabId, false);
  // Esc steps back one layer, wherever it was pressed (the page, the box,
  // the viewer): the draft over the page (or its question), then an open
  // card, then the mode, then the list. A draft waiting in the list takes its
  // own Esc (`DraftCard`), being where the key was pressed.
  const escapeOneLayer = () => {
    if (boxDraft) escapeDraft();
    else if (open?.kind === 'card') closeBox(open);
    else if (mode) exitMode();
    else if (listOpen) closeList();
  };
  const shownId = open?.kind === 'card' ? open.id : listOpen ? box.expandedId : null;
  const reports = usePageReports(bridge, view, mode, {
    anchors,
    draftSerial: box.serial,
    outlined: shownId,
    onHover: (hover) => dispatch({ type: 'hover', hover }),
    onPress: () => {
      dispatch({ type: 'pressAway' });
      return pressAnswer(box);
    },
    onPick: startDraft,
    // The page's keys reach the viewer only when they would here: C toggles
    // the mode, Esc steps back one layer. Neither writes anything.
    onKey: (key) => {
      if (key === 'c') setMode?.(!mode);
      else escapeOneLayer();
    },
  });
  const { positions, fresh, settled } = reports;

  // The selection toolbar's Comment on words in this viewer opens their box
  // as the chip's does, the words marked as words picked in the mode are.
  const takeWords = useStableHandler((range: Range) => {
    const pick = pickWords?.(range);
    if (pick) startDraft(pick, { selected: true, extend: false });
  });
  const { registerWordsTaker, askInChat: toChat } = ui;
  useEffect(
    () => (holdsWords && !readOnly ? registerWordsTaker(tabId, { holds: holdsWords, take: takeWords }) : undefined),
    [holdsWords, readOnly, registerWordsTaker, tabId, takeWords],
  );

  const askInChat = toChat ? (selection: PagePick) => {
    const box = root?.getBoundingClientRect();
    if (!box || selection.anchor.kind !== 'text' || !selection.anchor.quote) return;
    const { x, y, height } = selection.rect;
    toChat({
      text: selection.anchor.quote,
      rect: { left: box.left + x, top: box.top + y, bottom: box.top + y + height },
      ...(docPath !== opened ? { path: docPath } : {}),
    });
    // The reply box takes over from the chip; the words stay selected, as
    // the only mark of what it quotes.
    reports.clearSelection();
  } : undefined;
  useModeKeys(active, mode, setMode, escapeOneLayer, mode || listOpen);

  const places = placePins({
    comments,
    positions,
    fresh,
    settled,
    shown: view.shown,
    size,
    shownId,
    lists: list.lists,
    draft,
    draftHere,
    draftShown: boxDraft !== null || listOpen,
  });
  const { draftRect, draftPinned, rectOf, whereNow, landedAt, draftLanded } = places;
  const pinsHidden = !fresh || !view.shown;

  const expandInList = useBoxPlacement({
    focus: active && askedHere ? ui.focus : null,
    focusHandled: ui.focusHandled,
    loaded,
    bridge,
    view,
    reports,
    places,
    byId,
    keptIds: list.keptIds,
    box,
    dispatch,
  });

  /** Saves the comment being written with `make`, which writes it where its box said. */
  const saveDraft = async (make: (draft: Draft, to: Pictured) => Promise<ArtifactComment>) => {
    const serial = inHand(box)?.serial;
    if (!draft || serial === undefined) return;
    // Where the draft is kept, as it is now: the layer may move to another
    // workspace, or the account change, before the save comes back.
    const sent = { user: storageUser(), workspaceId, kind: place.kind, path: draft.path, anchor: draft.anchor, text: box.text };
    saving.current = true;
    let comment;
    try {
      const from = draft.anchor;
      // Pictures are cut from what is on screen: a draft carried onto another
      // document (a chart switched to another symbol) is saved without them.
      const to = !beforeSave || !draftHere ? { anchor: from } : prepared.current?.from === from ? prepared.current.to : await beforeSave(from);
      prepared.current = { from, to };
      comment = await make(draft, to);
    } finally {
      saving.current = false;
    }
    prepared.current = null;
    // Sent, so it is let go of where it was kept, whatever the layer shows
    // now; one closed before the save came back would bring it back.
    dropSentDraft(sent);
    // The new pin takes the draft's place until the page reports it.
    if (draftRect) reports.placeSpot(comment.comment_id, draftRect);
    dispatch({ type: 'saved', id: comment.comment_id, serial });
    if (draft.anchor.kind === 'text') {
      // Words picked in comment mode are let go with their draft (`useBoxMachine`).
      if (!draft.selected) bridge.post({ type: 'page:clear-selection' });
      reports.clearSelection();
    }
  };
  const saveTo = ({ draftRoute, layer, kind }: OwnerMoves) => async (intent: CommentIntent) => {
    const route = draftRoute(intent);
    if (!route) return;
    await saveDraft((on, to) => layer.actions.create({
      target: { kind, path: on.path },
      anchor: to.anchor,
      pictures: to.pictures,
      body: box.text.trim(),
      route,
      fileSha: on.path === docPath ? (fileSha ?? status?.live_sha256 ?? null) : null,
      title: on.title,
    }));
  };

  const shownComment = shownId ? (byId.get(shownId) ?? null) : null;
  useReadWhileOpen(artifactId, shownId, shownComment, active);
  const pulse = useReplyPulse(comments, loaded && !stored.fetching, shownId);
  const markRead = useMarkArtifactCommentsRead();
  // A chart's badge counts its ticker's other timeframes too, so marking
  // everything read covers theirs.
  const unreadIds = [...(artifactId && unreadComments(comments) > 0 ? [artifactId] : []), ...(elsewhere?.unreadIds ?? [])];

  const onPin = (comment: ArtifactComment) => {
    // A press outside a draft with words in it asks before it lets them go.
    if (boxDraft && box.text.trim()) dispatch({ type: 'askDiscard' });
    else if (listOpen) expandInList(comment);
    else if (open?.kind === 'card' && open.id === comment.comment_id) closeBox(open);
    else dispatch({ type: 'pinPressed', id: comment.comment_id });
  };
  const onRow = (comment: ArtifactComment) => {
    if (box.expandedId === comment.comment_id) dispatch({ type: 'collapse' });
    else expandInList(comment);
  };

  const renderCard = (comment: ArtifactComment, outdated: boolean, isOpen: boolean, place: CardPlace) => (
    <CommentCard
      comment={comment}
      outdated={outdated}
      open={isOpen}
      place={place}
      onDeleted={() => dispatch({ type: 'deleted' })}
    />
  );

  // The draft over the page takes more parts by a modifier click, or the
  // box's "Add a part" on a touch screen, when it is a list of parts. The
  // page owns both and reports them.
  const parts = boxDraft ? partLabels(t, boxDraft.anchor) : null;
  // A chip names its part by the entry it shows, so a press on a list the
  // page has since changed takes nothing out.
  const dropPart = (index: number) => {
    const part = boxDraft && partEntries(boxDraft.anchor)?.[index];
    if (part) bridge.post({ type: 'page:drop-part', part });
  };
  const takesParts = parts !== null;
  const adding = takesParts && reports.adding.next;
  const modifierHeld = useHeldModifier(mode && takesParts, reports.adding.held);
  const outlines = spotOutlines({
    draft: draft ? { anchor: draft.anchor, rect: draftRect, parts: reports.parts.get(DRAFT_ID) } : null,
    draftPinned,
    overPage: boxDraft !== null,
    shown: shownComment
      ? { anchor: shownComment.anchor, rect: rectOf(shownComment) ?? null, parts: reports.parts.get(shownComment.comment_id) }
      : null,
    hover: box.hover,
    addingParts: mode && takesParts,
    hidden: pinsHidden,
  });
  const openComment = open?.kind === 'card' ? (byId.get(open.id) ?? null) : null;
  const heading = draft ? draftHeading(t, draft.anchor) : null;
  const current: Box | null = open?.kind === 'draft' && heading
    ? { key: `draft:${open.serial}`, label: heading.label, of: { kind: 'draft', serial: open.serial } }
    : openComment
      ? {
          key: `card:${openComment.comment_id}`,
          label: t('pageViewer:comments.cardTitle', { number: openComment.number }),
          of: { kind: 'card', id: openComment.comment_id },
        }
      : null;
  const { shown: boxes, gone } = useEachKeptWhileFading(current);
  // Held where it was while the version on screen is not yet the one the
  // page reports for, and a box carried onto it until its pin is in view.
  const parked = box.carried === doc && (openComment ? !landedAt(openComment) : boxDraft !== null && !draftLanded());
  const currentPoint = !view.shown || parked
    ? null
    : boxDraft
      ? places.pinAt(null)
      : openComment
        ? places.pinAt(openComment.comment_id)
        : null;
  const popoverWidth = Math.max(220, Math.min(BOX_WIDTH, size.width - 24));
  const clear = !keepSpotClear ? null : boxDraft ? draftRect : openComment ? (rectOf(openComment) ?? null) : null;

  // The current box, which the mode's hint gives way to where it covers it.
  const boxRef = useRef<HTMLDivElement>(null);

  // The words being written, in the draft's box or its card in the list: the
  // same words either way, and the field takes the focus wherever they go.
  // Over the page the composer is the box and names the spot; in the list
  // the card around it does.
  const composer = (inList: boolean) => {
    const writing = {
      forAgent: box.forAgent,
      onForAgentChange: (on: boolean) => dispatch({ type: 'forAgent', on }),
      destination: sending.moves && <CommentDestination {...sending.moves.destination} />,
      confirmDiscard: box.confirmDiscard,
      onKeepWriting: () => dispatch({ type: 'keepWriting' }),
      onDiscard: () => dispatch({ type: 'endDraft', keepHover: false }),
      onClose: leaveDraft,
      takesFocus: inHand(box)?.takesFocus ?? true,
    };
    const as: ComposerMode = !inList && heading
      ? {
          kind: 'over',
          head: heading.label,
          // Parts listed one by one show as chips rather than a line of their names.
          quote: parts && parts.length > 1 ? null : heading.quote,
          fullQuote: draft?.anchor.kind === 'text',
          // The parts change only in comment mode, where the page's answer
          // is taken: outside it they are listed, with no way to add or drop.
          ...(parts && parts.length > 1
            ? { parts: { labels: parts, onDrop: mode ? dropPart : undefined } }
            : {}),
          ...(takesParts && mode
            ? { addPart: { on: adding, onToggle: () => bridge.post({ type: 'page:extend-next', on: !adding }) } }
            : {}),
          ...writing,
        }
      : { kind: 'list', ...writing };
    const field = { value: box.text, onChange: (text: string) => dispatch({ type: 'write', text }), placeholder: t('pageViewer:comments.placeholder'), mode: as };
    if (sending.calls) {
      const { Composer, create } = sending.calls;
      return <Composer {...field} replyTo={null} onSubmit={(call) => saveDraft((on, to) => create({ path: on.path, anchor: to.anchor }, call))} />;
    }
    const { draftRoute } = sending.moves;
    return <CommentComposer {...field} canQueue={draftRoute('queue') !== null} canSend={draftRoute('send') !== null} onSubmit={saveTo(sending.moves)} />;
  };

  return (
    <CommentLayerContext value={sending.calls ? { calls: sending.calls } : sending.moves.layer}>
      <div
        ref={setRoot}
        className="page-comments"
        data-mode={mode || undefined}
        data-narrow={narrow || undefined}
      >
        <CommentPins
          pins={places.pins}
          shownId={shownId}
          draftSerial={inHand(box)?.serial ?? null}
          pulse={pulse}
          madeId={box.madeId}
          size={size}
          pointerIn={reports.pointerIn}
          hidden={pinsHidden}
          scrolling={reports.scrolling}
          onPreview={() => bridge.post({ type: 'page:pointer-watch' })}
          onPin={onPin}
        />

        <PickOverlays
          mode={mode}
          boxOpen={open !== null && !takesParts}
          hover={box.hover}
          areaDrag={reports.areaDrag}
          picked={outlines.picked}
          area={outlines.area}
          parts={outlines.parts}
          scrolling={reports.scrolling}
          selection={boxDraft || readOnly ? null : reports.selection}
          size={size}
          drafting={draft !== null}
          onComment={(selection) => startDraft(selection, { selected: false, extend: false })}
          onAsk={askInChat}
        />

        {/* Gone while the list is open: the drawer's title sits where the hint
            is centred, and the list already says the mode is on. */}
        <ModeHintBar
          shown={mode && !listOpen}
          takesParts={takesParts}
          adding={adding}
          hint={modeHint}
          touchHint={touchHint}
          insets={insets}
          box={{ ref: boxRef, at: open && currentPoint ? `${open.kind}:${Math.round(currentPoint.x)}:${Math.round(currentPoint.y)}` : null }}
          size={size}
          onExit={exitMode}
        />

        <AnimatePresence initial={false}>
          {listOpen && (
            <CommentList
              key="list"
              comments={comments}
              filter={box.filter}
              onFilter={(filter) => dispatch({ type: 'filter', filter })}
              expandedId={box.expandedId}
              keptIds={list.keptIds}
              draft={box.listed && heading && (
                <DraftCard
                  label={heading.label}
                  quote={heading.quote}
                  tag={!draftHere
                    ? basename(box.listed.draft.path)
                    : draftRect ? null : t('pageViewer:comments.outdated')}
                  onLeave={leaveDraft}
                  onEscape={escapeDraft}
                >
                  {composer(true)}
                </DraftCard>
              )}
              onToggle={onRow}
              failed={stored.failed || elsewhere?.failed
                ? { onRetry: () => { stored.retry(); elsewhere?.retry(); } }
                : null}
              elsewhere={openOther && elsewhere?.here
                ? { here: elsewhere.here, comments: elsewhere.comments, onOpen: (o) => openOther(o.path, o.comment.comment_id) }
                : null}
              onMarkAllRead={unreadIds.length > 0 ? () => markRead.mutate(unreadIds) : null}
              renderCard={(c, expanded, onToggle) => renderCard(c, whereNow(c) === null, expanded, { kind: 'list', onToggle })}
              onClose={() => ui.setList(tabId, false)}
            />
          )}
        </AnimatePresence>

        {boxes.map((item) => {
          const isCurrent = item.key === current?.key;
          return (
            <CommentPopover
              key={item.key}
              open={isCurrent}
              point={isCurrent ? currentPoint : null}
              narrow={narrow}
              clear={isCurrent && clear ? { top: clear.y, bottom: clear.y + clear.height } : null}
              boundary={root}
              width={popoverWidth}
              label={item.label}
              boxRef={isCurrent ? boxRef : undefined}
              focus={item.of.kind === 'card' ? 'self' : open?.kind === 'draft' && !open.takesFocus ? 'none' : 'field'}
              arrival={isCurrent && openComment !== null && box.arrivalId === openComment.comment_id}
              replaced={current !== null}
              draft={isCurrent && boxDraft ? { words: !!box.text.trim() } : null}
              seeThrough={isCurrent && modifierHeld}
              onDismiss={() => closeBox(item.of)}
              onEscape={escapeOneLayer}
              onGone={() => gone(item.key)}
            >
              {!isCurrent ? null : boxDraft ? (
                composer(false)
              ) : openComment ? (
                renderCard(openComment, false, true, OVER)
              ) : null}
            </CommentPopover>
          );
        })}
      </div>
    </CommentLayerContext>
  );
}

