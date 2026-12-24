import { useEffect, useEffectEvent, useReducer, useRef } from 'react';
import type { UseQueryResult } from '@tanstack/react-query';
import { useQueryClient } from '@tanstack/react-query';
import { useTranslation } from 'react-i18next';
import type { editor } from 'monaco-editor';
import { getEntry, isChangedRefusal } from '@/api/drive';
import { toast } from '@/components/ui/use-toast';
import { useSaveDriveFile } from '@/hooks/useDrive';
import { useLocale } from '@/hooks/useLocale';
import { queryKeys } from '@/lib/queryKeys';
import type { FileBody } from '@/pages/ChatAgent/components/filePanel/fileBody';
import { disposeEditorModel, newEditorModelPath } from '@/pages/ChatAgent/components/viewers/editorModels';
import type { DriveEntry } from '@/types/drive';
import { editReducer, isDirty, isPast, newSitting, VIEWING, type Content, type EditSession, type SaveRequest } from './driveEdit';
import { askBeforeUnload, draftOf, dropDraft, keepDraft } from './driveDrafts';
import { driveRefusal } from './driveRefusal';
import { drivePathKey } from './drivePaths';
import { memoState } from './memoMarks';

/** The head body as content an edit can be written over, or null while it has no hash. */
function asContent(body: FileBody | undefined): Content | null {
  return body?.content != null && body.version ? { sha: body.version, content: body.content } : null;
}

/**
 * The editor for the open file: one session, its saves and its conflicts.
 * "Theirs" is always the file's head as the page reads it (keyed by hash and
 * refreshed by the change feed), so a refused save or a review only has to
 * wait for the head to arrive, never fetch it a second time.
 */
export function useDriveEditor(
  space: string | null,
  path: string | null,
  entry: DriveEntry | undefined,
  head: UseQueryResult<FileBody>,
  /** The head's document is in view: the only view a kept draft reopens over (a past version, a record or a comparison never does). */
  atHeadDocument = true,
) {
  const { t } = useTranslation();
  const locale = useLocale();
  const queryClient = useQueryClient();
  const saveFile = useSaveDriveFile(space ?? '');
  const [raw, dispatch] = useReducer(editReducer, VIEWING);
  const editorRef = useRef<editor.IStandaloneCodeEditor | null>(null);

  // A session belongs to one file: another file in view is not being edited,
  // and the same path in another space is another file.
  const inView = raw.mode === 'editing' && raw.space === space && raw.path === path;
  const session: EditSession | null = inView ? raw : null;
  const state = session ?? VIEWING;
  const setNote = (text: string) => dispatch({ type: 'note', note: text });
  const dirty = isDirty(state);
  // The entry at the path, matched as the server matches names, since a link
  // may spell the path in another case.
  const entryId = entry && path !== null && drivePathKey(entry.path) === drivePathKey(path) ? entry.id : null;
  // Another file can take the path while the editor is open (the one it
  // opened on moved): its head is not this draft's, nor where it saves.
  const ours = !session?.entryId || session.entryId === entryId;
  /** No save under way and no conflict to settle first. */
  const ready = !!session && ours && session.save === 'idle' && !session.conflict;
  /** What the Save button and Enter read: ready, with unsaved text. */
  const canSave = ready && dirty;
  // "What changed?" is asked and sent only with a memo's save: a mark removed
  // while the editor was open leaves a note typed before it unsent.
  const asksWhy = memoState(entry).kind === 'memo';
  const noteToSend = (s: EditSession) => (asksWhy ? s.note.trim() || null : null);
  // The last head's bytes, kept on screen while the new head loads, are not
  // a base to write over nor what "theirs" is.
  const headContent = head.isPlaceholderData ? null : asContent(head.data);
  const theirs = session && ours && headContent && !isPast(session, headContent.sha) ? headContent : null;
  /** The file moved on under an open editor. */
  const behind = !!session && ours && !!entry?.sha256 && !isPast(session, entry.sha256) && session.save === 'idle' && !session.conflict;

  // The editor's model outlives its editor by design; it goes with the session.
  const modelPath = raw.mode === 'editing' ? raw.modelPath : null;
  useEffect(() => () => {
    if (modelPath) disposeEditorModel(modelPath);
  }, [modelPath]);
  useEffect(() => {
    if (raw.mode === 'editing' && !inView) dispatch({ type: 'close' });
  }, [raw, inView]);

  /**
   * Writes the model too, since a kept model only takes its first value from
   * props. Called after the action that moves the session: the model's write
   * reports itself as a change, and a change first would make the draft look
   * edited to the action that follows it.
   */
  const replaceDraft = (content: string) => {
    const model = editorRef.current?.getModel();
    if (model && model.getValue() !== content) model.setValue(content);
  };

  // Unsaved text is kept by the entry it was written for while it stays
  // unsaved, so the page left and come back to opens on it. A clean session
  // (saved, theirs taken) keeps nothing.
  useEffect(() => {
    const id = session?.entryId;
    if (!session || !id) return;
    if (dirty) keepDraft(id, { base: session.base, draft: session.draft, note: session.note, sitting: session.sitting });
    else dropDraft(id);
  }, [session, dirty]);

  // A kept draft asks before the window goes (driveDrafts); one too large to
  // keep asks while its editor is open.
  useEffect(() => {
    if (!dirty) return;
    // Its own listener: the store's is the same function, which one removal would take off for both.
    const onBeforeUnload = (e: BeforeUnloadEvent) => askBeforeUnload(e);
    window.addEventListener('beforeunload', onBeforeUnload);
    return () => window.removeEventListener('beforeunload', onBeforeUnload);
  }, [dirty]);

  // A kept draft reopens on its own base, so a file that moved on meanwhile
  // answers its save with the conflict, never a silent rebase.
  const resume = useEffectEvent((id: string) => {
    const kept = draftOf(id);
    if (!kept || !space || !path) return;
    dispatch({ type: 'open', space, path, entryId: id, sitting: newSitting(), modelPath: newEditorModelPath(path), base: kept.base, note: kept.note });
    dispatch({ type: 'change', draft: kept.draft });
  });
  const resumable = !session && atHeadDocument && entryId;
  useEffect(() => {
    if (resumable) resume(resumable);
  }, [resumable]);

  // With nothing unsaved the editor follows the file; with unsaved text the
  // pane says so, and the person decides when to look.
  const followSha = behind && !dirty ? theirs?.sha ?? null : null;
  const follow = useEffectEvent(() => {
    if (!theirs) return;
    dispatch({ type: 'rebase', base: theirs });
    replaceDraft(theirs.content);
  });
  useEffect(() => {
    if (followSha) follow();
  }, [followSha]);

  const start = () => {
    if (!space || !path || !headContent) return;
    dispatch({ type: 'open', space, path, entryId, sitting: newSitting(), modelPath: newEditorModelPath(path), base: headContent });
  };

  /** Ends the session as the person asked, unsaved text and all. */
  const close = () => {
    const id = session ? session.entryId : entryId;
    if (id) dropDraft(id);
    dispatch({ type: 'close' });
  };

  /**
   * The text in the editor. The model holds what was typed: a save pressed
   * straight after typing can arrive before the render that brings the last
   * keystrokes to state.
   */
  const typed = (s: EditSession) => editorRef.current?.getModel()?.getValue() ?? s.draft;

  /** Sends one request and reports each step under it, so only its own session hears. */
  const send = async (req: SaveRequest) => {
    if (!entry || !space) return;
    const keptId = session?.entryId ?? null;
    try {
      const saved = await saveFile.mutateAsync({ ...req, entry, onBusy: () => dispatch({ type: 'retrying', req }) });
      const sha = saved.sha256 ?? req.ifMatch;
      dispatch({ type: 'saved', req, sha, at: Date.now() });
      // The kept draft moves with the save here, not only through the session:
      // the editor may be gone by now (its panel tab put behind another), and
      // a draft left on the version this save replaced would reopen as unsaved.
      const kept = keptId ? draftOf(keptId) : undefined;
      if (keptId && kept && kept.sitting === req.sitting && kept.base.sha === req.ifMatch) {
        if (kept.draft === req.text) dropDraft(keptId);
        // The note went with this save, as the session's does; one typed while it was on its way is the next save's.
        else keepDraft(keptId, { ...kept, base: { sha, content: req.text }, note: req.note && kept.note.trim() === req.note ? '' : kept.note });
      }
    } catch (err) {
      if (isChangedRefusal(err)) {
        // The head moves on to the version that refused the save; a file
        // gone altogether has no version to compare with.
        const fresh = await queryClient
          .fetchQuery({ queryKey: queryKeys.drive.entry(space, req.path), queryFn: () => getEntry(space, req.path), staleTime: 0 })
          .catch(() => null);
        if (fresh?.is_text) {
          dispatch({ type: 'conflict', req });
          return;
        }
        dispatch({ type: 'save-failed', req });
        toast({ variant: 'destructive', title: t('drive:edit.gone') });
        return;
      }
      dispatch({ type: 'save-failed', req });
      const why = driveRefusal(err, t, {
        subject: entry.name,
        failed: t('drive:edit.saveFailed'),
        locale,
        // The editor holds no usage: a save refused for room says the Drive is full.
        usage: null,
      });
      toast({ variant: 'destructive', ...why.toast });
    }
  };

  /** Saves the draft over the content it was written on. */
  const save = async () => {
    // Not `canSave`: a save pressed straight after typing can arrive before
    // the render that makes the draft dirty, so the model's text decides.
    if (!session || !ready) return;
    const text = typed(session);
    if (text === session.base.content) return;
    const req: SaveRequest = { sitting: session.sitting, path: session.path, text, ifMatch: session.base.sha, note: noteToSend(session) };
    dispatch({ type: 'saving', req });
    await send(req);
  };

  /** Saves the draft over their content instead, matched on their hash. */
  const keepMine = () => {
    if (!session || !theirs) return;
    const req: SaveRequest = { sitting: session.sitting, path: session.path, text: typed(session), ifMatch: theirs.sha, note: noteToSend(session) };
    dispatch({ type: 'keep-mine', theirs, req });
    void send(req);
  };

  const takeTheirs = () => {
    if (!theirs) return;
    dispatch({ type: 'take-theirs', theirs });
    replaceDraft(theirs.content);
  };

  const review = () => dispatch({ type: 'review' });

  const change = (draft: string) => dispatch({ type: 'change', draft });

  return {
    state,
    session,
    dirty,
    /** The head the session conflicts with or fell behind, once it has arrived. */
    theirs,
    behind,
    editorRef,
    /** Whether the save asks "What changed?": the file is a memo. */
    asksWhy,
    /** Sets the "What changed?" a memo's save carries (`session.note`). */
    setNote,
    canSave,
    start,
    change,
    save,
    keepMine,
    takeTheirs,
    close,
    review,
  };
}

export type DriveEditor = ReturnType<typeof useDriveEditor>;
