/**
 * What a turn's files share however they are drawn, as a regular thread's
 * deck (`messageList/TurnFileCards`) or a bot's attachment
 * (`BotFileAttachment`): how a file is described and the entrance a turn's
 * ending gives them. Their menu is `TurnFileMenuItems`.
 */
import { useContext, useLayoutEffect, useState, type RefObject } from 'react';
import type { TFunction } from 'i18next';
import { fileExtension, fileKind } from '../../utils/filePaths';
import type { TurnFile } from '../../utils/turnFiles';
import { CollapseClockContext, playEntrance, turnEndDelays } from '../messageList/transcriptMotion';

/** The files drop into place from this far above, in px. */
const ENTER_RISE_PX = -6;

/**
 * Plays the files' entrance on `ref` when the reader watched the turn run
 * (`entering`, fixed at mount: only files arriving play it), in step with the
 * rest of the turn's ending (see turnEndDelays).
 */
export function useTurnFilesEntrance(ref: RefObject<HTMLElement | null>, entering: boolean): void {
  const [enter] = useState(entering);
  const clock = useContext(CollapseClockContext);
  useLayoutEffect(() => (
    enter && ref.current ? playEntrance(ref.current, ENTER_RISE_PX, turnEndDelays(clock).deck) : undefined
  ), [enter, clock, ref]);
}

/** What an edit changed, '' for a file only written. */
export function fileChange(file: TurnFile): string {
  return file.stats ? `+${file.stats.added} -${file.stats.removed}` : '';
}

/** A file's name, kind and extension, and its meta line: kind, extension and `change`. */
export function describeFile(file: TurnFile, t: TFunction, change: string) {
  const name = file.path.split('/').pop() || file.path;
  const kind = fileKind(file.path);
  const ext = fileExtension(file.path);
  const meta = [kind ? t(`chatView:chat.turnFiles.kind.${kind}`) : '', ext.toUpperCase(), change].filter(Boolean).join(' · ');
  return { name, kind, ext, meta };
}
