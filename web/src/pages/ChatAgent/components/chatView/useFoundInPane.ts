import { useEffect, useRef } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocation } from 'react-router';
import { toast } from '@/components/ui/use-toast';
import { useArrival } from '../../hooks/useArrival';
import { readFind } from '../../utils/findRoute';
import { focusLandedMessage } from '../../utils/focusMessage';
import type { AnchorPart } from '../../utils/scrollDom';
import { blockOf, markWords, uncover, useWordMarks } from './searchMarks';
import type { Spot } from './transcriptFollow';
import { playEnter } from './useTurnJump';

/** How long a transcript that has its messages may take to draw the words. */
const DRAW_BUDGET_MS = 1500;

/** Brings `range` to the middle of each box that scrolls it: a result's own, then the pane. */
function centre(range: Range) {
  for (let box = range.startContainer.parentElement; box; box = box.parentElement) {
    if (!/auto|scroll/.test(getComputedStyle(box).overflowY)) continue;
    const [words, view] = [range.getBoundingClientRect(), box.getBoundingClientRect()];
    box.scrollTop += words.top + words.height / 2 - view.top - box.clientHeight / 2;
  }
}

/**
 * Lands on the words a search found in what the task `taskId` reported, in a
 * pane with no turns to page through: the last message that says them, or a
 * workflow's result, which stands in no message. They stay marked until the
 * reader clicks. A report that draws them nowhere says so.
 */
export function useFoundInPane({ taskId, root, ready, reveal, uncoverChat }: {
  taskId: string | undefined;
  root: HTMLElement | null;
  ready: boolean;
  reveal: (id: string, part?: AnchorPart, spot?: Spot) => boolean;
  /** Takes away what lies over the chat, so what this lands on is seen. */
  uncoverChat?: () => void;
}) {
  const { t } = useTranslation();
  const { search } = useLocation();
  const { hold } = useWordMarks(!!taskId);
  const frameRef = useRef(0);
  useEffect(() => (taskId ? () => cancelAnimationFrame(frameRef.current) : undefined), [taskId]);
  useArrival(!!taskId && !!root && ready, () => {
    cancelAnimationFrame(frameRef.current);
    // Back to the task as it was opened without a find leaves no marks of one.
    hold(null);
    const query = readFind(search)?.words;
    if (!root || !query) return;
    uncoverChat?.();
    const deadline = performance.now() + DRAW_BUDGET_MS;
    const run = () => {
      for (const said of [...root.querySelectorAll<HTMLElement>('[data-message-id], [data-run-result]')].reverse()) {
        const id = said.dataset.messageId;
        // Found again by its name, since a redraw replaces it.
        const now = () => [...root.querySelectorAll<HTMLElement>(id ? `[data-message-id="${CSS.escape(id)}"]` : '[data-run-result]')];
        const marks = markWords(root, now, query);
        const at = marks?.at();
        if (!marks || !at) continue;
        hold(marks);
        uncover(at);
        const block = blockOf(at);
        if (id) reveal(id, undefined, marks.at);
        else {
          centre(at);
          focusLandedMessage(said);
        }
        if (block) playEnter(block);
        return;
      }
      if (performance.now() < deadline) frameRef.current = requestAnimationFrame(run);
      else toast({ title: t('chatView:find.none') });
    };
    frameRef.current = requestAnimationFrame(run);
  });
}
