/**
 * A group chat post's actions, Quote, Comment and Copy, in a small bar over
 * the post: shown once a mouse rests on it, on keyboard focus of the post, on a tap of its
 * bubble on a touch screen (which has no hover), and for words selected in
 * it, where the actions take those words.
 *
 * The bar sits in the post's own box, absolutely, so it moves nothing as it
 * comes and goes, scrolls with its post, and follows the post in the tab
 * order. It hangs over the bubble's top edge, clear of its words, at the far
 * corner of another's message and the near one of the reader's own (which
 * sits at the end), never past the list's edges nor over the line that
 * names a message's file.
 */
import { useEffect, useEffectEvent, useLayoutEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Check, Copy, MessageSquare, Quote } from 'lucide-react';
import { toast } from '@/components/ui/use-toast';
import { copyText } from '@/lib/clipboard';
import '../selectionQuote/SelectionQuote.css';
import { POST_ABOUT, POST_BODY, POST_FILES } from './postRows';
import type { ActionTarget } from './usePostActions';
import './PostActions.css';

const COPIED_MS = 1500;
/** How far the bar reaches down over the bubble's top padding. */
const OVERLAP = 8;
const EDGE = 4;


export function PostActionsBar({ target, end, onQuote, onComment, copyText: text, onDone }: {
  target: ActionTarget;
  /** The post sits at the end of the row (the reader's own in the chat). */
  end: boolean;
  onQuote: (words: string | null) => void;
  /** None where a comment cannot go (a comment itself). */
  onComment?: (words: string | null) => void;
  /** The whole post's words, for Copy with nothing selected. A message of
   *  files alone has none, and no Copy. */
  copyText: string;
  onDone: () => void;
}) {
  const { t } = useTranslation();
  const ref = useRef<HTMLDivElement>(null);
  const [place, setPlace] = useState<{ left: number; top: number } | null>(null);
  const [copied, setCopied] = useState(false);
  const words = target.via === 'selection' ? target.words ?? null : null;

  const measure = useEffectEvent(() => {
    const bar = ref.current;
    const row = bar?.parentElement;
    // The bubble, or for a message of files alone its files.
    const body = row?.querySelector(POST_BODY) ?? row?.querySelector(POST_FILES);
    if (!bar || !row || !body) return;
    const rowBox = row.getBoundingClientRect();
    const view = row.closest('[data-posts-scroll]')?.getBoundingClientRect();
    const w = bar.offsetWidth;
    const h = bar.offsetHeight;
    let left: number;
    let top: number;
    if (target.via === 'selection' && target.range) {
      // Over the first line chosen, or under the last where there is no room.
      const lines = Array.from(target.range.getClientRects()).filter((r) => r.width > 0);
      const first = lines[0] ?? target.range.getBoundingClientRect();
      const last = lines.at(-1) ?? first;
      const span = target.range.getBoundingClientRect();
      left = span.left + span.width / 2 - w / 2;
      top = first.top - h - EDGE;
      if (view && top < view.top + EDGE) top = last.bottom + EDGE;
    } else {
      const box = body.getBoundingClientRect();
      left = end ? Math.min(box.left, box.right - w) : Math.max(box.left, box.right - w);
      top = box.top - h + OVERLAP;
      // The line naming the file a message is about opens it: the bar goes
      // beside the line, or over it where the row is too narrow.
      const line = row.querySelector(POST_ABOUT)?.getBoundingClientRect();
      if (line) {
        left = end ? Math.min(left, line.left - w - EDGE * 2) : Math.max(left, line.right + EDGE * 2);
        if (left < rowBox.left || left + w > rowBox.right) top = line.top - h;
      }
      // A long post scrolled past its top keeps the bar in sight.
      if (view) top = Math.max(top, view.top + EDGE);
    }
    left = Math.max(rowBox.left, Math.min(left, rowBox.right - w));
    setPlace({ left: left - rowBox.left, top: top - rowBox.top });
  });

  useLayoutEffect(() => {
    measure();
    const scroller = ref.current?.closest('[data-posts-scroll]');
    let frame = 0;
    const schedule = () => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(measure);
    };
    scroller?.addEventListener('scroll', schedule, { passive: true });
    // The row narrows when a panel opens beside the list, not only with the window.
    const row = ref.current?.parentElement;
    const sized = new ResizeObserver(schedule);
    if (row) sized.observe(row);
    return () => {
      cancelAnimationFrame(frame);
      scroller?.removeEventListener('scroll', schedule);
      sized.disconnect();
    };
  }, [target]);

  useEffect(() => {
    if (!copied) return;
    const timer = setTimeout(() => setCopied(false), COPIED_MS);
    return () => clearTimeout(timer);
  }, [copied]);

  return (
    <div
      ref={ref}
      role="toolbar"
      aria-label={words ? t('bots:groupChat.actions.selected') : t('bots:groupChat.actions.label')}
      className="post-actions pop-in"
      style={{ left: place?.left ?? 0, top: place?.top ?? 0, visibility: place ? 'visible' : 'hidden' }}
      // Pressing a button must not collapse the selection it acts on.
      onMouseDown={(e) => e.preventDefault()}
      onKeyDown={(e) => {
        if (e.key !== 'Escape') return;
        e.stopPropagation();
        onDone();
        (ref.current?.parentElement as HTMLElement | null)?.focus();
      }}
      data-testid="post-actions"
    >
      <button type="button" className="selection-quote-action tap-target" onClick={() => onQuote(words)} data-testid="post-action-quote">
        <Quote className="h-4 w-4" />
        {t('bots:groupChat.actions.quote')}
      </button>
      {onComment && (
        <button type="button" className="selection-quote-action tap-target" onClick={() => onComment(words)} data-testid="post-action-comment">
          <MessageSquare className="h-4 w-4" />
          {t('bots:groupChat.actions.comment')}
        </button>
      )}
      {(words ?? text).trim() && (
      <button
        type="button"
        className="selection-quote-icon tap-target"
        title={t('context.quote.copy')}
        aria-label={copied ? t('context.quote.copied') : t('context.quote.copy')}
        onClick={() => {
          copyText(words ?? text).then(
            () => setCopied(true),
            () => toast({ variant: 'destructive', title: t('context.quote.copyFailed') }),
          );
        }}
        data-testid="post-action-copy"
      >
        {copied ? <Check className="h-4 w-4" /> : <Copy className="h-4 w-4" />}
      </button>
      )}
    </div>
  );
}
