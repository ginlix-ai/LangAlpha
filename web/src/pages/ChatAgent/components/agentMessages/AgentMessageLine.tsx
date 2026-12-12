import { useId, useState } from 'react';
import { ChevronRight, Mail, Merge, PanelRightOpen } from 'lucide-react';
import { cn } from '@/lib/utils';
import Markdown from '../Markdown';
import { RunStatus, type RunGlyphKind } from '../messageList/runCard';

/** What one line of an agent message says: a message this thread sent
 *  (`sent`) or one another agent sent it (`received`), the same line either way. */
export interface AgentMessageEntry {
  id: string;
  /** The glyph leading the line. A line inside a fold leaves it to the fold's row. */
  icon?: 'sent' | 'received';
  /** Who sent it, when the line says: the name, and the way to their thread. */
  who?: { name: string; onOpen?: () => void };
  /** The message's first words, as plain text. */
  preview: string;
  /** How a sent message stands. */
  status?: { glyph: RunGlyphKind; danger: boolean; words: string };
  /** Shows the whole message elsewhere (the panel). */
  onOpen?: () => void;
  /** The message's text, opened in place when there is no `onOpen`: where
   *  there is no panel to show it (a share). */
  expandable?: string;
  /** A title for the whole line. */
  hint?: string;
  /** How it stands, as a data attribute for the page's tests and styles. */
  state?: string;
}

// The sent side's line is a row of its own in a list, the received side's a
// line among a transcript's report lines, which sit flush.
const SENT_LINE = 'px-1';
const SENT_PRESS = 'hover:bg-(--color-bg-hover)';
const SENDER = 'min-w-0 max-w-[14rem] shrink truncate font-medium text-(--color-text-primary)';
const ICONS = { sent: Mail, received: Merge };

/**
 * One agent message as a line: the sender, its first words and how it stands.
 * The preview is the line's one way in, stretched over the whole line, so the
 * sender's name can sit above it as a button of its own. A click shows the
 * message in the panel (`onOpen`), or opens it in place (`expandable`).
 */
export function AgentMessageLine({ entry }: { entry: AgentMessageEntry }) {
  const { icon, who, preview, status, onOpen, expandable, hint, state } = entry;
  const [expanded, setExpanded] = useState(false);
  const bodyId = useId();
  const inPlace = !onOpen && expandable !== undefined;
  const press = onOpen ?? (inPlace ? () => setExpanded((v) => !v) : undefined);
  const Icon = icon ? ICONS[icon] : null;
  const Open = onOpen ? PanelRightOpen : ChevronRight;
  return (
    <div className="min-w-0 max-w-full">
      <div
        title={hint}
        data-message-status={state}
        className={cn(
          'relative flex min-h-[26px] w-full min-w-0 items-center gap-1.5 rounded-md text-[0.78125rem] text-(--color-text-secondary)',
          'group-focus-visible/report:ring-2 group-focus-visible/report:ring-ring',
          icon === 'sent' && SENT_LINE,
          press && cn('cursor-pointer hover:text-(--color-text-primary)', icon === 'sent' && SENT_PRESS),
        )}
      >
        {Icon && <Icon aria-hidden className="h-3 w-3 shrink-0" />}
        {who && (who.onOpen ? (
          <button
            type="button"
            className={cn(SENDER, 'tap-target [--tap-target-h:26px] relative z-10 cursor-pointer rounded-sm underline-offset-2 outline-hidden hover:underline focus-visible:ring-2 focus-visible:ring-ring')}
            onClick={who.onOpen}
          >
            {who.name}
          </button>
        ) : <span className={SENDER}>{who.name}</span>)}
        {who && (press || preview) && <span aria-hidden className="shrink-0">·</span>}
        {press ? (
          <button
            type="button"
            aria-expanded={inPlace ? expanded : undefined}
            aria-controls={inPlace ? bodyId : undefined}
            onClick={press}
            className={cn(
              'min-w-0 flex-1 truncate text-left outline-hidden after:absolute after:inset-0 after:rounded-md after:content-[""]',
              'focus-visible:after:ring-2 focus-visible:after:ring-ring',
            )}
          >
            <span data-testid="agent-message-preview">{preview}</span>
          </button>
        ) : preview && <span data-testid="agent-message-preview" className="min-w-0 flex-1 truncate">{preview}</span>}
        {status && <span className="flex shrink-0 items-center"><RunStatus glyph={status.glyph} danger={status.danger} words={status.words} /></span>}
        {who && press && (
          <Open aria-hidden className={cn('h-3 w-3 shrink-0 text-(--color-text-tertiary)', inPlace && expanded && 'rotate-90')} />
        )}
      </div>
      {inPlace && expanded && (
        <div id={bodyId} data-testid="agent-message-text" className="py-1.5 pl-[18px] text-(--color-text-primary) wrap-break-word">
          <Markdown variant="chat" content={expandable} className="text-base" />
        </div>
      )}
    </div>
  );
}
