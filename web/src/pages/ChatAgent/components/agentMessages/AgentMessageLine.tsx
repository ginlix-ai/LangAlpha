import { Mail } from 'lucide-react';
import { cn } from '@/lib/utils';
import { RunStatus, type RunGlyphKind } from '../messageList/runCard';

/** What one line of a message this thread sent says. */
export interface AgentMessageEntry {
  id: string;
  /** The message's first words, as plain text. */
  preview: string;
  /** How it stands. */
  status?: { glyph: RunGlyphKind; danger: boolean; words: string };
  /** Shows the whole message elsewhere (the panel). */
  onOpen?: () => void;
  /** How it stands, as a data attribute for the page's tests and styles. */
  state?: string;
}

/**
 * One sent message as a line: an envelope, its first words and how it
 * stands. The preview is the line's one way in, stretched over the whole
 * line; a click shows the message in the panel (`onOpen`).
 */
export function AgentMessageLine({ entry }: { entry: AgentMessageEntry }) {
  const { preview, status, onOpen, state } = entry;
  return (
    <div className="min-w-0 max-w-full">
      <div
        data-message-status={state}
        className={cn(
          'relative flex min-h-[26px] w-full min-w-0 items-center gap-1.5 rounded-md px-1 text-[0.78125rem] text-(--color-text-secondary)',
          'group-focus-visible/report:ring-2 group-focus-visible/report:ring-ring',
          onOpen && 'cursor-pointer hover:bg-(--color-bg-hover) hover:text-(--color-text-primary)',
        )}
      >
        <Mail aria-hidden className="h-3 w-3 shrink-0" />
        {onOpen ? (
          <button
            type="button"
            onClick={onOpen}
            className={cn(
              'min-w-0 flex-1 truncate text-left outline-hidden after:absolute after:inset-0 after:rounded-md after:content-[""]',
              'focus-visible:after:ring-2 focus-visible:after:ring-ring',
            )}
          >
            <span data-testid="agent-message-preview">{preview}</span>
          </button>
        ) : preview && <span data-testid="agent-message-preview" className="min-w-0 flex-1 truncate">{preview}</span>}
        {status && <span className="flex shrink-0 items-center"><RunStatus glyph={status.glyph} danger={status.danger} words={status.words} /></span>}
      </div>
    </div>
  );
}
