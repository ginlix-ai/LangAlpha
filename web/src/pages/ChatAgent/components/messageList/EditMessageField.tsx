import { useLayoutEffect, useState, type KeyboardEvent, type RefObject } from 'react';
import { DraftTokenLayer } from '@/components/ui/chat-input.composerParts';
import { heldInDraft, readGivenBack, spellOutMentions, tokenMentions, withAdded } from '@/components/ui/chat-input.draftTokens';
import type { MentionedFile, TokenMention } from '@/components/ui/chat-input.types';
import { useWholeTokens } from '@/components/ui/chat-input.useDraftTokens';
import { useOwnBots } from '@/hooks/useBots';
import { isImeComposing } from '@/lib/ime';
import type { Bot } from '@/types/bots';
import '@/components/ui/chat-input.css';

interface Reading {
  /** The message as it goes out, which is what the box's host holds. */
  value: string;
  /** The same with each quote, thread and bot standing as its token, as the composer shows one. */
  draft: string;
  /** Kept when a token goes, for an undo that brings it back. */
  mentions: TokenMention[];
  /** It was read before the person's bots had loaded, so a bot in it is still its handle. */
  botless: boolean;
}

function read(value: string, bots: readonly Bot[]): Reading {
  const { text, mentions } = readGivenBack(value, [], [], { bots });
  return { value, draft: text, mentions: tokenMentions(mentions), botless: bots.length === 0 };
}

/** The same draft with its bots drawn. What its tokens stand for stays, deleted ones too, since an undo brings those back. */
function withBots({ value, draft, mentions }: Reading, bots: readonly Bot[]): Reading {
  const back = readGivenBack(draft, [], mentions, { bots });
  return { value, draft: back.text, mentions: tokenMentions([...mentions, ...back.mentions]), botless: false };
}

/** The box a sent message is edited in. Its host reads and writes the message as sent. */
export function EditMessageField({ textareaRef, value, onChange, onKeyDown }: {
  textareaRef: RefObject<HTMLTextAreaElement | null>;
  value: string;
  onChange: (value: string) => void;
  onKeyDown: (e: KeyboardEvent<HTMLTextAreaElement>) => void;
}) {
  const bots = useOwnBots();
  const [reading, setReading] = useState(() => read(value, bots));
  // An edit the session could not take comes back from the host.
  if (reading.value !== value) setReading(read(value, bots));
  else if (reading.botless && bots.length > 0) setReading(withBots(reading, bots));
  const { draft, mentions } = reading;
  const held = heldInDraft(mentions, draft);

  const change = (next: string, pasted: readonly MentionedFile[] = []) => {
    const all = tokenMentions(withAdded(mentions, pasted));
    const sent = spellOutMentions(next, heldInDraft(all, next));
    setReading({ ...reading, value: sent, draft: next, mentions: all });
    onChange(sent);
  };

  const whole = useWholeTokens({ textareaRef, text: draft, setText: change, mentions });

  useLayoutEffect(() => {
    const textarea = textareaRef.current;
    if (!textarea) return;
    textarea.style.height = 'auto';
    textarea.style.height = `${textarea.scrollHeight}px`;
  }, [textareaRef, draft]);

  return (
    <div className="relative">
      <DraftTokenLayer
        text={draft}
        tokens={[]}
        mentions={held}
        layerRef={null}
        onQuotePress={whole.handleQuotePress}
        className="inset-0 text-sm leading-relaxed"
      />
      <textarea
        ref={textareaRef}
        value={draft}
        onChange={(e) => change(whole.keepWhole(e))}
        onSelect={whole.handleSelect}
        onCopy={whole.handleCopy}
        onCut={whole.handleCopy}
        onPaste={whole.handlePaste}
        onKeyDown={(e) => {
          if (!isImeComposing(e) && whole.handleKeyDown(e)) return;
          onKeyDown(e);
        }}
        className="relative block w-full bg-transparent text-sm resize-none leading-relaxed overflow-hidden"
        style={{ color: 'var(--color-text-primary)' }}
        rows={1}
      />
    </div>
  );
}
