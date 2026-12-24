/**
 * The `@` bot menu takes the keys only while it has a row to pick: over rows
 * that cannot be picked, Enter still sends and the arrows still move the caret.
 */
import { useRef, useState } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { useBotMentions } from '../chat-input.useBotMentions';
import { BotMentionList } from '../chat-input.botMentionList';
import type { MentionBot } from '../chat-input.botMentions';

const ada: MentionBot = { bot_id: 'b-ada', name: 'Ada', handle: 'ada', ownerName: 'Alan', mine: true };
const axe: MentionBot = { bot_id: 'b-axe', name: 'Axe', handle: 'axe', ownerName: 'Alan', mine: true };
const bo: MentionBot = { bot_id: 'b-bo', name: 'Bo', handle: 'bo', ownerName: 'Beth', mine: false };

function Harness({ bots, onSend }: { bots: MentionBot[]; onSend: () => void }) {
  const ref = useRef<HTMLTextAreaElement>(null);
  const [message, setMessage] = useState('');
  const mentions = useBotMentions({ textareaRef: ref, message, setMessage, bots });
  return (
    <>
      {mentions.open && (
        <BotMentionList
          listRef={mentions.listRef}
          menu={mentions.menu}
          activeIndex={mentions.activeIndex}
          onSelect={mentions.select}
          onHover={mentions.setActiveIndex}
        />
      )}
      <textarea
        ref={ref}
        value={message}
        onChange={(e) => { setMessage(e.target.value); mentions.detectTrigger(e.target.value, e.target.selectionStart); }}
        onKeyDown={(e) => { if (!mentions.handleKeyDown(e) && e.key === 'Enter') onSend(); }}
      />
    </>
  );
}

const field = () => document.querySelector('textarea')!;

function typed(bots: MentionBot[], value: string) {
  const onSend = vi.fn();
  render(<Harness bots={bots} onSend={onSend} />);
  fireEvent.change(field(), { target: { value, selectionStart: value.length } });
  expect(document.querySelector('.mention-autocomplete')).not.toBeNull();
  return onSend;
}

beforeEach(() => {
  Element.prototype.scrollIntoView = vi.fn();
});

describe('the @ bot menu over rows that cannot be picked', () => {
  it("lets Enter send over a teammate's bot", () => {
    const onSend = typed([bo], 'look @b');
    expect(screen.getByText('Bo').closest('[data-slot=menu-item]')).toHaveAttribute('aria-disabled', 'true');
    fireEvent.keyDown(field(), { key: 'Enter' });
    expect(onSend).toHaveBeenCalledTimes(1);
  });

  it('leaves Tab and the arrows to the field over a bot the draft cannot call', () => {
    typed([ada, axe], '@ada look @ax');
    for (const key of ['ArrowDown', 'ArrowUp', 'Tab']) {
      expect(fireEvent.keyDown(field(), { key })).toBe(true);
    }
    expect(field()).toHaveValue('@ada look @ax');
  });

  it('keeps the keys while a row can be picked', () => {
    const onSend = typed([bo, ada], '@');
    expect(fireEvent.keyDown(field(), { key: 'ArrowDown' })).toBe(false);
    fireEvent.keyDown(field(), { key: 'Enter' });
    expect(onSend).not.toHaveBeenCalled();
    expect(field()).toHaveValue('@ada ');
  });
});
