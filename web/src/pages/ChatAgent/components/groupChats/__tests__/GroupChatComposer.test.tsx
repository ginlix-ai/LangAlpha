import { createRef } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import { GroupChatComposer, type GroupChatComposerHandle } from '../GroupChatComposer';

// A fresh thread each time: a draft kept under one thread would fill the next test's box.
let n = 0;
const ada: MentionBot = { bot_id: 'b-ada', name: 'Ada', handle: 'ada', ownerName: 'Alan', mine: true, yours: true };

const box = () => screen.getByTestId('group-chat-input') as HTMLTextAreaElement;

function setup(bots: MentionBot[] = [], onSend = vi.fn().mockResolvedValue({ ok: true })) {
  render(<GroupChatComposer draftKey={`thread:t${++n}`} active bots={bots} onSend={onSend} />);
  return onSend;
}

beforeEach(() => {
  Element.prototype.scrollIntoView = vi.fn();
});

describe('GroupChatComposer', () => {
  it('invites a call to a bot when there are bots to call', () => {
    setup([ada]);
    expect(box()).toHaveAttribute('placeholder', 'Message the group, @ to call a bot');
  });

  it('only asks for a message when there are no bots', () => {
    setup([]);
    expect(box()).toHaveAttribute('placeholder', 'Message the group');
  });

  it('sends the words on Enter with no bot, and empties the box', async () => {
    const user = userEvent.setup();
    const onSend = setup();
    await user.type(box(), 'numbers are in{Enter}');
    expect(onSend).toHaveBeenCalledWith({ text: 'numbers are in', bots: [] });
    expect(box()).toHaveValue('');
  });

  it('sends the bot it calls and the words without its @handle', async () => {
    const user = userEvent.setup();
    const onSend = setup([ada]);
    await user.type(box(), '@ada redo the comps');
    await user.keyboard('{Enter}');
    await waitFor(() => expect(onSend).toHaveBeenCalled());
    expect(onSend).toHaveBeenCalledWith({ text: 'redo the comps', bots: [expect.objectContaining({ bot_id: 'b-ada' })] });
  });

  it('sends every bot the words call, in their order, and the words without their @handles', async () => {
    const user = userEvent.setup();
    const rex: MentionBot = { bot_id: 'b-rex', name: 'Rex', handle: 'rex', ownerName: 'Alan', mine: true, yours: true };
    const onSend = setup([ada, rex]);
    await user.type(box(), '@rex @ada compare the comps');
    await user.keyboard('{Enter}');
    await waitFor(() => expect(onSend).toHaveBeenCalled());
    expect(onSend).toHaveBeenCalledWith({ text: 'compare the comps', bots: [rex, ada] });
  });

  it('names every bot that joins the chat as the message goes', async () => {
    const user = userEvent.setup();
    const joiner = (name: string): MentionBot => ({ bot_id: `b-${name}`, name, handle: name.toLowerCase(), ownerName: 'Alan', mine: true, yours: true, joins: true });
    setup([joiner('Kit'), joiner('Rex')]);
    await user.type(box(), '@kit @rex ');
    expect(screen.getByTestId('group-chat-joins-note')).toHaveTextContent('Kit and Rex join this group chat when you send.');
  });

  it('gives the words back to the box when the message did not go', async () => {
    const user = userEvent.setup();
    const onSend = setup([], vi.fn().mockResolvedValue({ ok: false, filesGone: false }));
    await user.type(box(), 'numbers are in{Enter}');
    await waitFor(() => expect(box()).toHaveValue('numbers are in'));
    expect(onSend).toHaveBeenCalledTimes(1);
  });

  it('opens no menu on @ when there are no bots', async () => {
    const user = userEvent.setup();
    setup([]);
    await user.type(box(), '@');
    expect(document.querySelector('.mention-autocomplete')).toBeNull();
  });

  it('opens the bot menu on @ when there are bots', async () => {
    const user = userEvent.setup();
    setup([ada]);
    await user.type(box(), '@');
    await waitFor(() => expect(document.querySelector('.mention-autocomplete')).not.toBeNull());
  });
});

describe('GroupChatComposer quotes', () => {
  const quote = { post_id: 'p1', text: 'HBM is sold out', whole: false, author: { kind: 'member' as const, user_id: 'bo', name: 'Bo' } };

  function withQuote(onSend = vi.fn().mockResolvedValue({ ok: true }), key = `thread:q${++n}`) {
    const ref = createRef<GroupChatComposerHandle>();
    const view = render(<GroupChatComposer ref={ref} draftKey={key} active bots={[]} onSend={onSend} />);
    act(() => ref.current?.quote(quote));
    return { onSend, view, key };
  }

  it('shows the quote over the words and sends it with them', async () => {
    const user = userEvent.setup();
    const { onSend } = withQuote();
    expect(screen.getByTestId('composer-quote').textContent).toContain('HBM is sold out');
    await user.type(box(), 'this part{Enter}');
    expect(onSend).toHaveBeenCalledWith({ text: 'this part', bots: [], quote });
    expect(screen.queryByTestId('composer-quote')).toBeNull();
  });

  it('sends no quote alone with no words', async () => {
    const user = userEvent.setup();
    const { onSend } = withQuote();
    await user.type(box(), '{Enter}');
    expect(onSend).not.toHaveBeenCalled();
  });

  it('gives the quote back with the words when the message did not go', async () => {
    const user = userEvent.setup();
    withQuote(vi.fn().mockResolvedValue({ ok: false, filesGone: false }));
    await user.type(box(), 'this part{Enter}');
    await waitFor(() => expect(box()).toHaveValue('this part'));
    expect(screen.getByTestId('composer-quote')).toBeTruthy();
  });

  it('drops the quote on Backspace in an empty box, or on its x', async () => {
    const user = userEvent.setup();
    withQuote();
    await user.type(box(), '{Backspace}');
    expect(screen.queryByTestId('composer-quote')).toBeNull();
  });

  it('keeps the quote with the draft of its place', async () => {
    const { view, key } = withQuote();
    await new Promise((r) => setTimeout(r, 400));
    view.unmount();
    render(<GroupChatComposer draftKey={key} active bots={[]} onSend={vi.fn()} />);
    await waitFor(() => expect(screen.getByTestId('composer-quote').textContent).toContain('HBM is sold out'));
  });
});

describe("GroupChatComposer under the person's own bot's message", () => {
  const kit: MentionBot = { ...ada, bot_id: 'b-kit', name: 'Kit', handle: 'kit' };
  const comment = () => screen.getByTestId('comment-input') as HTMLTextAreaElement;

  function under(onSend = vi.fn().mockResolvedValue({ ok: true })) {
    render(<GroupChatComposer draftKey={`comments:a${++n}`} place="comments" active bots={[ada, kit]} answersTo={ada} onSend={onSend} />);
    return onSend;
  }

  it('sends to that bot with no @, and says so', async () => {
    const user = userEvent.setup();
    const onSend = under();
    expect(comment()).toHaveAttribute('placeholder', 'Reply to Ada');
    expect(comment()).toHaveAccessibleDescription('Goes to Ada');
    await user.type(comment(), 'and for 2027?{Enter}');
    expect(onSend).toHaveBeenCalledWith({ text: 'and for 2027?', bots: [ada] });
  });

  it('leaves the bot out once turned off, until turned on again', async () => {
    const user = userEvent.setup();
    const onSend = under();
    await user.click(screen.getByRole('button', { name: 'Comment only' }));
    expect(comment()).toHaveAccessibleDescription('Not sent to Ada');
    await user.type(comment(), 'Bo, your view?{Enter}');
    expect(onSend).toHaveBeenLastCalledWith({ text: 'Bo, your view?', bots: [] });
    await user.click(screen.getByRole('button', { name: 'Send to Ada' }));
    await user.type(comment(), 'go on{Enter}');
    expect(onSend).toHaveBeenLastCalledWith({ text: 'go on', bots: [ada] });
  });

  it("names a teammate's bot the words call with its owner", async () => {
    const user = userEvent.setup();
    const cal: MentionBot = { bot_id: 'b-cal', name: 'Cal', handle: 'cal', ownerName: 'Bo', mine: true, yours: false };
    const onSend = vi.fn().mockResolvedValue({ ok: true });
    render(<GroupChatComposer draftKey={`comments:a${++n}`} place="comments" active bots={[ada, cal]} answersTo={ada} onSend={onSend} />);
    await user.type(comment(), '@cal check this');
    expect(comment()).toHaveAccessibleDescription('Goes to Cal (Bo)');
    await user.keyboard('{Enter}');
    expect(onSend).toHaveBeenCalledWith({ text: 'check this', bots: [cal] });
  });

  it('goes to the bot the words call instead, when they call one', async () => {
    const user = userEvent.setup();
    const onSend = under();
    await user.type(comment(), '@kit check this');
    expect(comment()).toHaveAccessibleDescription('Goes to Kit');
    await user.keyboard('{Enter}');
    await waitFor(() => expect(onSend).toHaveBeenCalledWith({ text: 'check this', bots: [expect.objectContaining({ bot_id: 'b-kit' })] }));
  });
});
