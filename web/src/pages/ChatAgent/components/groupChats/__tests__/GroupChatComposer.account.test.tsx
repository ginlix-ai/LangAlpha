/**
 * A send that fails after another account signed in on the page gives that
 * account none of it: not into its box, not into its drafts. The spot box's
 * reply follows the same rule.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { useState } from 'react';

vi.mock('@/config/hostMode', async (importOriginal) => ({ ...(await importOriginal<object>()), isPlatformMode: true }));
vi.mock('@/config/localUser', async (importOriginal) => ({ ...(await importOriginal<object>()), hasAuthEnv: true }));

import { draftKeys, flushDrafts, readDraft } from '@/lib/composerDrafts';
import { setStorageUser } from '@/lib/userStorage';
import type { ComposerMode } from '../../viewers/html/comments/CommentComposer';
import { GroupChatComposer } from '../GroupChatComposer';
import { GroupChatPanelContext, type GroupChatPanelHost } from '../groupChatPanel';
import type { SpotComment } from '../postSpots';
import SpotComposer from '../SpotComposer';

let n = 0;
const box = () => screen.getByTestId('group-chat-input') as HTMLTextAreaElement;

/** A send held until the test fails it. */
function heldSend() {
  let fail!: () => void;
  const onSend = vi.fn().mockImplementationOnce(() => new Promise((r) => { fail = () => r({ ok: false, filesGone: false }); }));
  return { onSend, fail: () => act(async () => fail()) };
}

beforeEach(() => {
  Element.prototype.scrollIntoView = vi.fn();
  setStorageUser('user-a');
});
afterEach(() => setStorageUser('test-user'));

describe('a failed send after another account signed in', () => {
  it('writes nothing into the other account\'s drafts when the box closed meanwhile', async () => {
    const key = draftKeys.thread(`acct${++n}`);
    const { onSend, fail } = heldSend();
    const view = render(<GroupChatComposer draftKey={key} active bots={[]} onSend={onSend} />);
    await userEvent.setup().type(box(), 'for A only{Enter}');
    view.unmount();
    setStorageUser('user-b');
    await fail();
    flushDrafts();
    expect(readDraft(key)).toBeNull();
    setStorageUser('user-a');
    expect(readDraft(key)).toBeNull();
  });

  it('puts nothing in the box the other account now sees', async () => {
    const key = draftKeys.thread(`acct${++n}`);
    const { onSend, fail } = heldSend();
    render(<GroupChatComposer draftKey={key} active bots={[]} onSend={onSend} />);
    await userEvent.setup().type(box(), 'for A only{Enter}');
    act(() => setStorageUser('user-b'));
    await fail();
    expect(box()).toHaveValue('');
  });

  it('gives a spot reply\'s words to nobody else', async () => {
    const host = { threadId: 'g1', me: { user_id: 'user-a', name: 'A' }, bots: [] } as unknown as GroupChatPanelHost;
    const reply: ComposerMode = { kind: 'reply' };
    const chain = { comment_id: 'c1', spot_quote: 'q', messages: [] } as unknown as SpotComment;
    let refuse!: () => void;
    const onChanged = vi.fn();
    function Box() {
      const [value, setValue] = useState('');
      return (
        <GroupChatPanelContext value={host}>
          <SpotComposer
            value={value}
            onChange={(v) => { onChanged(v); setValue(v); }}
            placeholder="Reply"
            onSubmit={() => new Promise((_, no) => { refuse = () => no(new Error('refused')); })}
            mode={reply}
            replyTo={chain}
          />
        </GroupChatPanelContext>
      );
    }
    render(<Box />);
    fireEvent.change(screen.getByTestId('spot-input'), { target: { value: 'for A only' } });
    fireEvent.click(screen.getByTestId('spot-send'));
    onChanged.mockClear();
    act(() => setStorageUser('user-b'));
    await act(async () => refuse());
    expect(onChanged).not.toHaveBeenCalled();
    expect(screen.getByTestId('spot-input')).toHaveValue('');
  });
});
