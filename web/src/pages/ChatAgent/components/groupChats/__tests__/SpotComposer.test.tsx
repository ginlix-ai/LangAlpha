/**
 * A spot's box: under a reply in a chain the writer's own bot spoke in last,
 * it says the words go to that bot and can keep them among people; a new
 * spot says nothing until a bot is called. A reply lets go of its words as
 * it goes and gets them back if it fails; a new spot holds them.
 */
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import '@testing-library/jest-dom';
import { useState } from 'react';
import { describe, expect, it, vi } from 'vitest';
import { draftKeys, readDraft, scheduleDraftSave } from '@/lib/composerDrafts';
import type { MentionBot } from '@/components/ui/chat-input.botMentions';
import type { ComposerMode } from '../../viewers/html/comments/CommentComposer';
import type { CommentCall } from '../../viewers/html/comments/commentStore';
import { GroupChatPanelContext, type GroupChatPanelHost } from '../groupChatPanel';
import type { SpotComment } from '../postSpots';
import SpotComposer from '../SpotComposer';

const KIT = { bot_id: 'kit', name: 'Kit', handle: 'kit', ownerName: 'Alan', owner: null, mine: true, yours: true, joins: false } as unknown as MentionBot;
const host = { threadId: 'g1', me: { user_id: 'u-me', name: 'Alan' }, bots: [KIT] } as unknown as GroupChatPanelHost;
const REPLY: ComposerMode = { kind: 'reply' };

const chain = (lastByKit: boolean) => ({
  comment_id: 'c1',
  spot_quote: 'words',
  messages: [
    { message_id: 'c1', author: 'user', written_by: 'u-me', written_by_name: 'Alan', bots: [] },
    ...(lastByKit ? [{ message_id: 'c2', author: 'agent', written_by: 'u-me', bot: { bot_id: 'kit', owner_id: 'u-me', name: 'Kit' } }] : []),
  ],
}) as unknown as SpotComment;

function Box({ replyTo, onSubmit, onChanged }: { replyTo: SpotComment | null; onSubmit: (call: CommentCall) => Promise<void>; onChanged?: (value: string) => void }) {
  const [value, setValue] = useState('');
  const change = (next: string) => {
    onChanged?.(next);
    setValue(next);
  };
  return (
    <GroupChatPanelContext value={host}>
      <SpotComposer value={value} onChange={change} placeholder="Reply" onSubmit={onSubmit} mode={REPLY} replyTo={replyTo} />
    </GroupChatPanelContext>
  );
}

describe('a spot\'s box', () => {
  it('says a reply goes to my bot that spoke last, and keeps it among people when asked', async () => {
    const onSubmit = vi.fn(async () => {});
    render(<Box replyTo={chain(true)} onSubmit={onSubmit} />);
    expect(screen.getByTestId('comment-goes-to')).toHaveTextContent('Goes to Kit');
    const field = screen.getByTestId('spot-input');
    expect(field).toHaveAttribute('placeholder', 'Reply to Kit');
    fireEvent.change(field, { target: { value: 'tighten' } });
    fireEvent.keyDown(field, { key: 'Enter' });
    expect(onSubmit).toHaveBeenLastCalledWith({ text: 'tighten', bots: [KIT] });
    // The words left with the send.
    expect(field).toHaveValue('');

    fireEvent.click(screen.getByText('Comment only'));
    expect(screen.getByTestId('comment-goes-to')).toHaveTextContent('Not sent to Kit');
    fireEvent.change(field, { target: { value: 'between us' } });
    fireEvent.click(screen.getByTestId('spot-send'));
    expect(onSubmit).toHaveBeenLastCalledWith({ text: 'between us', bots: [] });
  });

  it('names no bot where a teammate spoke last, until one is called by name, and posts the words without the call', () => {
    const onSubmit = vi.fn(async () => {});
    render(<Box replyTo={chain(false)} onSubmit={onSubmit} />);
    expect(screen.queryByTestId('comment-goes-to')).toBeNull();
    fireEvent.change(screen.getByTestId('spot-input'), { target: { value: '@kit look' } });
    expect(screen.getByTestId('comment-goes-to')).toHaveTextContent('Goes to Kit');
    expect(screen.queryByText('Comment only')).toBeNull();
    fireEvent.click(screen.getByTestId('spot-send'));
    expect(onSubmit).toHaveBeenLastCalledWith({ text: 'look', bots: [KIT] });
  });

  it('gives a refused reply\'s words back to an empty box', async () => {
    render(<Box replyTo={chain(true)} onSubmit={vi.fn(async () => { throw new Error('refused'); })} />);
    const field = screen.getByTestId('spot-input');
    fireEvent.change(field, { target: { value: 'try this' } });
    fireEvent.click(screen.getByTestId('spot-send'));
    await waitFor(() => expect(field).toHaveValue('try this'));
  });

  it('leaves words written since in a box opened again on the spot when a reply is refused', async () => {
    let refuse!: (error: Error) => void;
    const onChanged = vi.fn();
    const view = render(<Box replyTo={chain(true)} onChanged={onChanged} onSubmit={() => new Promise((_, no) => { refuse = no; })} />);
    fireEvent.change(screen.getByTestId('spot-input'), { target: { value: 'try this' } });
    fireEvent.click(screen.getByTestId('spot-send'));
    view.unmount();
    // The box opened again keeps its words in the spot's draft.
    const key = draftKeys.spot('g1', 'c1');
    scheduleDraftSave(key, { text: 'newer', mentions: [], commands: [], files: [] });
    onChanged.mockClear();
    refuse(new Error('refused'));
    await new Promise((r) => setTimeout(r, 0));
    expect(onChanged).not.toHaveBeenCalled();
    expect(readDraft(key)?.text).toBe('newer');
  });
});
