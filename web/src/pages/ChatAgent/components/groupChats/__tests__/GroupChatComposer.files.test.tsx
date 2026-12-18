/**
 * Files in the group chat composer: attached through +, a paste or a drop,
 * uploaded with no workspace, sent once ready, given back with the words when
 * the send fails (the same ids on the retry, new ones when the server no
 * longer holds them), and kept with the draft. The attachment
 * routes are mocked; the uploader between them is the chat composer's.
 */
import { beforeEach, describe, expect, it, vi, type Mock } from 'vitest';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

vi.mock('@/pages/ChatAgent/utils/api/attachments', () => ({
  beginAttachment: vi.fn(),
  sendAttachmentContent: vi.fn(),
  signAttachmentParts: vi.fn(),
  completeAttachment: vi.fn(),
  checkAttachment: vi.fn(),
  deleteAttachment: vi.fn(),
  deleteAttachmentOnUnload: vi.fn(),
}));

import { createRef } from 'react';
import { flushDrafts, readDraft, scheduleDraftSave } from '@/lib/composerDrafts';
import { beginAttachment, deleteAttachment, sendAttachmentContent } from '@/pages/ChatAgent/utils/api/attachments';
import { GroupChatComposer, type GroupChatComposerHandle } from '../GroupChatComposer';
import type { PostDraft } from '../postSend';

const begin = beginAttachment as Mock;
const relay = sendAttachmentContent as Mock;
const discard = deleteAttachment as Mock;

let n = 0;
let nextId = 0;
const pdf = (name = 'deck.pdf') => new File(['%PDF-1.7'], name, { type: 'application/pdf' });
const box = () => screen.getByTestId('group-chat-input') as HTMLTextAreaElement;
const sendButton = () => screen.getAllByRole('button', { name: 'Send message' })[0];

/** Relay uploads the test finishes by hand. */
function heldRelay() {
  const sends: Array<{ id: string; resolve: () => void }> = [];
  relay.mockImplementation((id: string, file: File) => new Promise((resolve) => {
    sends.push({ id, resolve: () => resolve({ attachment_id: id, state: 'ready', name: file.name, size: file.size, mime_type: file.type, error: null }) });
  }));
  return sends;
}

async function attach(input: HTMLElement, ...files: File[]) {
  await act(async () => { fireEvent.change(input, { target: { files } }); });
}

function setup(onSend: Mock = vi.fn().mockResolvedValue({ ok: true }), key = `thread:f${++n}`) {
  const view = render(<GroupChatComposer draftKey={key} active bots={[]} onSend={onSend} />);
  return { onSend, view, key };
}

beforeEach(() => {
  vi.resetAllMocks();
  nextId = 0;
  Element.prototype.scrollIntoView = vi.fn();
  begin.mockImplementation(async () => ({ attachment_id: `att-${++nextId}`, mode: 'relay', max_bytes: 1 << 20 }));
  discard.mockResolvedValue(undefined);
});

describe('GroupChatComposer files', () => {
  it('attaches through +, uploads with no workspace, and holds the send until the file is ready', async () => {
    const sends = heldRelay();
    const { onSend } = setup();
    expect(screen.getByRole('button', { name: 'Attach file' })).toBeTruthy();
    await attach(screen.getByTestId('group-chat-file-input'), pdf());
    await waitFor(() => expect(begin).toHaveBeenCalledWith({ name: 'deck.pdf', size: 8, mime_type: 'application/pdf' }));
    expect(screen.getByText('deck.pdf')).toBeTruthy();
    expect(sendButton()).toBeDisabled();

    await act(async () => sends[0].resolve());
    await waitFor(() => expect(sendButton()).not.toBeDisabled());
    // Files alone are a message.
    await userEvent.setup().click(sendButton());
    const sent = onSend.mock.calls[0][0] as PostDraft;
    expect(sent.text).toBe('');
    expect(sent.files?.map((f) => f.attachmentId)).toEqual(['att-1']);
    expect(sent.files?.[0].file.name).toBe('deck.pdf');
    await waitFor(() => expect(screen.queryByText('deck.pdf')).toBeNull());
  });

  it('gives the words and files back when the send fails, and the retry names the same ids', async () => {
    const sends = heldRelay();
    const user = userEvent.setup();
    const onSend = vi.fn().mockResolvedValueOnce({ ok: false, filesGone: false }).mockResolvedValue({ ok: true });
    setup(onSend);
    await attach(screen.getByTestId('group-chat-file-input'), pdf());
    await act(async () => sends[0].resolve());
    await user.type(box(), 'see the deck');
    await waitFor(() => expect(sendButton()).not.toBeDisabled());
    await user.keyboard('{Enter}');

    await waitFor(() => expect(box()).toHaveValue('see the deck'));
    // The sent tile may still be leaving.
    await waitFor(() => expect(screen.getAllByText('deck.pdf')).toHaveLength(1));
    // Back as it was on the server: no second upload, nothing discarded.
    expect(begin).toHaveBeenCalledTimes(1);
    expect(discard).not.toHaveBeenCalled();

    await user.keyboard('{Enter}');
    await waitFor(() => expect(onSend).toHaveBeenCalledTimes(2));
    const second = onSend.mock.calls[1][0] as PostDraft;
    expect(second.files?.map((f) => f.attachmentId)).toEqual(['att-1']);
  });

  it('uploads the files again when the server no longer holds them', async () => {
    const sends = heldRelay();
    const user = userEvent.setup();
    const onSend = vi.fn().mockResolvedValueOnce({ ok: false, filesGone: true }).mockResolvedValue({ ok: true });
    setup(onSend);
    await attach(screen.getByTestId('group-chat-file-input'), pdf());
    await act(async () => sends[0].resolve());
    await waitFor(() => expect(sendButton()).not.toBeDisabled());
    await user.click(sendButton());

    await waitFor(() => expect(begin).toHaveBeenCalledTimes(2));
    await act(async () => sends[1].resolve());
    await waitFor(() => expect(sendButton()).not.toBeDisabled());
    await user.click(sendButton());
    await waitFor(() => expect(onSend).toHaveBeenCalledTimes(2));
    const second = onSend.mock.calls[1][0] as PostDraft;
    expect(second.files?.map((f) => f.attachmentId)).toEqual(['att-2']);
  });

  it('keeps what was typed since a send when that send fails', async () => {
    let fail!: (v: unknown) => void;
    const user = userEvent.setup();
    const onSend = vi.fn().mockImplementationOnce(() => new Promise((r) => { fail = r; })).mockResolvedValue({ ok: true });
    setup(onSend);
    await user.type(box(), 'first{Enter}');
    await user.type(box(), 'second');
    await act(async () => fail({ ok: false, filesGone: false }));
    expect(box()).toHaveValue('second');
  });

  it('leaves a message written since as it is when an earlier send with a file and a quote fails', async () => {
    const sends = heldRelay();
    let fail!: (v: unknown) => void;
    const user = userEvent.setup();
    const onSend = vi.fn().mockImplementationOnce(() => new Promise((r) => { fail = r; })).mockResolvedValue({ ok: true });
    const ref = createRef<GroupChatComposerHandle>();
    render(<GroupChatComposer ref={ref} draftKey={`thread:f${++n}`} active bots={[]} onSend={onSend} />);
    act(() => ref.current?.quote({ post_id: 'p1', text: 'HBM', whole: false, author: { kind: 'member', user_id: 'bo', name: 'Bo' } }));
    await attach(screen.getByTestId('group-chat-file-input'), pdf());
    await act(async () => sends[0].resolve());
    await user.type(box(), 'first');
    await waitFor(() => expect(sendButton()).not.toBeDisabled());
    await user.keyboard('{Enter}');
    await user.type(box(), 'second');
    await act(async () => fail({ ok: false, filesGone: false }));
    expect(box()).toHaveValue('second');
    // The sent tile may still be leaving; none comes back.
    await waitFor(() => expect(screen.queryByText('deck.pdf')).toBeNull());
    expect(screen.queryByTestId('composer-quote')).toBeNull();
  });

  it('puts a send that fails after its box closed back in the draft the box opens with', async () => {
    const sends = heldRelay();
    let fail!: (v: unknown) => void;
    const user = userEvent.setup();
    const onSend = vi.fn().mockImplementationOnce(() => new Promise((r) => { fail = r; })).mockResolvedValue({ ok: true });
    const { view, key } = setup(onSend);
    await attach(screen.getByTestId('group-chat-file-input'), pdf());
    await act(async () => sends[0].resolve());
    await user.type(box(), 'see the deck');
    await waitFor(() => expect(sendButton()).not.toBeDisabled());
    await user.keyboard('{Enter}');
    view.unmount();
    await act(async () => fail({ ok: false, filesGone: false }));
    flushDrafts();
    expect(readDraft(key)).toMatchObject({ text: 'see the deck', files: [{ name: 'deck.pdf', attachmentId: 'att-1' }] });
    setup(vi.fn(), key);
    await waitFor(() => expect(box()).toHaveValue('see the deck'));
    await waitFor(() => expect(screen.getByText('deck.pdf')).toBeTruthy());
  });

  it('writes no draft for a send that went after its box closed, nor over one written since', async () => {
    let settle!: (v: unknown) => void;
    const user = userEvent.setup();
    const onSend = vi.fn().mockImplementation(() => new Promise((r) => { settle = r; }));
    const first = setup(onSend);
    await user.type(box(), 'went{Enter}');
    first.view.unmount();
    await act(async () => settle({ ok: true, post: {} }));
    flushDrafts();
    expect(readDraft(first.key)).toBeNull();

    const second = setup(onSend);
    await user.type(box(), 'refused{Enter}');
    second.view.unmount();
    scheduleDraftSave(second.key, { text: 'newer', mentions: [], commands: [], files: [] });
    await act(async () => settle({ ok: false, filesGone: false }));
    expect(readDraft(second.key)?.text).toBe('newer');
  });

  it('takes a pasted file', async () => {
    heldRelay();
    setup();
    const file = pdf('pasted.pdf');
    await act(async () => {
      fireEvent.paste(box(), { clipboardData: { files: [file], items: [{ kind: 'file', type: file.type, getAsFile: () => file }], getData: () => '' } });
    });
    await waitFor(() => expect(screen.getByText('pasted.pdf')).toBeTruthy());
  });

  it('puts a drop in the composer it landed on, not the other one on screen', async () => {
    heldRelay();
    render(
      <>
        <GroupChatComposer draftKey={`thread:f${++n}`} active bots={[]} onSend={vi.fn()} />
        <GroupChatComposer draftKey={`comments:f${n}`} place="comments" active bots={[]} onSend={vi.fn()} />
      </>,
    );
    const file = pdf('dropped.pdf');
    const comments = screen.getByTestId('comment-box');
    await act(async () => {
      fireEvent.dragEnter(comments, { dataTransfer: { types: ['Files'], files: [file] } });
      fireEvent.drop(comments, { dataTransfer: { types: ['Files'], files: [file] } });
    });
    await waitFor(() => expect(screen.getByText('dropped.pdf')).toBeTruthy());
    expect(comments.textContent).toContain('dropped.pdf');
    expect(screen.getByTestId('group-chat-box').textContent).not.toContain('dropped.pdf');
  });

  it('keeps an attached file with the draft of its place', async () => {
    const sends = heldRelay();
    const { view, key } = setup();
    await attach(screen.getByTestId('group-chat-file-input'), pdf('kept.pdf'));
    await act(async () => sends[0].resolve());
    await new Promise((r) => setTimeout(r, 400));
    view.unmount();
    setup(vi.fn(), key);
    await waitFor(() => expect(screen.getByText('kept.pdf')).toBeTruthy());
  });
});
