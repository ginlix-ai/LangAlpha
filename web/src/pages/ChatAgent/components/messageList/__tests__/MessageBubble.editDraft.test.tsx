/**
 * An open edit lives in the host's draft store, not in the bubble: a reload
 * that remounts the bubble reopens the box with what was typed in it, an edit
 * the session hands back opens the same way, and a running turn keeps the
 * edit in its box rather than send it.
 */
import { useState, type ReactElement } from 'react';
import { describe, it, expect, vi } from 'vitest';
import { act, render as renderUi, screen, fireEvent } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { ProjectedBubble } from './projected';
import { MessageActionsProvider, type MessageActions } from '../MessageActionsContext';
import { createEditDraftStore } from '../../../hooks/utils/editDrafts';
import type { MessageRecord } from '../types';

const client = new QueryClient();
const render = (ui: ReactElement) => renderUi(ui, {
  wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
});

vi.mock('@/hooks/useFeatures', () => ({ useFeatureEnabled: () => false }));
vi.mock('@/hooks/useUser', () => ({
  useUser: () => ({ user: null }),
}));

vi.mock('@/contexts/ThemeContext', () => ({
  useTheme: () => ({ theme: 'dark' }),
}));

const message = {
  id: 'history-user-1',
  role: 'user',
  content: 'question 1',
  contentType: 'text',
  timestamp: new Date('2026-08-01T00:00:00Z'),
  isStreaming: false,
} as MessageRecord;

function bubble(actions: MessageActions, isLoading = false) {
  return (
    <MessageActionsProvider actions={actions}>
      <ProjectedBubble message={message} turnIndex={1} isTurnTail={false} isLoading={isLoading} />
    </MessageActionsProvider>
  );
}

const box = () => screen.queryByRole('textbox') as HTMLTextAreaElement | null;

describe('MessageBubble – an edit kept by the host', () => {
  it('reopens the box with what was typed after the bubble remounts', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    const actions = { onEditMessage: vi.fn(), editDrafts };
    const view = render(bubble(actions));
    fireEvent.click(screen.getByTitle('Edit message'));
    expect(box()!.value).toBe('question 1');
    fireEvent.change(box()!, { target: { value: 'question 1 half typed' } });

    // A reload drops the bubble and builds it again.
    view.unmount();
    render(bubble(actions));

    expect(box()!.value).toBe('question 1 half typed');
  });

  it('takes the focus back after a remount only when it held it', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    const actions = { onEditMessage: vi.fn(), editDrafts };
    const elsewhere = document.createElement('button');
    document.body.appendChild(elsewhere);

    let view = render(bubble(actions));
    fireEvent.click(screen.getByTitle('Edit message'));
    expect(document.activeElement).toBe(box());
    view.unmount();
    view = render(bubble(actions));
    expect(document.activeElement).toBe(box());

    // The user moved on before the reload; the box comes back without the focus.
    elsewhere.focus();
    view.unmount();
    elsewhere.blur();
    render(bubble(actions));
    expect(box()).not.toBeNull();
    expect(document.activeElement).toBe(document.body);
    elsewhere.remove();
  });

  it('opens on an edit the session hands back and sends it again', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    const onEditMessage = vi.fn();
    render(bubble({ onEditMessage, editDrafts }));
    expect(box()).toBeNull();

    act(() => editDrafts.put({ turnIndex: 1, original: 'question 1', text: 'question 1 rewritten' }));
    fireEvent.keyDown(box()!, { key: 'Enter' });

    expect(onEditMessage).toHaveBeenCalledWith('history-user-1', 'question 1 rewritten');
    expect(box()).toBeNull();
    expect(editDrafts.of('thread-1')).toEqual([]);
  });

  it('takes return as a line break with an on-screen keyboard up, and Save sends', () => {
    vi.stubGlobal('visualViewport', { height: 400, scale: 1 });
    Object.defineProperty(document.documentElement, 'clientHeight', { configurable: true, value: 800 });
    const editDrafts = createEditDraftStore(() => 'thread-1');
    const onEditMessage = vi.fn();
    render(bubble({ onEditMessage, editDrafts }));
    fireEvent.click(screen.getByTitle('Edit message'));
    fireEvent.change(box()!, { target: { value: 'question 1 rewritten' } });

    fireEvent.keyDown(box()!, { key: 'Enter' });
    expect(onEditMessage).not.toHaveBeenCalled();
    expect(box()).not.toBeNull();

    fireEvent.click(screen.getByRole('button', { name: 'Save' }));
    expect(onEditMessage).toHaveBeenCalledWith('history-user-1', 'question 1 rewritten');
    vi.unstubAllGlobals();
    Reflect.deleteProperty(document.documentElement, 'clientHeight');
  });

  it("keeps another thread's edit out of the box", () => {
    let shown = 'thread-1';
    const editDrafts = createEditDraftStore(() => shown);
    editDrafts.put({ turnIndex: 1, original: 'question 1', text: 'written on thread 1' });
    shown = 'thread-2';
    render(bubble({ onEditMessage: vi.fn(), editDrafts }));
    expect(box()).toBeNull();
  });

  it('keeps the edit in its box while a turn runs', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    const onEditMessage = vi.fn();
    editDrafts.put({ turnIndex: 1, original: 'question 1', text: 'question 1 rewritten' });
    render(bubble({ onEditMessage, editDrafts }, true));

    expect(screen.getByRole('button', { name: 'Save' })).toBeDisabled();
    fireEvent.keyDown(box()!, { key: 'Enter' });

    expect(onEditMessage).not.toHaveBeenCalled();
    expect(box()!.value).toBe('question 1 rewritten');
  });

  it('opens the box of the one unstored send edited when another repeats its text', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    const onEditMessage = vi.fn();
    // Neither reached the server, so neither has a turn.
    const unstored = (id: string) => ({ ...message, id, content: 'question 1', unadmitted: true }) as MessageRecord;
    render(
      <MessageActionsProvider actions={{ onEditMessage, editDrafts }}>
        <ProjectedBubble message={unstored('user-a')} turnIndex={null} isTurnTail={false} isLoading={false} />
        <ProjectedBubble message={unstored('user-b')} turnIndex={null} isTurnTail={false} isLoading={false} />
      </MessageActionsProvider>,
    );

    fireEvent.click(screen.getAllByTitle('Edit message')[1]);
    expect(screen.queryAllByRole('textbox')).toHaveLength(1);
    fireEvent.change(box()!, { target: { value: 'question 1 rewritten' } });
    fireEvent.keyDown(box()!, { key: 'Enter' });

    expect(onEditMessage).toHaveBeenCalledWith('user-b', 'question 1 rewritten');
    expect(screen.queryAllByRole('textbox')).toHaveLength(0);
  });

  it('hands the focus back to the pencil when Escape, Cancel or Save closes the box', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    render(bubble({ onEditMessage: vi.fn(), editDrafts }));
    const pencil = () => screen.getByTitle('Edit message');

    fireEvent.click(pencil());
    fireEvent.keyDown(box()!, { key: 'Escape' });
    expect(box()).toBeNull();
    expect(document.activeElement).toBe(pencil());

    fireEvent.click(pencil());
    const cancel = screen.getByRole('button', { name: 'Cancel' });
    cancel.focus();
    fireEvent.click(cancel);
    expect(document.activeElement).toBe(pencil());

    fireEvent.click(pencil());
    const save = screen.getByRole('button', { name: 'Save' });
    save.focus();
    fireEvent.click(save);
    expect(document.activeElement).toBe(pencil());
  });

  it('hands the focus to the composer when the save starts a turn that hides the pencil', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    const onFocusComposer = vi.fn();
    function Chat() {
      const [loading, setLoading] = useState(false);
      return bubble({ onEditMessage: () => setLoading(true), onFocusComposer, editDrafts }, loading);
    }
    render(<Chat />);
    fireEvent.click(screen.getByTitle('Edit message'));
    fireEvent.change(box()!, { target: { value: 'question 1, again' } });
    const save = screen.getByRole('button', { name: 'Save' });
    save.focus();
    fireEvent.click(save);
    expect(box()).toBeNull();
    expect(screen.queryByTitle('Edit message')).toBeNull();
    expect(onFocusComposer).toHaveBeenCalledTimes(1);
  });

  it('leaves the pencil unfocused after a click on Cancel, so the actions do not stay up', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    render(bubble({ onEditMessage: vi.fn(), editDrafts }));
    fireEvent.click(screen.getByTitle('Edit message'));
    const cancel = screen.getByRole('button', { name: 'Cancel' });
    cancel.focus();
    fireEvent.pointerDown(cancel);
    fireEvent.click(cancel);
    expect(box()).toBeNull();
    expect(document.activeElement).not.toBe(screen.getByTitle('Edit message'));
    // The next test starts from the keyboard again.
    fireEvent.keyDown(window, { key: 'Tab' });
  });

  it('leaves the focus alone when the box did not hold it as it closed', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    editDrafts.put({ turnIndex: 1, original: 'question 1', text: 'never mind' });
    render(bubble({ onEditMessage: vi.fn(), editDrafts }));
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(document.activeElement).toBe(document.body);
  });

  it('closes on Cancel and forgets the text', () => {
    const editDrafts = createEditDraftStore(() => 'thread-1');
    editDrafts.put({ turnIndex: 1, original: 'question 1', text: 'never mind' });
    render(bubble({ onEditMessage: vi.fn(), editDrafts }));
    fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(box()).toBeNull();
    expect(editDrafts.of('thread-1')).toEqual([]);
  });
});
