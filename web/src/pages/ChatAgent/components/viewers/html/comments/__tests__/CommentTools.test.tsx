import { describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { renderWithProviders } from '@/test/utils';
import type { ArtifactComment } from '@/types/api';
import { CommentTools } from '../CommentTools';
import { CommentStoreContext, type CommentStore, type CommentTally } from '../commentStore';
import type { CommentUi } from '../useCommentUi';

const comment = (status: 'open' | 'resolved'): ArtifactComment => ({
  comment_id: status, status, delivery: 'sent', messages: [],
} as unknown as ArtifactComment);

function show(tally: Partial<CommentTally>, { listTab = null }: { listTab?: string | null } = {}) {
  const ui = {
    docOf: (_tab: string, path: string) => path, modeTab: null, listTab, draftTabs: new Set(), setMode: vi.fn(), setList: vi.fn(),
  } as unknown as CommentUi;
  const store = { useTally: () => ({ comments: [], failed: false, ...tally }) } as unknown as CommentStore;
  renderWithProviders(
    <CommentStoreContext value={store}>
      <CommentTools tabId="tab" workspaceId="ws" target={{ kind: 'file', path: 'a.html' }} ui={ui} />
    </CommentStoreContext>,
  );
  return ui;
}
const halves = () => screen.getAllByRole('button').map((b) => b.getAttribute('aria-label'));

describe('the comment button', () => {
  it('is Comment alone while there is nothing to list', () => {
    show({});
    expect(halves()).toEqual(['Comment']);
  });

  it('opens the list from its second half, by how many are open', async () => {
    const user = userEvent.setup();
    const ui = show({ comments: [comment('open'), comment('resolved')] });
    expect(halves()).toEqual(['Comment', '1 open comment']);
    await user.click(screen.getByRole('button', { name: '1 open comment' }));
    expect(ui.setList).toHaveBeenCalledWith('tab', true);
    await user.click(screen.getByRole('button', { name: 'Comment' }));
    expect(ui.setMode).toHaveBeenCalledWith('tab', true);
  });

  it('says only how many are new once a reply is unread, and both to a screen reader', () => {
    show({ comments: [], record: { artifact: null, target: { kind: 'file', path: 'a.html' }, extraOpen: 3, extraUnread: 2, elsewhere: true } });
    const list = screen.getByRole('button', { name: '3 open comments, 2 comments with new replies' });
    expect(list).toHaveTextContent(/^2 new$/);
  });

  it('keeps a way to the list where every comment is resolved', () => {
    show({ comments: [comment('resolved')] });
    expect(halves()).toEqual(['Comment', '0 open comments']);
  });

  it('stays while its list is open, so it can close it', () => {
    show({}, { listTab: 'tab' });
    expect(screen.getByRole('button', { name: '0 open comments' })).toHaveAttribute('aria-pressed', 'true');
  });

  it('says the comments could not be read rather than none', () => {
    show({ comments: undefined, failed: true });
    expect(halves()).toEqual(['Comment', "Comments couldn't load"]);
  });
});
