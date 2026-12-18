/**
 * A group chat opened cold draws the thread view's composer first, on the
 * same draft key, until its kind is read. That composer holds no quotes; the
 * group chat's box that follows still finds the quote of its draft.
 */
import { describe, expect, it, vi } from 'vitest';
import { render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import ChatInput from '@/components/ui/chat-input';
import { draftKeys, flushDrafts, readDraft, scheduleDraftSave, type DraftPostQuote } from '@/lib/composerDrafts';
import { GroupChatComposer } from '../GroupChatComposer';

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getSkills: vi.fn().mockResolvedValue([]),
  getModelMetadata: vi.fn().mockResolvedValue({}),
}));
vi.mock('@/hooks/usePreferences', () => ({ usePreferences: () => ({ data: undefined, isLoading: false }) }));
vi.mock('@/components/ui/use-toast', () => ({ useToast: () => ({ toast: vi.fn() }), toast: vi.fn() }));

const quote: DraftPostQuote = { post_id: 'p1', text: 'HBM is sold out', whole: false, author: { kind: 'member', user_id: 'bo', name: 'Bo' } };

describe('a group chat draft opened by the thread composer first', () => {
  it('keeps its quote for the group chat box', async () => {
    Element.prototype.scrollIntoView = vi.fn();
    const key = draftKeys.thread('g-cold');
    scheduleDraftSave(key, { text: 'about this', mentions: [], commands: [], files: [], quote });
    flushDrafts();

    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const thread = render(
      <QueryClientProvider client={qc}>
        <MemoryRouter>
          <ChatInput onSend={vi.fn()} draftKey={key} />
        </MemoryRouter>
      </QueryClientProvider>,
    );
    await waitFor(() => expect(screen.getAllByRole('textbox')[0]).toHaveValue('about this'));
    // Its save and the flush as it unmounts write the draft back.
    await new Promise((r) => setTimeout(r, 400));
    thread.unmount();
    expect(readDraft(key)?.quote).toEqual(quote);

    render(<GroupChatComposer draftKey={key} active bots={[]} onSend={vi.fn()} />);
    expect(screen.getByTestId('group-chat-input')).toHaveValue('about this');
    expect(screen.getByTestId('composer-quote').textContent).toContain('HBM is sold out');
  });
});
