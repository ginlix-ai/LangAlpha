/**
 * A context pill can name where it came from in the file's own vocabulary. A
 * spreadsheet range writes `Model!B4:D9`, and the summary it sends is the link
 * that reopens exactly that range — lines stay the unit for everything else.
 */
import { createRef } from 'react';
import { describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import ChatInput, { type ChatInputHandle } from '../chat-input';
import type { ChipContext, ComposerSend } from '../chat-input.types';

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getSkills: vi.fn().mockResolvedValue([]),
  getModelMetadata: vi.fn().mockResolvedValue({}),
}));

vi.mock('@/hooks/usePreferences', () => ({
  usePreferences: () => ({ data: undefined, isLoading: false }),
}));

vi.mock('../use-toast', () => ({
  useToast: () => ({ toast: vi.fn() }),
}));

function renderInput(onSend = vi.fn(), onSideChat?: (take: () => ComposerSend | null) => void, sendHeld = false) {
  const ref = createRef<ChatInputHandle>();
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter>
        <ChatInput ref={ref} onSend={onSend} onSideChat={onSideChat} sendHeld={sendHeld} />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return { ref, textarea: screen.getByRole('textbox') as HTMLTextAreaElement };
}

const RANGE: ChipContext = {
  kind: 'chip',
  source: 'range',
  path: 'models/dcf.xlsx',
  locator: 'Model!B4:D9',
  label: 'dcf.xlsx#Model!B4:D9',
  snippet: 'Model!B4:D9 — values (TSV)\n12.4\t13.1\t13.9',
};

describe('ChatInput — locator context', () => {
  it('keeps the parent chip out of a bare /btw and the first manual side turn', () => {
    const side = vi.fn();
    const { ref, textarea } = renderInput(vi.fn(), (take) => side(take()));
    act(() => ref.current!.addContext(RANGE));
    fireEvent.change(textarea, { target: { value: '/btw ' } });
    fireEvent.keyDown(textarea, { key: 'Enter' });
    expect(side).toHaveBeenCalledWith(expect.objectContaining({ message: '', mentions: [] }));
    expect(screen.getByText(RANGE.label)).toBeInTheDocument();
    fireEvent.change(textarea, { target: { value: '/btw Explain' } });
    fireEvent.keyDown(textarea, { key: 'Enter' });
    expect(side.mock.calls[1][0].message).toContain(RANGE.snippet);
  });

  it('leaves a side question and its attachment intact until the panel takes them', async () => {
    const onSend = vi.fn();
    const open = vi.fn<(take: () => ComposerSend | null) => void>();
    const { ref, textarea } = renderInput(onSend, open);
    act(() => ref.current!.addContext(RANGE));
    fireEvent.change(textarea, { target: { value: '/btw Why?' } });
    fireEvent.keyDown(textarea, { key: 'Enter' });
    expect(textarea.value).toBe('/btw Why?');
    expect(screen.getByText(RANGE.label)).toBeInTheDocument();
    expect(onSend).not.toHaveBeenCalled();
    fireEvent.change(textarea, { target: { value: '/side What changed?' } });
    expect(open.mock.calls[0][0]()).toBeNull();
    fireEvent.keyDown(textarea, { key: 'Enter' });
    const take = open.mock.calls[1][0];
    act(() => {
      const sent = take();
      expect(sent?.message).toMatch(/^What changed\?/);
      expect(sent?.message).toContain(RANGE.snippet);
      expect(take()).toBeNull();
    });
    expect(textarea.value).toBe('');
    await waitFor(() => expect(screen.queryByText(RANGE.label)).not.toBeInTheDocument());
  });

  it('leaves a new chip and question in place if the draft changed during confirmation', () => {
    const open = vi.fn<(take: () => ComposerSend | null) => void>();
    const { ref, textarea } = renderInput(vi.fn(), open);
    fireEvent.change(textarea, { target: { value: '/btw Why?' } });
    fireEvent.keyDown(textarea, { key: 'Enter' });
    act(() => ref.current!.addContext(RANGE));
    expect(open.mock.calls[0][0]()).toBeNull();
    expect(textarea.value).toBe('/btw Why?');
    expect(screen.getByText(RANGE.label)).toBeInTheDocument();
  });

  it('holds the parent send while a side question can still go out', () => {
    const onSend = vi.fn();
    const side = vi.fn();
    const { ref, textarea } = renderInput(onSend, (take) => side(take()), true);
    const button = screen.getByRole('button', { name: 'Send message' });
    fireEvent.change(textarea, { target: { value: 'For the parent' } });
    expect(button).toBeDisabled();
    fireEvent.keyDown(textarea, { key: 'Enter' });
    expect(ref.current!.send()).toBe(false);
    expect(onSend).not.toHaveBeenCalled();
    fireEvent.change(textarea, { target: { value: '/btw Why?' } });
    expect(button).toBeEnabled();
    act(() => { expect(ref.current!.send()).toBe(true); });
    expect(side).toHaveBeenCalledWith(expect.objectContaining({ message: 'Why?' }));
    expect(onSend).not.toHaveBeenCalled();
  });

  it('shows the range on the pill', () => {
    const { ref } = renderInput();
    act(() => ref.current!.addContext(RANGE));
    expect(screen.getByText('dcf.xlsx#Model!B4:D9')).toBeInTheDocument();
  });

  it('sends the locator as a reopenable summary, sized in cells', () => {
    const onSend = vi.fn();
    const { ref, textarea } = renderInput(onSend);
    act(() => ref.current!.addContext(RANGE));
    fireEvent.keyDown(textarea, { key: 'Enter' });

    const sent = onSend.mock.calls[0][0].message as string;
    expect(sent).toContain('<summary>@models/dcf.xlsx#Model!B4:D9 (18 cells)</summary>');
    expect(sent).toContain('12.4\t13.1\t13.9');
  });

  it('sizes a whole column by name, not by the sheet capacity it spans', () => {
    const onSend = vi.fn();
    const { ref, textarea } = renderInput(onSend);
    act(() => ref.current!.addContext({
      ...RANGE, locator: 'Model!B:B', label: 'dcf.xlsx#Model!B:B', snippet: 'Model!B:B · column B · header "FY2025E" · 40 values, 8 formulas in rows 1-48',
    }));
    fireEvent.keyDown(textarea, { key: 'Enter' });

    const sent = onSend.mock.calls[0][0].message as string;
    expect(sent).toContain('<summary>@models/dcf.xlsx#Model!B:B (column B)</summary>');
    expect(sent).not.toContain('1048576');
  });

  it('keeps the line-range summary for a line snippet', () => {
    const onSend = vi.fn();
    const { ref, textarea } = renderInput(onSend);
    act(() => ref.current!.addContext({
      kind: 'quote',
      snippet: 'def npv(rate, flows):',
      from: { kind: 'file', path: 'work/model.py', label: 'model.py:L40-42', lineStart: 40, lineEnd: 42, lineCount: 3 },
    }));
    fireEvent.keyDown(textarea, { key: 'Enter' });

    const sent = onSend.mock.calls[0][0].message as string;
    expect(sent).toContain('<quote source="@work/model.py (lines 40-42, 3 lines)">');
    expect(sent).not.toContain('#');
  });

  it('keeps two different ranges of the same file apart', () => {
    const { ref } = renderInput();
    act(() => {
      ref.current!.addContext(RANGE);
      ref.current!.addContext({ ...RANGE, locator: 'Model!B7', label: 'dcf.xlsx#Model!B7', snippet: 'Model!B7 — values (TSV)\n1,851' });
      ref.current!.addContext(RANGE);
    });
    expect(screen.getByText('dcf.xlsx#Model!B4:D9')).toBeInTheDocument();
    expect(screen.getByText('dcf.xlsx#Model!B7')).toBeInTheDocument();
  });
});
