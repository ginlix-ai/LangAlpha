/**
 * A predicted next message in the empty box: Tab or Right Arrow writes it,
 * nothing sends it, and it gives way to whatever else the box is for.
 */
import { createEvent, fireEvent, render, screen } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { ChatInputRegistry, ContextBus } from '@/lib/contextBus';
import ChatInput, { type ChatInputProps } from '../chat-input';

vi.mock('@/pages/ChatAgent/utils/api', () => ({
  getSkills: vi.fn().mockResolvedValue([]),
  getModelMetadata: vi.fn().mockResolvedValue({}),
}));
vi.mock('@/hooks/usePreferences', () => ({
  usePreferences: () => ({ data: undefined, isLoading: false }),
}));

const TEXT = 'Plot both on one chart.';

function renderInput(props: Partial<ChatInputProps> = {}) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const onSend = vi.fn();
  const onDismiss = vi.fn();
  render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter>
        <ChatInput onSend={onSend} suggestion={TEXT} onDismissSuggestion={onDismiss} {...props} />
      </MemoryRouter>
    </QueryClientProvider>,
  );
  return { box: screen.getByRole<HTMLTextAreaElement>('textbox'), onSend, onDismiss };
}

/** Whether the press was taken from the browser. */
function press(box: HTMLElement, init: KeyboardEventInit): boolean {
  const event = createEvent.keyDown(box, init);
  fireEvent(box, event);
  return event.defaultPrevented;
}

describe('ChatInput: suggested next message', () => {
  beforeEach(() => {
    ContextBus.__resetForTests();
    ChatInputRegistry.__resetForTests();
  });

  it.each(['Tab', 'ArrowRight'])('%s writes it with the caret at its end, and sends nothing', (key) => {
    const { box, onSend } = renderInput();
    expect(screen.getByText(TEXT)).toBeInTheDocument();
    expect(box).toHaveAccessibleDescription(TEXT);

    expect(press(box, { key })).toBe(true);

    expect(box).toHaveValue(TEXT);
    expect(box.selectionStart).toBe(TEXT.length);
    expect(onSend).not.toHaveBeenCalled();
    // Written, it is the draft: Tab leaves the field as ever.
    expect(press(box, { key: 'Tab' })).toBe(false);
  });

  it('its key does the same by touch', () => {
    const { box } = renderInput();
    fireEvent.click(screen.getByRole('button', { name: /useSuggestion|Use this suggestion/ }));
    expect(box).toHaveValue(TEXT);
    expect(box).toHaveFocus();
  });

  it('Enter sends nothing while it is only suggested', () => {
    const { box, onSend } = renderInput();
    press(box, { key: 'Enter' });
    expect(onSend).not.toHaveBeenCalled();
  });

  it('Escape waves it off', () => {
    const { box, onDismiss } = renderInput();
    expect(press(box, { key: 'Escape' })).toBe(true);
    expect(onDismiss).toHaveBeenCalledOnce();
    expect(box).toHaveValue('');
  });

  it('leaves Shift+Tab, chords and an IME to the browser', () => {
    const { box } = renderInput();
    expect(press(box, { key: 'Tab', shiftKey: true })).toBe(false);
    expect(press(box, { key: 'ArrowRight', metaKey: true })).toBe(false);
    expect(press(box, { key: 'Tab', isComposing: true })).toBe(false);
    expect(box).toHaveValue('');
  });

  it('gives way to typing and comes back to an emptied box', () => {
    const { box } = renderInput();
    fireEvent.change(box, { target: { value: 'W' } });
    expect(screen.queryByText(TEXT)).not.toBeInTheDocument();
    fireEvent.change(box, { target: { value: '' } });
    expect(screen.getByText(TEXT)).toBeInTheDocument();
  });

  it.each<[string, Partial<ChatInputProps>]>([
    ['a turn runs', { isLoading: true }],
    ['a compaction runs', { isCompacting: true }],
    ['the box is disabled', { disabled: true }],
    ["another person's turn runs", { sendHeld: true }],
    ['the host holds context for the send', { hasExternalContext: true }],
    ['a chart is attached', { chartImage: 'data:image/png;base64,AA==' }],
  ])('is not offered while %s', (_, props) => {
    renderInput(props);
    expect(screen.queryByText(TEXT)).not.toBeInTheDocument();
  });
});
