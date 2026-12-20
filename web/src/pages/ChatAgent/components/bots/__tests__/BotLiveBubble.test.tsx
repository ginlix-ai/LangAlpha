import { act, fireEvent, render, within } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { DEFAULT_TRANSCRIPT_DISPLAY, TranscriptDisplayContext } from '@/lib/transcriptDisplay';
import type { PlanStep } from '@/types/chat';
import { BOT_LIVE_STEP_HOLD_MS } from '../../messageList/liveZoneTiming';
import { BotMotionContext } from '../useBotChatMotion';
import { BotLiveBubble } from '../BotLiveBubble';
import { ANCHORED_TOGGLE_EVENT } from '../../../utils/anchoredToggle';

const PLAN: PlanStep[] = [
  { title: 'Gather filings', status: 'completed' },
  { title: 'Compare margins', status: 'in_progress' },
  { title: 'Write the note', status: 'pending' },
];

type Props = Partial<React.ComponentProps<typeof BotLiveBubble>>;

/** A bot's chat when `botId` is given, as its host provides it; a plain thread otherwise. */
function inBot(botId: string | undefined, props: Props) {
  const display = botId === undefined
    ? DEFAULT_TRANSCRIPT_DISPLAY
    : { ...DEFAULT_TRANSCRIPT_DISPLAY, bot: { id: botId, sendsMessages: true, name: 'Ada' } };
  return (
    <TranscriptDisplayContext value={display}>
      <BotLiveBubble turn={0} steps={[]} waiting={false} busy={false} {...props} />
    </TranscriptDisplayContext>
  );
}

function bubble(props: Props = {}, botId?: string) {
  const view = render(inBot(botId, props));
  return { ...view, again: (next: Props) => view.rerender(inBot(botId, next)) };
}

const head = (container: HTMLElement) => container.querySelector('.bot-live-head') as HTMLButtonElement;
const root = (container: HTMLElement) => container.querySelector('.bot-live') as HTMLElement;
const KEY = (bot: string) => `la:botLiveOpen:${bot}`;

/** What a screen reader hears from the bubble's status line. (The loader
 *  glyph is a status of its own.) */
function announced(container: HTMLElement): string {
  const line = container.querySelector('.bot-live > [role="status"]');
  if (!line) throw new Error('no status line');
  return line.textContent ?? '';
}

/** The phrase drawn in the bubble, not the unseen ones that size it. */
function drawn(container: HTMLElement): string {
  return container.querySelector('.bot-live-step')?.textContent ?? '';
}

describe('BotLiveBubble', () => {
  beforeEach(() => { vi.useFakeTimers(); window.localStorage.clear(); });
  afterEach(() => { vi.useRealTimers(); window.localStorage.clear(); });

  it('names the work in flight, and tells a screen reader only "Working"', () => {
    const { container } = bubble({ activity: 'fetch|youtube.com' });
    expect(drawn(container)).toBe('Reading youtube.com');
    expect(announced(container)).toContain('Working');
    expect(announced(container)).not.toContain('Reading youtube.com');
  });

  it('shows the plan step rather than the activity when there is a plan', () => {
    const { container } = bubble({ steps: PLAN, activity: 'fetch|youtube.com' });
    const head = within(container).getByRole('button');
    expect(head.textContent).toContain('Compare margins');
    expect(container.textContent).not.toContain('Reading youtube.com');
    expect(container.querySelector('.bot-live-step')).toBeNull();
  });

  it('says it waits when a question is open, over the activity', () => {
    const { container } = bubble({ waiting: true, activity: 'fetch|youtube.com' });
    expect(container.textContent).toContain('Waiting for your OK');
    expect(container.textContent).not.toContain('Reading youtube.com');
  });

  it('says it waits over a plan step too', () => {
    const { container } = bubble({ waiting: true, steps: PLAN });
    expect(within(container).getByRole('button').textContent).toContain('Waiting for your OK');
    expect(within(container).getByRole('button').textContent).not.toContain('Compare margins');
  });

  it('says "Working" with nothing in flight', () => {
    const { container } = bubble();
    expect(drawn(container)).toBe('Working');
    expect(announced(container)).toContain('Working');
  });

  it('moves from "Working" to the work once it has held past the hold', () => {
    // The clock is well past the dwell at mount (as in a page that has been
    // open a while), so the wait measured is the hold's alone.
    act(() => { vi.advanceTimersByTime(60_000); });
    const { container, again } = bubble();
    again({ activity: 'search' });
    act(() => { vi.advanceTimersByTime(BOT_LIVE_STEP_HOLD_MS - 10); });
    expect(drawn(container)).toBe('Working');
    act(() => { vi.advanceTimersByTime(10); });
    // The crossfade keeps the old phrase beside the new for a moment.
    expect(drawn(container)).toContain('Searching the web');
  });

  it.each([false, true])('steadies the latest activity for the character (plan %s)', (planned) => {
    const clear = vi.fn();
    const onActivity = vi.fn(() => clear);
    const motion = { current: { onActivity, onInput: vi.fn() } };
    const show = (props: Props) => (
      <BotMotionContext value={motion}>
        {inBot('bot-a', { latestTurn: true, steps: planned ? PLAN : [], ...props })}
      </BotMotionContext>
    );
    const view = render(show({}));
    view.rerender(show({ activity: 'search' }));
    act(() => vi.advanceTimersByTime(BOT_LIVE_STEP_HOLD_MS - 1));
    expect(onActivity).toHaveBeenLastCalledWith(undefined);
    act(() => vi.advanceTimersByTime(1));
    expect(onActivity).toHaveBeenLastCalledWith('search');
    clear.mockClear();
    view.rerender(show({ busy: true, latestTurn: false }));
    expect(clear).toHaveBeenCalledOnce();
    expect(onActivity).toHaveBeenLastCalledWith('search');
    view.rerender(show({ busy: true }));
    expect(onActivity).toHaveBeenLastCalledWith('message');
    view.rerender(show({ waiting: true }));
    expect(onActivity).toHaveBeenLastCalledWith(undefined);
    clear.mockClear();
    view.unmount();
    expect(clear).toHaveBeenCalledOnce();
  });

  describe('the opened list', () => {
    it('is shut at first, and a click on the head opens it and remembers it for the bot', () => {
      const { container } = bubble({}, 'bot-a');
      expect(head(container).getAttribute('aria-expanded')).toBe('false');
      expect(root(container).className).not.toContain('bot-live-open');
      expect(window.localStorage.getItem(KEY('bot-a'))).toBeNull();

      fireEvent.click(head(container));
      expect(head(container).getAttribute('aria-expanded')).toBe('true');
      expect(root(container).className).toContain('bot-live-open');
      expect(window.localStorage.getItem(KEY('bot-a'))).toBe('1');
      // The list is the one the head controls, and says so while there is nothing yet.
      const list = container.querySelector(`#${CSS.escape(head(container).getAttribute('aria-controls') ?? '')}`);
      expect(list?.textContent).toContain('Nothing yet');
    });

    it('forgets the bot when it is shut again', () => {
      const { container } = bubble({}, 'bot-a');
      fireEvent.click(head(container));
      fireEvent.click(head(container));
      expect(head(container).getAttribute('aria-expanded')).toBe('false');
      expect(window.localStorage.getItem(KEY('bot-a'))).toBeNull();
    });

    it('mounts a new bubble for the same bot open', () => {
      const first = bubble({}, 'bot-a');
      fireEvent.click(head(first.container));
      first.unmount();

      const second = bubble({}, 'bot-a');
      expect(head(second.container).getAttribute('aria-expanded')).toBe('true');
      expect(root(second.container).className).toContain('bot-live-open');
    });

    it('mounts a bubble for a different bot shut', () => {
      const first = bubble({}, 'bot-a');
      fireEvent.click(head(first.container));
      first.unmount();

      const other = bubble({}, 'bot-b');
      expect(head(other.container).getAttribute('aria-expanded')).toBe('false');
      expect(window.localStorage.getItem(KEY('bot-b'))).toBeNull();
    });

    it('mounts shut outside a bot chat, and writes under an empty bot id there', () => {
      const { container } = bubble();
      expect(head(container).getAttribute('aria-expanded')).toBe('false');
      fireEvent.click(head(container));
      expect(window.localStorage.getItem(KEY(''))).toBe('1');
    });

    it('still works when storage throws', () => {
      const get = vi.spyOn(Storage.prototype, 'getItem').mockImplementation(() => { throw new Error('blocked'); });
      const set = vi.spyOn(Storage.prototype, 'setItem').mockImplementation(() => { throw new Error('blocked'); });
      try {
        const { container } = bubble({}, 'bot-a');
        expect(head(container).getAttribute('aria-expanded')).toBe('false');
        fireEvent.click(head(container));
        expect(head(container).getAttribute('aria-expanded')).toBe('true');
      } finally {
        get.mockRestore();
        set.mockRestore();
      }
    });

    it('draws the foot and passes its toggle through', () => {
      const onToggleWork = vi.fn();
      const { container } = bubble({ onToggleWork, workOpen: false }, 'bot-a');
      fireEvent.click(head(container));
      const foot = within(container).getByRole('button', { name: 'See the work' });
      fireEvent.click(foot);
      expect(onToggleWork).toHaveBeenCalledTimes(1);
    });
  });

  describe('while a message types (busy)', () => {
    it('fades out shut, and is inert and hidden from a screen reader', () => {
      const { container } = bubble({ busy: true }, 'bot-a');
      expect(root(container).style.opacity).toBe('0');
      expect(root(container).getAttribute('aria-hidden')).toBe('true');
      expect(root(container).hasAttribute('inert')).toBe(true);
    });

    it('stays opaque and reachable when open', () => {
      window.localStorage.setItem(KEY('bot-a'), '1');
      const { container } = bubble({ busy: true }, 'bot-a');
      expect(root(container).style.opacity).toBe('1');
      expect(root(container).getAttribute('aria-hidden')).toBe('false');
      expect(root(container).hasAttribute('inert')).toBe(false);
    });

    it('stays opaque when it is opened and the message starts after', () => {
      const { container, again } = bubble({ busy: false }, 'bot-a');
      fireEvent.click(head(container));
      again({ busy: true });
      expect(root(container).style.opacity).toBe('1');
    });

    it('comes back after the quiet period when shut', () => {
      const { container, again } = bubble({ busy: true }, 'bot-a');
      expect(root(container).style.opacity).toBe('0');
      again({ busy: false });
      act(() => { vi.advanceTimersByTime(60_000); });
      expect(root(container).style.opacity).toBe('1');
    });
  });
});

describe('opening the bubble', () => {
  it('announces itself, so the transcript holds it where it was clicked', () => {
    const { container } = bubble({}, 'bot-anchor');
    const heard = vi.fn();
    container.addEventListener(ANCHORED_TOGGLE_EVENT, heard);
    try {
      fireEvent.click(head(container));
      expect(heard).toHaveBeenCalledTimes(1);
    } finally {
      window.localStorage.removeItem(KEY('bot-anchor'));
    }
  });
});

