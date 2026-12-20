/**
 * A bot's avatar draws its photo or its character, and outside its own chat
 * the character stays still until its row is pointed at, focused or tapped.
 */
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { seededLook, type CharacterLook } from '@/components/botCharacter/look';
import { BotAvatar, TOUCH_WAKE_MS } from '../BotAvatarView';
import { BotAvatar as LazyBotAvatar } from '../BotAvatar';
import { OwnedBotAvatar } from '../OwnedBotAvatar';

const liveLabels = { pat: 'Pat Iris', recall: 'Recall Iris' };
const look: CharacterLook = { kind: 'character', shape: 'gem', hue: 'violet', eyes: 'ovals', accessory: 'cap', face: true, kit: 'standard' };
const state = () => screen.getByTestId('bot-character').getAttribute('data-state');
const pointer = (type: 'pointerEnter' | 'pointerLeave' | 'pointerDown', el: Element, pointerType = 'mouse') =>
  fireEvent[type](el, { pointerType });
/** The hello's hop, as the browser ends it (jsdom runs no animations). */
const hopEnds = () => fireEvent.animationEnd(screen.getByTestId('bot-character').querySelector('.bc-bd')!);

describe('BotAvatar', () => {
  // The wrapper loads its drawing once; every later render (OwnedBotAvatar's
  // included) then draws at once.
  beforeAll(async () => {
    render(<LazyBotAvatar name="Iris" size={30} look={look} />);
    const box = screen.getByTestId('bot-avatar-pending');
    expect(box.style.width).toBe('30px');
    expect(screen.queryByTestId('bot-avatar')).toBeNull();
    expect(await screen.findByTestId('bot-character')).toBeTruthy();
    expect(screen.getByTestId('bot-avatar').style.width).toBe('30px');
    expect(screen.queryByTestId('bot-avatar-pending')).toBeNull();
    cleanup();
  });

  it('draws the stored character', () => {
    render(<BotAvatar name="Iris" size={48} look={look} />);
    expect(screen.getByTestId('bot-avatar').dataset.look).toBe('character');
    expect(screen.getByTestId('bot-character').querySelector('[data-part="accessory"]')).not.toBeNull();
  });

  it("draws the name's own look with none stored", () => {
    const { container } = render(<BotAvatar name="Iris" size={48} />);
    const seeded = render(<BotAvatar name="Iris" size={48} look={seededLook('Iris')} />).container;
    expect(container.querySelector('[data-part="body"]')?.getAttribute('d'))
      .toBe(seeded.querySelector('[data-part="body"]')?.getAttribute('d'));
  });

  it('draws a photo round, and the character if the photo will not load', () => {
    render(<BotAvatar name="Iris" size={32} look={{ kind: 'photo', url: 'https://example.com/iris.png' }} />);
    const img = screen.getByRole('presentation', { hidden: true });
    expect(img.getAttribute('src')).toBe('https://example.com/iris.png');
    expect(img.className).toContain('rounded-full');
    expect(img.className).toContain('object-cover');
    fireEvent.error(img);
    expect(screen.getByTestId('bot-avatar').dataset.look).toBe('character');
  });

  it('is live in its own chat', () => {
    render(<BotAvatar name="Iris" look={look} liveLabels={liveLabels} state="working" />);
    expect(state()).toBe('working');
  });

  it('dozes only while idle and wakes for a pointer or work', () => {
    vi.useFakeTimers();
    try {
      const { rerender } = render(<BotAvatar name="Iris" look={look} liveLabels={liveLabels} />);
      act(() => vi.advanceTimersByTime(90_000));
      expect(state()).toBe('sleeping');
      pointer('pointerEnter', screen.getByTestId('bot-avatar'));
      expect(state()).toBe('idle');
      act(() => vi.advanceTimersByTime(90_000));
      expect(state()).toBe('sleeping');
      rerender(<BotAvatar name="Iris" look={look} liveLabels={liveLabels} state="searching" />);
      act(() => vi.advanceTimersByTime(90_000));
      expect(state()).toBe('searching');
      rerender(<BotAvatar name="Iris" look={look} liveLabels={liveLabels} />);
      expect(state()).toBe('idle');
    } finally {
      vi.useRealTimers();
    }
  });

  describe('elsewhere', () => {
    beforeEach(() => vi.useFakeTimers());
    afterEach(() => vi.useRealTimers());

    it('stays still until its row is pointed at, says hello, then shows its state', () => {
      render(<div data-bot-wake="" data-testid="row"><BotAvatar name="Iris" look={look} state="waiting" /><span>Iris</span></div>);
      const row = screen.getByTestId('row');
      expect(state()).toBe('still');
      pointer('pointerEnter', row);
      expect(state()).toBe('hello');
      // Another part's animation ending is not the hop's.
      fireEvent.animationEnd(screen.getByTestId('bot-character'));
      expect(state()).toBe('hello');
      hopEnds();
      expect(state()).toBe('waiting');
      pointer('pointerLeave', row);
      expect(state()).toBe('still');
    });

    it('wakes for the nearest button it sits in', () => {
      render(<button type="button">Pick <BotAvatar name="Iris" look={look} /></button>);
      pointer('pointerEnter', screen.getByRole('button'));
      hopEnds();
      expect(state()).toBe('idle');
    });

    it('wakes for a while on a tap', () => {
      render(<button type="button"><BotAvatar name="Iris" look={look} /></button>);
      const button = screen.getByRole('button');
      pointer('pointerDown', button, 'touch');
      pointer('pointerLeave', button, 'touch');
      hopEnds();
      expect(state()).toBe('idle');
      act(() => { vi.advanceTimersByTime(TOUCH_WAKE_MS); });
      expect(state()).toBe('still');
    });

    it('wakes inside an owned avatar, which keeps its badge', () => {
      render(
        <button type="button">
          <OwnedBotAvatar name="Iris" owner={{ name: 'Bo', avatarUrl: null }} look={look} size={28} />
        </button>,
      );
      expect(screen.getByTestId('bot-owner-badge')).toBeTruthy();
      pointer('pointerEnter', screen.getByRole('button'));
      expect(state()).toBe('hello');
    });
  });
});
