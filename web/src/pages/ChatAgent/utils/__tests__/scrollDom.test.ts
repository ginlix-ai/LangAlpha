import { describe, expect, it } from 'vitest';
import { ANCHOR_OFFSET_PX, findMessageElement, resolveScrollContent, spotTop } from '../scrollDom';

describe('resolveScrollContent', () => {
  it('finds the marked transcript behind a placeholder drawn at its width', () => {
    const viewport = document.createElement('div');
    viewport.innerHTML =
      '<div data-transcript-floor><div><div class="max-w-3xl" id="skeleton"></div></div>' +
      '<div><div data-transcript-content class="max-w-3xl" id="transcript"></div></div></div>';

    expect(resolveScrollContent(viewport).id).toBe('transcript');
  });

  it('falls back to the transcript width class on a surface with no mark', () => {
    const viewport = document.createElement('div');
    viewport.innerHTML = '<div><div class="max-w-3xl" id="transcript"></div></div>';

    expect(resolveScrollContent(viewport).id).toBe('transcript');
  });
});

describe('findMessageElement', () => {
  it('finds a message folded into a run as the run\'s row', () => {
    const viewport = document.createElement('div');
    viewport.innerHTML = '<div data-message-id="m-1" data-message-ids="m-1 m-2 m-3"></div><div data-message-id="m-9"></div>';
    const run = viewport.firstElementChild;
    expect(findMessageElement(viewport, 'm-1')).toBe(run);
    expect(findMessageElement(viewport, 'm-3')).toBe(run);
    expect(findMessageElement(viewport, 'm-9')).toBe(viewport.lastElementChild);
    expect(findMessageElement(viewport, 'm-4')).toBeNull();
  });
});

describe('spotTop', () => {
  const rect = (top: number, height = 20) => ({ top, bottom: top + height, height }) as DOMRect;
  /** A 600px view, its turn starting at `turn` and the words at `words`, both from its top. */
  const topFor = (turn: number, words: number) => {
    const viewport = document.createElement('div');
    viewport.innerHTML = '<div data-message-id="m"></div>';
    Object.defineProperty(viewport, 'clientHeight', { value: 600 });
    viewport.scrollTop = 1000;
    viewport.getBoundingClientRect = () => rect(0, 600);
    viewport.firstElementChild!.getBoundingClientRect = () => rect(turn);
    return spotTop(viewport, 'm', { getBoundingClientRect: () => rect(words) } as Range);
  };

  it('keeps the turn\'s start on screen with the words where both fit', () => {
    expect(topFor(100, 500)).toBe(1100 - ANCHOR_OFFSET_PX);
  });

  it('brings words further down the turn a third of the way into view', () => {
    expect(topFor(100, 4000)).toBe(5000 - 200);
  });
});
