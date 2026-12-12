import { describe, expect, it } from 'vitest';
import { findMessageElement, resolveScrollContent } from '../scrollDom';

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
