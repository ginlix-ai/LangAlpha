/**
 * A box that leaves plays its exit where it stood. The layer stops naming its
 * pin and the band it kept clear the moment it is no longer current; a box
 * that kept the pin but not the band went back beside its pin for its exit,
 * leaping across the page from under the words it was written about.
 */
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { render } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { DURATION } from '@/lib/motion';
import { CommentPopover, type CommentPopoverProps } from '../CommentPopover';

/** jsdom plays no animations: each one asked for, for a test to finish. */
type Fade = { el: Element; frames: Keyframe[]; duration: unknown; cancelled: boolean; onfinish: (() => void) | null };
const fades: Fade[] = [];
beforeEach(() => {
  fades.length = 0;
  Element.prototype.animate = function (this: Element, frames, timing) {
    const fade: Fade = { el: this, frames: frames as Keyframe[], duration: (timing as KeyframeAnimationOptions).duration, cancelled: false, onfinish: null };
    fades.push(fade);
    return Object.assign(fade, { cancel: () => { fade.cancelled = true; } }) as unknown as Animation;
  };
});
afterEach(() => { delete (Element.prototype as Partial<Element>).animate; });

function boundary(): HTMLElement {
  const el = document.createElement('div');
  Object.defineProperty(el, 'clientWidth', { value: 900 });
  Object.defineProperty(el, 'clientHeight', { value: 700 });
  document.body.append(el);
  return el;
}

function box(props: Partial<CommentPopoverProps> & Pick<CommentPopoverProps, 'boundary'>) {
  return (
    <CommentPopover
      open
      point={{ x: 300, y: 120 }}
      clear={{ top: 100, bottom: 140 }}
      narrow={false}
      width={320}
      label="Comment"
      focus="field"
      arrival={false}
      replaced={false}
      onDismiss={() => {}}
      onEscape={() => {}}
      onGone={() => {}}
      {...props}
    >
      <textarea aria-label="words" />
    </CommentPopover>
  );
}

const anchorStyle = (container: HTMLElement) => {
  const anchor = container.querySelector<HTMLElement>('.page-comments-anchor')!;
  return { top: anchor.style.top, height: anchor.style.height, left: anchor.style.left };
};

describe('a box leaving', () => {
  it('stays placed against the band it kept clear', () => {
    const edge = boundary();
    const { container, rerender } = render(box({ boundary: edge }));
    const open = anchorStyle(container);
    // Placed against the band: the anchor spans it.
    expect(open).toEqual({ top: '100px', height: '40px', left: '300px' });

    // No longer current: the layer names neither its pin nor its band.
    rerender(box({ boundary: edge, open: false, point: null, clear: null }));
    expect(anchorStyle(container)).toEqual(open);
  });

  it('fades where it stands on the clock its pin and marks leave on, never shrinking toward a corner', () => {
    const edge = boundary();
    const onGone = vi.fn();
    const { rerender } = render(box({ boundary: edge, onGone }));
    expect(fades).toHaveLength(0);
    const el = document.querySelector<HTMLElement>('.page-comment-box')!;
    rerender(box({ boundary: edge, onGone, open: false, point: null, clear: null }));
    // Held mounted while it fades, and let go once the fade has played.
    expect(el.isConnected).toBe(true);
    expect(fades).toHaveLength(1);
    expect(fades[0]).toMatchObject({ frames: [{ opacity: '1' }, { opacity: 0 }], duration: DURATION.exit * 1000 });
    expect(fades[0].el).toBe(el);
    expect(onGone).not.toHaveBeenCalled();
    fades[0].onfinish?.();
    expect(onGone).toHaveBeenCalledTimes(1);

    // No exit of the stylesheet's own: no pop out, and no transition easing each frame again.
    const css = readFileSync(resolve(__dirname, '../CommentLayer.css'), 'utf8').replace(/\/\*[\s\S]*?\*\//g, '');
    const closed = /\.page-comment-box\.pop-in\[data-state='closed'\]\s*\{([^}]*)\}/.exec(css)?.[1] ?? '';
    expect(closed).toMatch(/animation:\s*none/);
    expect(closed).toMatch(/transition:\s*none/);
  });

  it('is whole again when it is reopened mid-fade', () => {
    const edge = boundary();
    const { rerender } = render(box({ boundary: edge }));
    const el = document.querySelector<HTMLElement>('.page-comment-box')!;
    rerender(box({ boundary: edge, open: false, point: null, clear: null }));
    rerender(box({ boundary: edge }));
    expect(fades[0].cancelled).toBe(true);
    expect(el.style.opacity).toBe('');
  });
});
