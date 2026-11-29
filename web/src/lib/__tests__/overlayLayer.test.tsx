import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { act, render, renderHook } from '@testing-library/react';

// The count lives in the module, so each test starts from a fresh copy.
let mod: typeof import('../overlayLayer');
let portal: typeof import('@/components/ui/overlay-portal');
beforeEach(async () => {
  vi.resetModules();
  mod = await import('../overlayLayer');
  portal = await import('@/components/ui/overlay-portal');
});

// Let go after each test: a held area with a measured overlay measures again
// every frame, in a module copy the next test no longer uses.
const releases: Array<() => void> = [];
const held = (release: () => void) => {
  releases.push(release);
  return release;
};
afterEach(() => {
  for (const release of releases.splice(0)) release();
});

const rect = (left: number, top: number, width: number, height: number) =>
  ({ left, top, width, height, right: left + width, bottom: top + height, x: left, y: top, toJSON: () => ({}) }) as DOMRect;

/** An element drawn at `box`, as layout would place it. */
function placed(box: DOMRect): HTMLElement {
  const node = document.createElement('div');
  node.getBoundingClientRect = () => box;
  return node;
}

const STAGE = rect(600, 40, 600, 800);
const settle = () => act(async () => { await Promise.resolve(); });

describe('the overlay layer', () => {
  it('says nothing is overlaid while no area is held', async () => {
    const release = held(mod.holdOverlay(null));
    await settle();
    expect(mod.isOverlaid()).toBe(false);
    release();
  });

  it('counts an overlay over the area, nested ones included, until the last closes', async () => {
    const heard = vi.fn();
    mod.onOverlaid(heard);
    held(mod.holdArea(placed(STAGE)));
    const dialog = held(mod.holdOverlay(null));
    const menu = held(mod.holdOverlay(() => [rect(700, 100, 200, 300)]));
    await settle();
    expect(mod.isOverlaid()).toBe(true);
    menu();
    menu();
    await settle();
    expect(mod.isOverlaid()).toBe(true);
    dialog();
    await settle();
    expect(mod.isOverlaid()).toBe(false);
    expect(heard).toHaveBeenCalledTimes(2);
  });

  it('leaves the area alone for an overlay drawn elsewhere on the page', async () => {
    held(mod.holdArea(placed(STAGE)));
    held(mod.holdOverlay(() => [rect(10, 10, 120, 24)]));
    await settle();
    expect(mod.isOverlaid()).toBe(false);
  });

  it('counts an overlay that has no size yet, which is about to draw somewhere', async () => {
    held(mod.holdArea(placed(STAGE)));
    held(mod.holdOverlay(() => [rect(0, 0, 0, 0)]));
    await settle();
    expect(mod.isOverlaid()).toBe(true);
  });

  it('leaves the area alone for an overlay hidden by visibility, wherever its box sits', async () => {
    held(mod.holdArea(placed(STAGE)));
    const toolbar = placed(rect(650, 60, 120, 24));
    toolbar.style.visibility = 'hidden';
    document.body.append(toolbar);
    held(mod.holdOverlay(() => mod.boxesOf([toolbar])));
    await settle();
    expect(mod.isOverlaid()).toBe(false);
    toolbar.remove();
  });

  it('counts a modal only while it is drawn, not from a view hidden from the page', async () => {
    held(mod.holdArea(placed(STAGE)));
    const view = document.createElement('div');
    const dialog = document.createElement('div');
    view.append(dialog);
    document.body.append(view);
    held(mod.holdModal(dialog));
    await settle();
    expect(mod.isOverlaid()).toBe(true);
    view.style.display = 'none';
    await act(async () => { await new Promise((resolve) => requestAnimationFrame(resolve)); });
    expect(mod.isOverlaid()).toBe(false);
    view.remove();
  });

  it('follows an overlay that moves onto the area after it opened', async () => {
    let at = rect(10, 10, 120, 24);
    held(mod.holdArea(placed(STAGE)));
    held(mod.holdOverlay(() => [at]));
    await settle();
    expect(mod.isOverlaid()).toBe(false);
    at = rect(650, 60, 120, 24);
    await act(async () => { await new Promise((resolve) => requestAnimationFrame(resolve)); });
    expect(mod.isOverlaid()).toBe(true);
  });

  it('nets out an overlay that remounts within one task', async () => {
    const heard = vi.fn();
    mod.onOverlaid(heard);
    held(mod.holdArea(placed(STAGE)));
    const first = held(mod.holdOverlay(null));
    await settle();
    first();
    const second = held(mod.holdOverlay(null));
    await settle();
    expect(heard).toHaveBeenCalledTimes(1);
    second();
  });

  it('counts an overlay ref while its element is mounted', async () => {
    held(mod.holdArea(placed(STAGE)));
    const { result } = renderHook(() => mod.useOverlayRef<HTMLDivElement>());
    const node = placed(rect(700, 100, 200, 300)) as HTMLDivElement;
    let cleanup: (() => void) | void;
    act(() => { cleanup = result.current(node) as (() => void) | void; });
    await settle();
    expect(mod.isOverlaid()).toBe(true);
    act(() => { cleanup?.(); });
    await settle();
    expect(mod.isOverlaid()).toBe(false);
  });

  it('hands the ref it wraps its node, and on detach the cleanup that ref returned or null', async () => {
    const node = placed(rect(700, 100, 200, 300)) as HTMLDivElement;
    const disconnect = vi.fn();
    const theirs = vi.fn((_: HTMLDivElement | null) => disconnect);
    const { result } = renderHook(() => mod.useOverlayRef<HTMLDivElement>(theirs));
    let cleanup: (() => void) | void;
    act(() => { cleanup = result.current(node) as (() => void) | void; });
    expect(theirs).toHaveBeenCalledWith(node);
    act(() => { cleanup?.(); });
    // React 19 calls a returned cleanup on detach instead of the ref with null.
    expect(disconnect).toHaveBeenCalledTimes(1);
    expect(theirs).toHaveBeenCalledTimes(1);

    const object = { current: null as HTMLDivElement | null };
    const { result: objectRef } = renderHook(() => mod.useOverlayRef<HTMLDivElement>(object));
    act(() => { cleanup = objectRef.current(node) as (() => void) | void; });
    expect(object.current).toBe(node);
    act(() => { cleanup?.(); });
    expect(object.current).toBeNull();
  });

  it('counts no overlay that is kept mounted but not drawn, nor one inside a hidden part of the page', async () => {
    held(mod.holdArea(placed(STAGE)));
    const { result } = renderHook(() => mod.useOverlayRef<HTMLDivElement>());
    // A draft composer kept in a chat that is not in front: no size, and hidden.
    const chat = document.createElement('div');
    chat.style.display = 'none';
    const composer = placed(rect(0, 0, 0, 0)) as HTMLDivElement;
    chat.append(composer);
    document.body.append(chat);
    let cleanup: (() => void) | void;
    act(() => { cleanup = result.current(composer) as (() => void) | void; });
    await settle();
    expect(mod.isOverlaid()).toBe(false);
    // The chat comes back to the front, and the composer counts again.
    chat.style.display = '';
    await act(async () => { await new Promise((resolve) => requestAnimationFrame(resolve)); });
    expect(mod.isOverlaid()).toBe(true);
    act(() => { cleanup?.(); });
    chat.remove();
  });

  it('measures a portaled overlay by what it renders, and an empty one nowhere', async () => {
    held(mod.holdArea(placed(STAGE)));
    const { rerender, unmount } = render(<portal.OverlayPortal>{null}</portal.OverlayPortal>);
    await settle();
    expect(mod.isOverlaid()).toBe(false);
    rerender(<portal.OverlayPortal><div>menu</div></portal.OverlayPortal>);
    await act(async () => { await new Promise((resolve) => requestAnimationFrame(resolve)); });
    // jsdom lays nothing out, so the menu has no size yet and counts.
    expect(mod.isOverlaid()).toBe(true);
    unmount();
    await settle();
    expect(mod.isOverlaid()).toBe(false);
  });

  it('counts a mobile bottom sheet while it is open', async () => {
    const { MobileBottomSheet } = await import('@/components/ui/mobile-bottom-sheet');
    held(mod.holdArea(placed(STAGE)));
    const { unmount } = render(<MobileBottomSheet open onClose={() => {}}>details</MobileBottomSheet>);
    await settle();
    expect(mod.isOverlaid()).toBe(true);
    unmount();
    await settle();
    expect(mod.isOverlaid()).toBe(false);
  });
});
