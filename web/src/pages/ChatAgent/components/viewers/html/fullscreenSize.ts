import { useSyncExternalStore, type CSSProperties } from 'react';

/**
 * The expanded widget is sized from the widget, not from the screen. It is the
 * inline widget magnified: laid out at the width it has in the chat, so it draws
 * as the person just saw it, and enlarged by a CSS `zoom` on the frame, which
 * keeps its proportions. A widget is fluid, so stretching its layout to a wide
 * dialog only flattens a fixed-height chart into a strip.
 */

/** The toolbar's height; the dialog adds it to the widget's. */
export const TOOLBAR_HEIGHT = 44;
/** The dialog's border, both sides together. */
const BORDER = 2;
/** Enlarged up to this much: past it a chart's text reads as a poster. */
const MAX_ZOOM = 1.5;
/** Flatter than this inline, the widget lays out narrower (its height mostly stays). */
const FLATTEST = 2.4;
/** Never laid out narrower than this for flatness alone. */
const MIN_LAYOUT = 440;
/** Room the toolbar's controls need. */
const MIN_WIDTH = 480;
const MIN_HEIGHT = 280;
const MAX_WIDTH = 1200;
const MAX_HEIGHT = 900;
/** Below this the dialog is a sheet across the screen. */
const NARROW = 640;
const SHEET_MARGIN = 12;

interface Pad { x: number; top: number; bottom: number }
const PAD: Pad = { x: 20, top: 12, bottom: 20 };
const PAD_NARROW: Pad = { x: 12, top: 8, bottom: 12 };

export interface FullscreenLayout {
  /** The frame's layout width, in the widget's own pixels. */
  layoutWidth: number;
  zoom: number;
  pad: Pad;
  /** The dialog's outer width. */
  width: number;
  minHeight: number;
  maxHeight: number;
}

/**
 * Width and magnification, from the inline widget's size and the viewport. They
 * hold while the dialog is open (a viewport resize aside), so a widget whose
 * height changes as it loads moves the dialog's height, never its width.
 */
export function fullscreenLayout(
  inline: { width: number; height: number },
  viewport: { width: number; height: number },
): FullscreenLayout {
  const narrow = viewport.width < NARROW;
  const pad = narrow ? PAD_NARROW : PAD;
  const maxWidth = narrow
    ? viewport.width - 2 * SHEET_MARGIN
    : Math.min(viewport.width * 0.92, MAX_WIDTH);
  const maxHeight = Math.min(viewport.height * 0.88, MAX_HEIGHT);
  const roomWidth = maxWidth - 2 * pad.x - BORDER;
  const roomHeight = maxHeight - TOOLBAR_HEIGHT - pad.top - pad.bottom - BORDER;

  const inlineHeight = Math.max(inline.height, 1);
  let layoutWidth = inline.width;
  if (inline.width / inlineHeight > FLATTEST) {
    layoutWidth = Math.min(inline.width, Math.max(FLATTEST * inlineHeight, MIN_LAYOUT));
  }
  // Never shrunk: a widget too tall to fit even at its own size scrolls, and
  // one wider than the room (a phone) lays out at the room's width instead.
  const zoom = Math.max(1, Math.min(MAX_ZOOM, roomWidth / layoutWidth, roomHeight / inlineHeight));
  if (layoutWidth * zoom > roomWidth) layoutWidth = roomWidth / zoom;

  const width = Math.min(maxWidth, Math.max(Math.min(MIN_WIDTH, maxWidth), layoutWidth * zoom + 2 * pad.x + BORDER));
  return {
    layoutWidth: Math.floor(layoutWidth),
    zoom,
    pad,
    width: Math.round(width),
    minHeight: Math.min(MIN_HEIGHT, maxHeight),
    maxHeight: Math.floor(maxHeight),
  };
}

/** The dialog's height for the widget's current height; past the cap the widget scrolls. */
export function fullscreenHeight(layout: FullscreenLayout, contentHeight: number): { height: number; scrolls: boolean } {
  const { pad, zoom, minHeight, maxHeight } = layout;
  const needed = TOOLBAR_HEIGHT + pad.top + pad.bottom + BORDER + Math.ceil(contentHeight * zoom);
  return { height: Math.min(maxHeight, Math.max(minHeight, needed)), scrolls: needed > maxHeight };
}

/** The frame in the dialog: laid out at the widget's width, `height` tall, and enlarged. */
export function expandedFrameStyle(layout: FullscreenLayout, height: number): CSSProperties {
  return { width: layout.layoutWidth, height, zoom: layout.zoom };
}

function subscribe(onChange: () => void) {
  window.addEventListener('resize', onChange);
  return () => window.removeEventListener('resize', onChange);
}
const idle = () => () => {};
const snapshot = () => `${window.innerWidth}x${window.innerHeight}`;

/**
 * The viewport's size, re-read on resize while `active`: every widget on a
 * page holds this, and only an open one needs to follow the window.
 */
export function useViewportSize(active = true): { width: number; height: number } {
  const [width, height] = useSyncExternalStore(active ? subscribe : idle, snapshot).split('x').map(Number);
  return { width, height };
}
