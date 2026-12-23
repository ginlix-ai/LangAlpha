/** Whether the browser can move a frame without reloading its document. */
export const canMoveFrame = () => typeof Element !== 'undefined' && 'moveBefore' in Element.prototype;

/** DOM's lib types `moveBefore` on Document only. */
type MovingParent = Element & { moveBefore(node: Node, child: Node | null): void };

/** Moves `host` to the end of `parent`, its frame keeping its document. */
export function moveFrame(parent: Element, host: Element): void {
  if (host.parentNode !== parent) (parent as MovingParent).moveBefore(host, null);
}

/** Where frames wait to finish: in the document, since a frame out of it stops, and out of sight. */
let leaving: HTMLDivElement | null = null;

/**
 * Takes a frame out of the tree React is about to remove without stopping
 * what runs in it, so its page can save before it goes. Returns what ends it,
 * or null in a browser that cannot move a frame alive: there it stops with
 * what held it, as any frame does.
 */
export function outlive(frame: HTMLIFrameElement): (() => void) | null {
  if (!frame.isConnected || !canMoveFrame()) return null;
  if (!leaving?.isConnected) {
    leaving = document.createElement('div');
    leaving.hidden = true;
    document.body.append(leaving);
  }
  moveFrame(leaving, frame);
  return () => frame.remove();
}
