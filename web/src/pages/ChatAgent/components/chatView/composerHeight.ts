/**
 * Publishes the height of a composer floating over its list on the column
 * they share, as `--composer-h`: the list pads its end by it and the
 * jump-to-latest pill sits above it. Returns what stops it.
 */
export function publishComposerHeight(el: HTMLElement): () => void {
  const column = el.parentElement;
  if (!column) return () => {};
  // A cached thread view is display:none and measures 0. Keep the last real
  // height so it comes back with the right padding: publishing 0 there let
  // the reactivated view pin to the bottom with the last message under the
  // composer, then jump once the real height landed.
  const publish = () => {
    if (el.offsetHeight) column.style.setProperty('--composer-h', `${el.offsetHeight}px`);
  };
  publish();
  const ro = new ResizeObserver(publish);
  ro.observe(el);
  return () => ro.disconnect();
}
