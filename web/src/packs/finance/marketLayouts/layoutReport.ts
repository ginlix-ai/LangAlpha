import { FOCUS_SPACING } from './layoutFrame';

// Both the headless page and a live inspection measure the rendered elements.
export function layoutReport(root: HTMLElement) {
  const bounds = root.getBoundingClientRect();
  const warnings: string[] = [];
  if (root.dataset.version) warnings.push(root.dataset.version);
  if (root.dataset.selection) warnings.push('Selected in ' + root.dataset.selection);
  if (root.dataset.unmatchedWindow) warnings.push('Some requested dates were unavailable. Those panes use their default range.');
  const sizes: string[] = [];
  const blocks = root.querySelectorAll<HTMLElement>('.layout-pane, .market-panel-frame');
  blocks.forEach((block, i) => {
    const rect = block.getBoundingClientRect();
    const header = block.querySelector('header');
    const label = block.title || (header
      ? Array.from(header.children, el => el.textContent?.trim()).filter(Boolean).join(' ')
      : block.innerText);
    const plot = block.querySelector<HTMLElement>('.layout-plot');
    const spacing = Number(plot?.dataset.spacing);
    const name = 'Block ' + (i + 1);
    sizes.push(name + ' ' + Math.round(rect.width) + '×' + Math.round(rect.height) + ' ' + label
      + (spacing ? ' (' + spacing.toFixed(1) + ' px/bar)' : '')
      + (plot?.dataset.overlays ? ' · volume overlays ' + plot.dataset.overlays : ''));
    if (rect.bottom > bounds.bottom + 1 || rect.top < bounds.top - 1) warnings.push(name + ' needs vertical scrolling');
    if (header && [header, ...header.children].some(el => el.scrollWidth > el.clientWidth + 1 && el.clientWidth)) {
      warnings.push(name + ' has clipped labels');
    }
    if (plot && !plot.querySelector('canvas')) warnings.push(name + ' has no chart');
    const profile = header?.querySelector<HTMLElement>('[data-profile]')?.dataset.profile;
    if (profile === 'profileZoom') warnings.push(name + ' needs a narrower date range to show per-candle profiles.');
    if (profile === 'profileUnavailable') warnings.push(name + ' has no intraday volume for profiles.');
    if (profile === 'profilePartial') warnings.push(name + ' has incomplete intraday volume for profiles.');
    if (!profile && block.classList.contains('layout-candles') && spacing && plot?.dataset.framing !== 'manual') {
      if (spacing < 4) warnings.push(name + ' candles are crowded. Reduce optional context or widen the pane.');
      if (spacing > FOCUS_SPACING * 1.25) {
        const hint = !root.dataset.selection ? 'Increase sessions if history allows.'
          : plot?.dataset.framing === 'adaptive' ? 'Check whether earlier history is available.'
          : 'Try before="auto" in onSelect to fit earlier context.';
        warnings.push(name + ' candles are stretched. ' + hint);
      }
    }
    if (!header && !block.title) warnings.push(name + ' cannot compare these symbols');
  });
  return [Math.round(bounds.width) + '×' + Math.round(bounds.height), ...sizes, ...warnings].join('\n');
}
