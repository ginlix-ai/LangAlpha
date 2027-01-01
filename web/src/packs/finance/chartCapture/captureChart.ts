import { randomUUID } from '@/lib/randomUUID';
import html2canvas from 'html2canvas';
import { api } from '@/api/client';
import { PANEL_CAPTURE_MS } from '../marketLayouts/panelTiming';
import { layoutReport } from '../marketLayouts/layoutReport';

/** A chart as it stood on screen: the picture, and what it shows in words for the agent. */
export interface ChartCapture {
  png: string;
  report: string;
}

/**
 * What a picture of the chart says in words, read in the same turn as the
 * pixels are copied: the pointer or a pan can move the chart while the picture
 * is still being made. A layout's panes are measured by default.
 */
type Describe = () => string;

/** When a picture the server asked for stops waiting for panels. The server gives up after 8 seconds, with drawing and sending still to come. */
const ASKED_MS = 6000;
/** What a panel gets after a paint that ends late: an answer already on its way. */
const PANEL_GRACE_MS = 250;

// The installed panels paint their own content inside opaque-origin frames.
// Accept only a raster image from the frame asked, never markup from it.
// Its time runs from `painted`: painting the page holds up the thread the answer arrives on.
function panelImage(frame: HTMLIFrameElement, painted: Promise<unknown>, deadline: number): Promise<HTMLImageElement | null> {
  return new Promise(resolve => {
    const id = randomUUID();
    let timer = 0;
    let finished = false;
    painted.then(() => {
      if (finished) return;
      const wait = Math.max(PANEL_GRACE_MS, Math.min(PANEL_CAPTURE_MS, deadline - performance.now()));
      timer = window.setTimeout(() => finish(null), wait);
    }, () => finish(null));
    function finish(image: HTMLImageElement | null) {
      finished = true;
      window.clearTimeout(timer);
      window.removeEventListener('message', receive);
      resolve(image);
    }
    function receive(e: MessageEvent) {
      if (e.source !== frame.contentWindow || e.origin !== 'null' || e.data?.id !== id) return;
      const png = e.data.png;
      if (typeof png !== 'string' || !png.startsWith('data:image/png;base64,') || png.length > 6000000) return finish(null);
      const image = new Image();
      image.onload = () => finish(image);
      image.onerror = () => finish(null);
      image.src = png;
    }
    window.addEventListener('message', receive);
    frame.contentWindow?.postMessage({ type: 'market:capture', id, head: frame.dataset.head, version: Number(frame.dataset.version) }, '*');
  });
}

/**
 * html2canvas finds a font's baseline by putting a 1px image beside some text,
 * and the app's reset makes every image a block, which drops all text by most
 * of a line. This puts that one image back inline while it measures.
 */
const BASELINE_PROBE = 'img[src^="data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP"]{display:inline!important}';

/** The next frame, when what a pointer leaving the chart drew is gone. A tab out of sight draws none, so not for long. */
const settled = () => new Promise<void>((resolve) => {
  const timer = window.setTimeout(resolve, 100);
  requestAnimationFrame(() => requestAnimationFrame(() => {
    window.clearTimeout(timer);
    resolve();
  }));
});

async function paint(root: HTMLElement, options: Parameters<typeof html2canvas>[1]): Promise<HTMLCanvasElement> {
  const style = document.createElement('style');
  style.textContent = BASELINE_PROBE;
  document.head.appendChild(style);
  try {
    return await html2canvas(root, options);
  } finally {
    style.remove();
  }
}

/**
 * A picture of the chart on screen, a single one or a layout: its canvases
 * with everything the page draws over them (the readouts, the agent's cards,
 * the comments), which the chart library's own screenshot leaves out. A
 * layout's `root` is its panes; the picture takes in the bars around them.
 *
 * It is of one instant. html2canvas copies the page and its canvases before it
 * first waits, and a panel answers its messages in order, so what the user does
 * next reaches neither.
 *
 * `deadline`, on the clock of `performance.now`, is when the picture is wanted:
 * a panel still silent near it is left out.
 */
export async function captureChart(
  root: HTMLElement, describe: Describe = () => layoutReport(root), deadline = Infinity, retry = true,
): Promise<ChartCapture> {
  const shown = root.closest<HTMLElement>('.market-chart-container') ?? root;
  const scale = Math.min(window.devicePixelRatio || 1, 2);
  await settled();
  const frames = Array.from(root.querySelectorAll<HTMLIFrameElement>('.market-panel-frame'));
  const bounds = shown.getBoundingClientRect();
  if (!bounds.width || !bounds.height) throw new Error('The chart is not on screen');
  const tracks = '.history-split, .layout-panes';
  const scrollers = Array.from(root.querySelectorAll<HTMLElement>(tracks));
  const scroll = scrollers.map(el => el.scrollTop);
  const rects = frames.map(f => f.getBoundingClientRect());
  const viewports = frames.map(f => scrollers.filter(s => s.contains(f)).map(s => s.getBoundingClientRect()));
  const sizes = frames.map(f => [f.clientWidth, f.clientHeight]);
  const header = Array.from(root.querySelectorAll('.layout-pane header'), el => el.getBoundingClientRect())
    .find(rect => rect.top >= bounds.top && rect.bottom <= bounds.bottom);
  let report = describe();
  const painting = paint(shown, { logging: false, scale, onclone: (doc, clone) => {
    // Every opening animation starts over in the clone, and the chart's own
    // holds it blank until it ends.
    const still = doc.createElement('style');
    still.textContent = '*,*::before,*::after{animation:none!important;transition:none!important}';
    doc.head.appendChild(still);
    // Left where it stands, for the styles it takes from the page around it,
    // and held to the size on screen.
    Object.assign(clone.style, { flex: 'none', width: bounds.width + 'px', height: bounds.height + 'px' });
    // Preserve the grid tracks while replacing opaque frames with their images.
    clone.querySelectorAll<HTMLElement>('.layout-pane header span').forEach(span => {
      if (span.scrollWidth <= span.clientWidth) span.style.overflow = 'visible';
    });
    clone.querySelectorAll('iframe').forEach(el => {
      const placeholder = document.createElement('div');
      placeholder.className = el.className;
      if (el.dataset.panel) placeholder.dataset.panel = el.dataset.panel;
      placeholder.style.gridColumn = getComputedStyle(el).gridColumn;
      el.replaceWith(placeholder);
    });
    // Replacing a frame can reset the scroll around it.
    clone.querySelectorAll(tracks).forEach((el, i) => { el.scrollTop = scroll[i]; });
    // A pane can stand part way into a pixel. The screen draws its canvas on
    // whole ones; drawn where it stands, every thin line would blur.
    const origin = clone.getBoundingClientRect();
    const offPixel = (at: number) => Math.round(at * scale) / scale - at;
    const nudges = Array.from(clone.querySelectorAll('canvas'), el => {
      const rect = el.getBoundingClientRect();
      return { el, x: offPixel(rect.left - origin.left), y: offPixel(rect.top - origin.top) };
    });
    nudges.forEach(({ el, x, y }) => Object.assign(el.style, { marginLeft: x + 'px', marginTop: y + 'px' }));
  } });
  const answers = new Map<HTMLIFrameElement, HTMLImageElement | null>();
  const panels = Promise.all(frames.map(async frame => {
    answers.set(frame, await panelImage(frame, painting, deadline));
  }));
  const canvas = await painting;
  // A panel resized or replaced since the grid was copied no longer fits it.
  const outdated = () => frames.some((frame, i) => {
    const img = answers.get(frame);
    return img ? img.naturalWidth !== sizes[i][0] || img.naturalHeight !== sizes[i][1] : !frame.isConnected;
  });
  const startOver = () => {
    if (retry && root.isConnected) return captureChart(root, describe, deadline, false);
    throw new Error('MarketView resized during capture');
  };
  // A paint that has to be done again does not wait for its panels.
  if (outdated()) return startOver();
  const context = canvas.getContext('2d')!;
  context.resetTransform();
  // The DOM clone can paint a blank page during a transition. Check the native
  // header before compositing panels, which would disguise an empty capture.
  if (header?.width && header.height) {
    const pixels = context.getImageData((header.left - bounds.left) * scale, (header.top - bounds.top) * scale, header.width * scale, header.height * scale).data;
    if (pixels.every((value, i) => value === pixels[i % 4])) {
      if (!retry || !root.isConnected) throw new Error('Blank MarketView chart capture');
      await new Promise<void>((resolve, reject) => {
        const timer = window.setTimeout(() => {
          cancelAnimationFrame(frame);
          reject(new Error('Blank MarketView chart capture'));
        }, 250);
        const frame = requestAnimationFrame(() => {
          window.clearTimeout(timer);
          resolve();
        });
      });
      return captureChart(root, describe, deadline, false);
    }
  }
  await panels;
  if (outdated()) return startOver();
  context.scale(scale, scale);
  context.translate(-bounds.left, -bounds.top);
  frames.forEach((frame, i) => {
    const img = answers.get(frame);
    if (!img) {
      report += '\nPanel unavailable: ' + frame.title;
      return;
    }
    const rect = rects[i];
    context.save();
    // Scrolled part way out of its panes, a panel is cut at their edge, not drawn over the bars beyond it.
    for (const view of viewports[i]) {
      context.beginPath();
      context.rect(view.left, view.top, view.width, view.height);
      context.clip();
    }
    context.drawImage(img, rect.left, rect.top, rect.width, rect.height);
    context.restore();
  });
  return { png: canvas.toDataURL('image/png'), report };
}

/** A layout's picture, its data as it was drawn there, read by `read`, and the id and intervals its chart view carries. */
export async function captureLayout(
  root: HTMLElement, read: () => string | null | undefined,
): Promise<ChartCapture & { view?: string; timeframes?: string[] }> {
  let timeframes: string[] | undefined;
  const capture = await captureChart(root, () => {
    const context = read();
    if (!context) throw new Error('The layout has no data to describe');
    timeframes = root.dataset.timeframes?.split(' ');
    return context + '\n' + layoutReport(root);
  });
  return { ...capture, view: root.dataset.view, timeframes };
}

/** Answers the server's asks for a picture of the chart it knows as `id`, until the returned function is called. */
export function listenForCapture(
  id: string, root: HTMLElement, capture: () => Promise<ChartCapture | null> = () => captureChart(root, undefined, performance.now() + ASKED_MS),
): () => void {
  const listener = async (event: Event) => {
    const { view_id, request_id } = (event as CustomEvent).detail;
    if (view_id !== id || typeof request_id !== 'string' || !root.isConnected) return;
    const result = await capture().catch((error: Error) => ({
      error: error.message === 'Blank MarketView chart capture' ? 'blank' : 'unavailable',
    })) ?? { error: 'unavailable' };
    const reply = !root.isConnected ? { error: 'changed' }
      : 'png' in result && (result.png.length > 8_000_000 || result.report.length > 12_000) ? { error: 'oversize' } : result;
    try {
      await api.post('/api/v1/users/me/market-layouts/capture/' + encodeURIComponent(request_id), reply);
    } catch (error) {
      console.warn('MarketView capture delivery failed', error);
    }
  };
  window.addEventListener('finance.layout_capture', listener);
  return () => window.removeEventListener('finance.layout_capture', listener);
}
