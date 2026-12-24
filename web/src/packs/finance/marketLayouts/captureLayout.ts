import { randomUUID } from '@/lib/randomUUID';
import html2canvas from 'html2canvas';
import { api } from '@/api/client';
import { PANEL_CAPTURE_MS } from './panelTiming';
import { layoutReport } from './layoutReport';

// The installed panels paint their own content inside opaque-origin frames.
// Accept only a raster image from the frame asked, never markup from it.
function panelImage(frame: HTMLIFrameElement): Promise<HTMLImageElement | null> {
  return new Promise(resolve => {
    const id = randomUUID();
    const timer = window.setTimeout(() => finish(null), PANEL_CAPTURE_MS);
    function finish(image: HTMLImageElement | null) {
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

export async function captureLayout(root: HTMLElement, retry = true): Promise<{ png: string; report: string }> {
  const frames = Array.from(root.querySelectorAll<HTMLIFrameElement>('.market-panel-frame'));
  const bounds = root.getBoundingClientRect();
  const tracks = '.history-split, .layout-panes';
  const scroll = Array.from(root.querySelectorAll(tracks), el => el.scrollTop);
  const rects = frames.map(f => f.getBoundingClientRect());
  const header = Array.from(root.querySelectorAll('.layout-pane header'), el => el.getBoundingClientRect())
    .find(rect => rect.top >= bounds.top && rect.bottom <= bounds.bottom);
  let report = layoutReport(root);
  const [canvas, images] = await Promise.all([
    html2canvas(root, { logging: false, scale: 1, onclone: (doc, clone) => {
      // A cloned sidebar can restart its opening animation. Give the snapshot
      // the exact size of the live viewport independent of the app shell.
      doc.body.appendChild(clone);
      Object.assign(clone.style, {
        position: 'fixed', top: '0', left: '0', containerType: 'inline-size',
        width: bounds.width + 'px', height: bounds.height + 'px',
        font: getComputedStyle(root).font,
      });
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
      // Moving the clone into the body resets its nested scroll offsets.
      clone.querySelectorAll(tracks).forEach((el, i) => { el.scrollTop = scroll[i]; });
    } }),
    Promise.all(frames.map(panelImage)),
  ]);
  // Frames paint independently. A resize during capture can mix a new
  // bitmap with the previous grid even when the selected dates are unchanged.
  const resized = frames.some((frame, i) => {
    const rect = frame.getBoundingClientRect();
    const img = images[i];
    return !frame.isConnected || rect.width !== rects[i].width || rect.height !== rects[i].height ||
      (img && (img.naturalWidth !== frame.clientWidth || img.naturalHeight !== frame.clientHeight));
  });
  if (resized) {
    if (retry && root.isConnected) return captureLayout(root, false);
    throw new Error('MarketView resized during capture');
  }
  const context = canvas.getContext('2d')!;
  context.resetTransform();
  // The DOM clone can paint a blank page during a transition. Check the native
  // header before compositing panels, which would disguise an empty capture.
  if (header?.width && header.height) {
    const pixels = context.getImageData(header.left - bounds.left, header.top - bounds.top, header.width, header.height).data;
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
      return captureLayout(root, false);
    }
  }
  images.forEach((img, i) => {
    const rect = rects[i];
    const y = rect.top - bounds.top;
    if (!img) report += '\nPanel unavailable: ' + frames[i].title;
    else context.drawImage(img, rect.left - bounds.left, y, rect.width, rect.height);
  });
  return { png: canvas.toDataURL('image/png'), report };
}

// Panel bitmaps arrive asynchronously. If the user navigated on the same
// chart, take one fresh pair rather than attach a different period's text.
export async function captureLayoutContext(root: HTMLElement, read: () => string | null | undefined) {
  for (let attempt = 0; attempt < 2; attempt++) {
    if (!root.isConnected) return;
    const navigation = root.dataset.navigation;
    const context = read();
    const image = await captureLayout(root);
    if (!root.isConnected) return;
    if (context && navigation === root.dataset.navigation && context === read()) return { ...image, context };
  }
  throw new Error('MarketView changed during capture');
}

export function listenForCapture(id: string, root: HTMLDivElement) {
  const listener = async (event: Event) => {
    const { view_id, request_id } = (event as CustomEvent).detail;
    if (view_id !== id || typeof request_id !== 'string' || !root.isConnected) return;
    const navigation = root.dataset.navigation;
    const result = await captureLayout(root).catch(error => ({
      error: error.message === 'Blank MarketView chart capture' ? 'blank' : 'unavailable',
    }));
    const reply = !root.isConnected || navigation !== root.dataset.navigation ? { error: 'changed' }
      : 'png' in result && result.png.length > 8_000_000 ? { error: 'oversize' } : result;
    try {
      await api.post('/api/v1/users/me/market-layouts/capture/' + encodeURIComponent(request_id), reply);
    } catch (error) {
      console.warn('MarketView capture delivery failed', error);
    }
  };
  window.addEventListener('finance.layout_capture', listener);
  return () => window.removeEventListener('finance.layout_capture', listener);
}
