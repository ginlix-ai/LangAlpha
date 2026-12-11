import { afterEach, describe, expect, it, vi } from 'vitest';
import { downloadBlob, imageUrl, imageUrlOfBytes, inertBlob, inertObjectUrl, isSvg, svgDataUrl } from '../inertUrl';

const SVG = '<svg xmlns="http://www.w3.org/2000/svg"><script>parent.stolen = document.cookie</script></svg>';
const bytes = (text: string) => new TextEncoder().encode(text);

/** The blob each object URL was minted from, in order. */
function mintedBlobs() {
  const blobs: Blob[] = [];
  vi.spyOn(URL, 'createObjectURL').mockImplementation((blob) => {
    blobs.push(blob as Blob);
    return `blob:test/${blobs.length}`;
  });
  return blobs;
}

afterEach(() => {
  vi.restoreAllMocks();
  vi.useRealTimers();
});

describe('inertBlob', () => {
  it.each(['text/html', 'text/html;charset=utf-8', 'image/svg+xml', 'application/xhtml+xml', 'text/xml', 'application/xml', ''])(
    'retypes %j, which a browser could render as a scripted page',
    (type) => {
      const blob = new Blob(['<html><script>1</script></html>'], { type });
      const inert = inertBlob(blob);
      expect(inert.type).toBe('application/octet-stream');
      expect(inert.size).toBe(blob.size);
    },
  );

  it.each(['image/png', 'image/jpeg', 'application/pdf', 'text/plain', 'video/mp4', 'audio/mpeg', 'application/zip'])(
    'keeps %j, which a browser only shows or saves',
    (type) => {
      const blob = new Blob(['x'], { type });
      expect(inertBlob(blob)).toBe(blob);
    },
  );
});

describe('inertObjectUrl', () => {
  it('mints the URL from the retyped blob', () => {
    const blobs = mintedBlobs();
    inertObjectUrl(new Blob(['<html></html>'], { type: 'text/html' }));
    expect(blobs.map((b) => b.type)).toEqual(['application/octet-stream']);
  });
});

describe('downloadBlob', () => {
  function clicked() {
    const saved: { href: string; name: string; attached: boolean }[] = [];
    vi.spyOn(HTMLAnchorElement.prototype, 'click').mockImplementation(function (this: HTMLAnchorElement) {
      saved.push({ href: this.href, name: this.download, attached: this.isConnected });
    });
    return saved;
  }

  it('saves the retyped blob through an attached anchor and revokes its URL after the click', () => {
    const blobs = mintedBlobs();
    const revoke = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {});
    const saved = clicked();
    downloadBlob(new Blob(['<svg></svg>'], { type: 'image/svg+xml' }), 'a.svg');
    expect(blobs.map((b) => b.type)).toEqual(['application/octet-stream']);
    expect(saved).toEqual([{ href: 'blob:test/1', name: 'a.svg', attached: true }]);
    expect(revoke).toHaveBeenCalledWith('blob:test/1');
    expect(document.querySelector('a[download]')).toBeNull();
  });

  it.each([
    ['text/html', 'UI widget', 'UI widget.html'],
    ['text/html;charset=utf-8', 'report', 'report.html'],
    ['image/svg+xml', 'chart', 'chart.svg'],
    ['text/html', 'page.HTML', 'page.HTML'],
    ['text/html', 'notes.htm', 'notes.htm'],
    ['text/plain', 'notes', 'notes'],
  ])('saves a %j blob named %j as %j', (type, name, saved) => {
    mintedBlobs();
    vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {});
    const anchors = clicked();
    downloadBlob(new Blob(['x'], { type }), name);
    expect(anchors.map((a) => a.name)).toEqual([saved]);
  });

  it('waits the delay it is given before revoking', () => {
    vi.useFakeTimers();
    mintedBlobs();
    const revoke = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {});
    clicked();
    downloadBlob(new Blob(['x'], { type: 'text/plain' }), 'a.txt', 1000);
    expect(revoke).not.toHaveBeenCalled();
    vi.advanceTimersByTime(1000);
    expect(revoke).toHaveBeenCalledWith('blob:test/1');
  });
});

describe('isSvg', () => {
  it.each(['image/svg+xml', 'IMAGE/SVG+XML', ' image/svg+xml ; charset=utf-8'])('reads %j as SVG', (type) => {
    expect(isSvg(type)).toBe(true);
  });

  it.each(['image/png', 'image/svg', 'text/xml', ''])('reads %j as not SVG', (type) => {
    expect(isSvg(type)).toBe(false);
  });
});

describe('image URLs', () => {
  it('gives an SVG a data: URL and mints no object URL for it', async () => {
    const blobs = mintedBlobs();
    const url = await imageUrl(new Blob([SVG], { type: 'image/svg+xml' }));
    expect(url).toBe(`data:image/svg+xml;base64,${btoa(SVG)}`);
    expect(blobs).toEqual([]);
  });

  it('gives a raster image an object URL under its own type', async () => {
    const blobs = mintedBlobs();
    expect(await imageUrl(new Blob(['png'], { type: 'image/png' }))).toBe('blob:test/1');
    expect(blobs.map((b) => b.type)).toEqual(['image/png']);
  });

  it('never mints an HTML file named as an image under its own type', async () => {
    const blobs = mintedBlobs();
    await imageUrl(new Blob(['<script>1</script>'], { type: 'text/html' }));
    expect(blobs.map((b) => b.type)).toEqual(['application/octet-stream']);
  });

  it('reads typed bytes the same way', () => {
    const blobs = mintedBlobs();
    expect(imageUrlOfBytes(bytes(SVG).buffer as ArrayBuffer, 'image/svg+xml')).toBe(svgDataUrl(bytes(SVG)));
    imageUrlOfBytes(bytes('png').buffer as ArrayBuffer, 'image/png');
    expect(blobs.map((b) => b.type)).toEqual(['image/png']);
  });

  it('encodes bytes past one chunk and outside ASCII', () => {
    const text = `<svg>${'图'.repeat(40_000)}</svg>`;
    const url = svgDataUrl(bytes(text));
    const decoded = new TextDecoder().decode(Uint8Array.from(atob(url.split(',')[1]), (c) => c.charCodeAt(0)));
    expect(decoded).toBe(text);
  });
});
