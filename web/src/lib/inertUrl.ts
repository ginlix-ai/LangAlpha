/**
 * URLs for bytes the app did not write: a workspace file, a share's file, a
 * Drive file, an upload.
 *
 * A `blob:` URL the app mints belongs to the app's origin and is served with
 * the blob's type. Opened as a document (a new tab, "Open image in new tab",
 * a frame), an SVG, HTML or XML blob becomes a document of that origin. The server's own answer for the same file carries a
 * sandbox and `nosniff`; a blob made from it keeps neither. So such bytes get
 * a URL that cannot become a scripted document here: an object URL only under
 * a type no browser renders as markup, and an SVG, which an `<img>` draws only
 * under its own type, as a `data:` URL, whose document has an opaque origin.
 */

/**
 * Types a browser shows as an image, media, a PDF or plain text, never as
 * markup. An empty type is not one of them: the browser sniffs it.
 */
const PASSIVE_TYPES = new Set([
  'image/png', 'image/jpeg', 'image/gif', 'image/webp', 'image/avif', 'image/bmp',
  'image/x-icon', 'image/vnd.microsoft.icon', 'image/apng',
  'application/pdf', 'text/plain', 'text/csv', 'application/json',
  'application/octet-stream', 'application/zip',
]);

const SVG_TYPE = 'image/svg+xml';

/** A MIME type without its parameters, as types are compared. */
export function essence(type: string): string {
  return type.split(';', 1)[0].trim().toLowerCase();
}

/** Whether `type` is SVG's: the bytes an `<img>` gets as a `data:` URL here, never an object URL. */
export function isSvg(type: string): boolean {
  return essence(type) === SVG_TYPE;
}

function isPassive(type: string): boolean {
  const t = essence(type);
  return PASSIVE_TYPES.has(t) || t.startsWith('audio/') || t.startsWith('video/');
}

/** `blob` under a type that cannot render as a document; the bytes are the same. */
export function inertBlob(blob: Blob): Blob {
  return isPassive(blob.type) ? blob : new Blob([blob], { type: 'application/octet-stream' });
}

/** An object URL of `blob` that, opened as a page, downloads or shows bytes but runs nothing. */
export function inertObjectUrl(blob: Blob): string {
  return URL.createObjectURL(inertBlob(blob));
}

/**
 * Save `href` as a file named `name`. The anchor is in the document for the
 * click, since some browsers drop a detached anchor's download.
 */
export function clickDownload(href: string, name: string): void {
  const a = document.createElement('a');
  a.href = href;
  a.download = name;
  document.body.appendChild(a);
  a.click();
  a.remove();
}

/**
 * The extension a browser gives a file of one of these types saved under a
 * name without one. Retyped (`inertBlob`), the blob no longer says what it is,
 * so the name has to.
 */
const SAVE_EXTENSIONS: Record<string, string> = {
  'text/html': 'html',
  'application/xhtml+xml': 'xhtml',
  'image/svg+xml': 'svg',
  'text/xml': 'xml',
  'application/xml': 'xml',
};

/** `name`, ending in its type's extension when it has none (a widget saved under its title). */
function savedName(name: string, type: string): string {
  const ext = SAVE_EXTENSIONS[essence(type)];
  return ext && !/\.[a-z0-9]{1,8}$/i.test(name) ? `${name}.${ext}` : name;
}

/**
 * Save `blob` as a file named `name`, through an inert object URL revoked
 * `revokeAfterMs` after the click, or at once when that is 0.
 */
export function downloadBlob(blob: Blob, name: string, revokeAfterMs = 0): void {
  const url = inertObjectUrl(blob);
  clickDownload(url, savedName(name, blob.type));
  if (revokeAfterMs > 0) setTimeout(() => URL.revokeObjectURL(url), revokeAfterMs);
  else URL.revokeObjectURL(url);
}

export function base64(bytes: Uint8Array): string {
  let binary = '';
  for (let i = 0; i < bytes.length; i += 0x8000) binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  return btoa(binary);
}

/** An SVG's bytes as a `data:` URL: an `<img>` draws it, and as a page it has no origin of the app's. */
export function svgDataUrl(bytes: ArrayBuffer | Uint8Array): string {
  return `data:${SVG_TYPE};base64,${base64(bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes))}`;
}

/**
 * A URL an `<img>` shows `blob` through: an SVG as a `data:` URL, anything
 * else as an inert object URL. Revoking the `data:` form is a no-op, so a
 * caller revokes whichever it got.
 */
export async function imageUrl(blob: Blob): Promise<string> {
  if (isSvg(blob.type)) return svgDataUrl(await blob.arrayBuffer());
  return inertObjectUrl(blob);
}

/** The `imageUrl` of bytes the caller has already typed (`type` from the file's name). */
export function imageUrlOfBytes(bytes: ArrayBuffer, type: string): string {
  if (isSvg(type)) return svgDataUrl(bytes);
  return inertObjectUrl(new Blob([bytes], { type }));
}
