/**
 * A URL an agent, a search result or a data vendor supplied, as an `href` the
 * app will render: an `http:`/`https:` address (a relative one resolves
 * against the page), or nothing. Another scheme (`data:`, `file:`,
 * `vbscript:`, an app's own protocol) would hand the click to something other
 * than a web page.
 */
export function webHref(url: string | null | undefined): string | undefined {
  if (!url) return undefined;
  try {
    const { protocol } = new URL(url, window.location.href);
    return protocol === 'http:' || protocol === 'https:' ? url : undefined;
  } catch {
    return undefined;
  }
}
