import type { McpAppPage } from '../../utils/api/mcpApps';
import { scriptJson } from '../viewers/html/docUtils';
import { OPAQUE_SCRIPT, PAGE_SCRIPT } from '../viewers/html/frameScripts';

/**
 * An origin a page may name in its policy: a host, `*.` allowed, over TLS as
 * its server is, or the network could put a script in the page. Anything else
 * could end the directive.
 */
const ORIGIN = /^(?:https|wss):\/\/(?:\*\.)?[a-z0-9.-]+(?::\d+)?\/?$/i;

function origins(value: unknown): string {
  return Array.isArray(value) ? value.filter((v): v is string => typeof v === 'string' && ORIGIN.test(v)).join(' ') : '';
}

/**
 * The page's policy: what its server declared and nothing else, so a page
 * reaches only the hosts the connector named, as every host of these pages
 * enforces. A page it embeds has to pass the app's own `frame-src` as well,
 * which a `srcDoc` frame inherits (lib/framePolicy.ts).
 */
export function appPolicy(csp: McpAppPage['csp']): string {
  const assets = `'unsafe-inline' data: blob: ${origins(csp.resourceDomains)}`.trimEnd();
  const media = `data: blob: ${origins(csp.resourceDomains)}`.trimEnd();
  return [
    "default-src 'none'",
    `script-src 'unsafe-eval' ${assets}`,
    `style-src ${assets}`,
    `img-src ${media}`,
    `font-src ${media}`,
    `media-src ${media}`,
    `worker-src ${media}`,
    `connect-src ${`data: blob: ${origins(csp.connectDomains)}`.trimEnd()}`,
    `frame-src ${origins(csp.frameDomains) || "'none'"}`,
    `base-uri ${origins(csp.baseUriDomains) || "'none'"}`,
    "object-src 'none'",
    "form-action 'none'",
  ].join('; ');
}

/**
 * The server's document behind its policy and the scripts that hold it to its
 * frame. They come before all of it, since where its own head starts is the
 * page's to say, and one in a comment would take the policy with it. The
 * parser puts them in a head and reads the page's own as more of the same.
 */
export function buildAppDocument(page: McpAppPage, seed: Record<string, string>): string {
  return '<!doctype html>'
    + `<meta http-equiv="Content-Security-Policy" content="${appPolicy(page.csp)}">`
    + `<script>${OPAQUE_SCRIPT}(${scriptJson(seed)});${PAGE_SCRIPT}();</script>`
    // A byte order mark is text here, and would start the body.
    + page.html.trimStart();
}
