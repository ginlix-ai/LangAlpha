import opaqueSource from './frameScripts/opaque.js?raw';
import earlySource from './frameScripts/early.js?raw';
import pageSource from './frameScripts/page.js?raw';
import bridgeSource from './frameScripts/bridge.js?raw';
import streamSource from './frameScripts/stream.js?raw';

/**
 * The programs a framed document carries, as it carries them. Each file keeps
 * its notes and lint directives above the program, which starts at the first
 * line opening `(function`: an uncalled function expression the template calls
 * with its arguments. Only what follows goes into the document.
 */
function program(source: string, name: string): string {
  const at = source.search(/^\(function/m);
  if (at < 0) throw new Error(`frameScripts/${name}.js has no program`);
  const code = source.slice(at).replace(/\n$/, '');
  // The program sits in an inline <script>, which this would close.
  if (/<\/script/i.test(code)) throw new Error(`frameScripts/${name}.js would close its <script>`);
  return code;
}

/** Runs first in every document framed with an opaque origin, a connector's page included: `(SEED)`, the storage seed. */
export const OPAQUE_SCRIPT = program(opaqueSource, 'opaque');

/** Runs next in a connector's page, called with no arguments. */
export const PAGE_SCRIPT = program(pageSource, 'page');

/** Runs next in a widget document: `(BASE)`, the base. */
export const EARLY_SCRIPT = program(earlySource, 'early');

/** The parent's side of every widget document: `(MAX)`, the prompt data cap in bytes. */
export const BRIDGE_SCRIPT = program(bridgeSource, 'bridge');

/** The preview's receiver (`buildStreamSrcDoc`), called with no arguments. */
export const STREAM_RECEIVER_SCRIPT = program(streamSource, 'stream');
