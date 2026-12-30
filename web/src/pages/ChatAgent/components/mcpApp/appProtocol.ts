import { MCP_APP_CONTEXT_TYPE, type WidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import { wrapWidgetContext } from '@/lib/chatContext/wrapWidgetContext';
import type { ThemePalette } from '../viewers/html/frameTheme';

/** The MCP Apps revision this host speaks. */
export const APPS_PROTOCOL = '2026-01-26';

export type DisplayMode = 'inline' | 'fullscreen';

/** One JSON-RPC message from a page: a request when it has an id. */
export interface AppMessage {
  id?: string | number;
  method: string;
  params: Record<string, unknown>;
}

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);

/** A request or notification from the page, or null for anything else it posts. */
export function readAppMessage(data: unknown): AppMessage | null {
  if (!isObject(data) || data.jsonrpc !== '2.0' || typeof data.method !== 'string') return null;
  const id = typeof data.id === 'string' || typeof data.id === 'number' ? data.id : undefined;
  return { id, method: data.method, params: isObject(data.params) ? data.params : {} };
}

/** JSON-RPC's own code for a method the host does not answer. */
export const METHOD_NOT_FOUND = -32601;
/** A call the host tried and could not finish. */
export const CALL_FAILED = -32000;

/** The spec's colour names, from the app's. */
const STYLE_VARS: Record<string, keyof ThemePalette['vars']> = {
  '--color-background-primary': '--color-bg-card',
  '--color-background-secondary': '--color-bg-elevated',
  '--color-background-tertiary': '--color-bg-surface',
  '--color-text-primary': '--color-text-primary',
  '--color-text-secondary': '--color-text-secondary',
  '--color-text-tertiary': '--color-text-tertiary',
  '--color-text-danger': '--color-loss',
  '--color-text-success': '--color-success',
  '--color-text-warning': '--color-warning',
  '--color-text-info': '--color-info',
  '--color-border-primary': '--color-border-default',
  '--color-border-secondary': '--color-border-muted',
  '--color-ring-primary': '--color-accent-primary',
};

export function styleVariables(palette: ThemePalette): Record<string, string> {
  const out: Record<string, string> = { '--font-sans': 'system-ui, sans-serif', '--font-mono': 'ui-monospace, monospace' };
  for (const [name, from] of Object.entries(STYLE_VARS)) {
    const value = palette.vars[from];
    if (value) out[name] = value;
  }
  return out;
}

/** One call shown in its server's page, as the server had it (`app_call`, src/server/services/mcp_app_meta.py). */
export interface ShownCall {
  /** This showing's own id, which what the user does in the page is kept under. */
  id: string;
  uri: string;
  connector: string;
  arguments: Record<string, unknown>;
  /** The server's `CallToolResult`. */
  result: Record<string, unknown>;
}

/** The call an `mcp_app` artifact carries, or null for one that has none to draw. */
export function shownCall(artifact: Record<string, unknown>): ShownCall | null {
  const app = artifact.app;
  if (!isObject(app)) return null;
  const { id, uri, connector, arguments: args, result } = app;
  if (typeof id !== 'string' || typeof uri !== 'string' || typeof connector !== 'string') return null;
  const structured = artifact.structured_content;
  return {
    id,
    uri,
    connector,
    arguments: isObject(args) ? args : {},
    result: { ...(isObject(result) ? result : {}), ...(isObject(structured) ? { structuredContent: structured } : {}) },
  };
}

/** The text of a page's content: a list of blocks, or the single block the spec's own example sends. */
function textOf(content: unknown): string {
  const blocks = (Array.isArray(content) ? content : [content]).filter(isObject);
  return blocks.flatMap((b) => (b.type === 'text' && typeof b.text === 'string' ? [b.text] : [])).join('\n').trim();
}

/** What a page asks to say in the chat (`ui/message`); empty for anything that is not a user's text. */
export function appMessageText(params: Record<string, unknown>): string {
  return params.role === 'user' ? textOf(params.content) : '';
}

/** The most of a page's note that goes with a message. */
const CONTEXT_MAX = 32 * 1024;

/**
 * A page's card for the message box: what it says the user did in it
 * (`ui/update-model-context`), or with nothing said, only that the message
 * came from it, which the server words. Each note replaces the page's last, so
 * the card is filed under the showing. `<` is escaped: the page writes this text, and
 * `</widget-context>` in it would end the block it sits in.
 */
export function appSnapshot(name: string, storageId: string, note: { said: string; body: string } | null): WidgetContextSnapshot {
  const text = note && `What the user last did in ${name}'s view in this chat, as ${name} reports it:\n${note.body}`;
  return {
    widget_type: MCP_APP_CONTEXT_TYPE,
    widget_id: storageId,
    label: name,
    description: note?.said.replace(/\s+/g, ' ').slice(0, 120) || undefined,
    captured_at: new Date().toISOString(),
    text: text ? wrapWidgetContext(MCP_APP_CONTEXT_TYPE, { title: name }, text.replace(/</g, '\\u003c')) : '',
    data: {},
  };
}

/** What a page's note says, or null when it says nothing. */
export function appNote(params: Record<string, unknown>): { said: string; body: string } | null {
  const said = textOf(params.content);
  const data = isObject(params.structuredContent) ? JSON.stringify(params.structuredContent) : '';
  const body = [said, data].filter(Boolean).join('\n').slice(0, CONTEXT_MAX);
  return body ? { said, body } : null;
}
