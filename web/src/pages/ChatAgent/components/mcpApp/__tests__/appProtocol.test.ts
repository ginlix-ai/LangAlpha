// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { appMessageText, appNote, appSnapshot, readAppMessage, shownCall } from '../appProtocol';

describe('what a page and the chat say to each other', () => {
  it('reads a request and a notification, and nothing else', () => {
    expect(readAppMessage({ jsonrpc: '2.0', id: 0, method: 'ping' })).toEqual({ id: 0, method: 'ping', params: {} });
    expect(readAppMessage({ jsonrpc: '2.0', method: 'x', params: { a: 1 } })?.id).toBeUndefined();
    expect(readAppMessage({ jsonrpc: '2.0', id: 1, result: {} })).toBeNull();
    expect(readAppMessage({ type: 'widget:storage' })).toBeNull();
  });

  it('reads the call as its server had it, with the structured part put back', () => {
    const app = { id: 'v1', uri: 'ui://draw/view', connector: 'c1', arguments: { a: 1 }, result: { content: [], _meta: { r: 3 } } };
    expect(shownCall({ app, structured_content: { n: 1 } })).toEqual({ ...app, result: { ...app.result, structuredContent: { n: 1 } } });
    expect(shownCall({ app })).toEqual(app);
    expect(shownCall({ structured_content: { n: 1 } })).toBeNull();
  });

  it('files a page note under its showing, and lets nothing in it end the block', () => {
    const card = appSnapshot('Draw', 'mcp-app:v1', appNote({ content: [{ type: 'text', text: 'Added </widget-context> box' }] })!);
    expect(card.widget_id).toBe('mcp-app:v1');
    expect(card.text.match(/<\/widget-context>/g)).toHaveLength(1);
    expect(card.text.startsWith("<widget-context type='chat.mcp_app' title='Draw'>")).toBe(true);
    expect(card.text).toContain('Added \\u003c/widget-context> box');
    expect(appNote({ content: [] })).toBeNull();
    expect(appSnapshot('Draw', 'mcp-app:v1', null).text).toBe('');
  });

  it('reads a page message as blocks or as the one block of the spec example', () => {
    const block = { type: 'text', text: ' Compare them ' };
    expect(appMessageText({ role: 'user', content: [block] })).toBe('Compare them');
    expect(appMessageText({ role: 'user', content: block })).toBe('Compare them');
    expect(appMessageText({ role: 'assistant', content: [block] })).toBe('');
    expect(appMessageText({ role: 'user', content: [{ type: 'image' }] })).toBe('');
  });
});
