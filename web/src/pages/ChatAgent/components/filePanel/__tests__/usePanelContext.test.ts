import { describe, it, expect, vi } from 'vitest';
import { renderHook } from '@testing-library/react';
import type { ContextPayload } from '@/components/ui/chat-input.types';
import { usePanelContext } from '../usePanelContext';

const folders = { dirName: 'Home', siblings: [{ workspaceId: 'ws-ai', dirName: 'AI Disruption' }] };
const quote: ContextPayload = { kind: 'quote', snippet: '22', from: { kind: 'file', path: 'report.md', label: 'report.md:L3', lineCount: 1 } };
const range: ContextPayload = { kind: 'chip', source: 'range', path: 'model.xlsx', locator: 'A!B4', label: 'model.xlsx#A!B4', snippet: '1' };
const paste: ContextPayload = { kind: 'chip', source: 'paste', label: 'x', snippet: 'x' };

function added(otherId: string | null, ctx: ContextPayload) {
  const add = vi.fn();
  renderHook(() => usePanelContext(add, { otherId, folders })).result.current(ctx);
  return add.mock.calls[0][0];
}

describe('usePanelContext', () => {
  it("names another workspace's file by the path the chat's agent opens it at", () => {
    expect(added('ws-ai', { kind: 'file', path: 'report.md' })).toEqual({ kind: 'file', path: '../AI Disruption/report.md' });
    expect(added('ws-ai', quote)).toMatchObject({ from: { path: '../AI Disruption/report.md', label: 'report.md:L3' } });
    expect(added('ws-ai', range)).toMatchObject({ path: '../AI Disruption/model.xlsx', locator: 'A!B4' });
  });

  it("hands on what is the view's own, or from no file, as it is", () => {
    expect(added(null, quote)).toBe(quote);
    expect(added('ws-ai', paste)).toBe(paste);
  });
});
