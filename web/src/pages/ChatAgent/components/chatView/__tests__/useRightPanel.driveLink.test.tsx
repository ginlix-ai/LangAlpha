/**
 * `?drive=<the Drive page's own query>` on a chat's address opens that place
 * in the panel beside it, once, and leaves the address as the chat's own.
 */
import React from 'react';
import { act, renderHook } from '@testing-library/react';
import { MemoryRouter, useLocation, useNavigate } from 'react-router';
import { describe, expect, it, vi } from 'vitest';
import { useRightPanel } from '../useRightPanel';

const link = (query: string) => new URLSearchParams({ drive: query }).toString();

function chat(entry: { pathname: string; search: string; state?: unknown }, active = true) {
  const { result, rerender } = renderHook(({ isActive }) => ({
    panel: useRightPanel({
      isMobile: false,
      workspaceId: 'ws',
      isActive,
      containerRef: { current: null },
      setFilePanelWorkspaceId: vi.fn(),
      filePanelWorkspaceId: null,
      messages: [],
    }),
    location: useLocation(),
    navigate: useNavigate(),
  }), {
    initialProps: { isActive: active },
    wrapper: ({ children }) => <MemoryRouter initialEntries={[entry]}>{children}</MemoryRouter>,
  });
  return { result, show: () => rerender({ isActive: true }) };
}

describe('the ?file= link of a chat', () => {
  it('opens the file at its section, and drops both from the address', () => {
    const { result } = chat({ pathname: '/chat/t/t1', search: '?turn=4&file=q3.html&section=q3%2520costs' });
    expect(result.current.panel.panelTarget).toMatchObject({ kind: 'file', path: 'q3.html', location: { anchor: 'q3 costs' } });
    expect(result.current.location.search).toBe('?turn=4');
  });
});

describe('the ?drive= link of a chat', () => {
  it('opens a file shared by link in the panel, and drops itself alone from the address', () => {
    const state = { workspaceId: 'ws' };
    const { result } = chat({ pathname: '/chat/t/t1', search: `?turn=4&${link('shared=1&link=TnVftlXfU0nN')}`, state });
    expect(result.current.panel.panelTarget).toMatchObject({ kind: 'drive', loc: { shared: true, link: 'TnVftlXfU0nN' } });
    expect(result.current.location).toMatchObject({ pathname: '/chat/t/t1', search: '?turn=4', state });
  });

  it('opens any other place in the Drive as the Drive page reads it', () => {
    const { result } = chat({ pathname: '/chat/t/t1', search: `?${link('space=team-research&file=a%2FQ3+100%25.md')}` });
    expect(result.current.panel.panelTarget).toMatchObject({ kind: 'drive', loc: { space: 'team-research', file: 'a/Q3 100%.md', shared: false } });
  });

  it('opens each later link to the same chat too', () => {
    const { result } = chat({ pathname: '/chat/t/t1', search: `?${link('shared=1&link=codeA')}` });
    act(() => void result.current.navigate(`/chat/t/t1?${link('shared=1&link=codeB')}`));
    expect(result.current.panel.panelTarget).toMatchObject({ loc: { link: 'codeB' } });
    expect(result.current.location.search).toBe('');
  });

  it('is left for the chat on screen: a hidden one reads it only once shown', () => {
    const { result, show } = chat({ pathname: '/chat/t/t1', search: `?${link('shared=1&link=codeA')}` }, false);
    expect(result.current.panel.panelTarget).toBeNull();
    expect(result.current.location.search).not.toBe('');
    show();
    expect(result.current.panel.panelTarget).toMatchObject({ loc: { link: 'codeA' } });
  });
});
