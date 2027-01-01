import { act } from '@testing-library/react';
import { vi } from 'vitest';
import type { PageToViewer } from '../../pageProtocol';

/** The page's end of the bridge: `send` speaks as the page, `post` records what it is told. */
export function fakeBridge(path = 'r.html', session: string | number = 's') {
  let listener: (message: PageToViewer) => void = () => {};
  const send = (message: PageToViewer) => listener(message);
  const post = vi.fn();
  const bridge = {
    session,
    path,
    ready: true,
    post,
    subscribe: (next: (message: PageToViewer) => void) => {
      listener = next;
      return () => {};
    },
  };
  /** The reader picks an element on the page. */
  const pick = (title: string | null = 'Report') => act(() => send({
    type: 'page:pick',
    anchor: { kind: 'element', path: '#a' },
    rect: { x: 10, y: 20, width: 100, height: 30 },
    title,
    press: null,
  } as PageToViewer));
  return { bridge, post, send, pick };
}

/** The comment UI with tab `t` in comment mode and no list open. */
export const fakeUi = () => ({
  modeTab: 't' as string,
  listTab: null as string | null,
  showDoc: () => () => {},
  showDraft: vi.fn(),
  setList: vi.fn(),
  setMode: vi.fn(),
});
