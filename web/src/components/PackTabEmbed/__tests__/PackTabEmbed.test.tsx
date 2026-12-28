import React from 'react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { act, render, renderHook, screen, waitFor } from '@testing-library/react';
import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
import { createTestQueryClient } from '@/test/utils';
import { queryKeys } from '@/lib/queryKeys';
import type { PackTabKind, PackTabProps } from '@/packs/slots/filePanel';

/**
 * A pack's tab on a page, with a stub kind: pack `p` adds `note`, whose ask
 * names a text and maybe a source, and pack `q` serves the source `shelf`.
 */

interface NoteAsk { text: string; source?: string }
interface NoteSpec { text: string; edits: number }

const { body, boom } = vi.hoisted(() => ({ body: vi.fn(), boom: { current: false } }));
vi.mock('virtual:packs/filePanel', async () => {
  const { StickyNote } = await import('lucide-react');
  const note: PackTabKind<NoteSpec, NoteAsk> = {
    parse: () => null,
    store: (spec) => ({ ...spec }),
    id: (spec) => spec.text,
    viewOf: (ask) => ask.text || null,
    open: (ask) => ({ text: ask.text, edits: 0 }),
    sourceOf: (ask) => ask.source ?? null,
    label: (spec) => ({ name: spec.text, detail: null }),
    icon: StickyNote,
  };
  const Note = (props: PackTabProps<NoteSpec>) => {
    body(props);
    if (boom.current) throw new Error('broken body');
    return (
      <div data-testid="note">
        {props.spec.text} · {props.spec.edits}
        <button type="button" onClick={() => props.onChange({ ...props.spec, edits: props.spec.edits + 1 })}>edit</button>
        <button type="button" onClick={() => props.onRetarget({ ...props.spec, text: 'moved' })}>move</button>
      </div>
    );
  };
  return {
    default: [
      { pack: 'p', part: { tabs: { note }, bodies: { note: Note } } },
      { pack: 'q', part: { tabs: {}, bodies: {}, sources: [{ kind: 'note', name: 'shelf', load: () => Promise.resolve({}) }] } },
    ],
  };
});

// The suite's build carries one pack; here the server's list is taken as it is, so it can name the stub's two.
vi.mock('@/packs/offered', async (original) => {
  const actual = await original<typeof import('@/packs/offered')>();
  // One value per list, as the real one keeps, so a read of it is the same snapshot each time.
  const interned = new Map<string, Set<string>>();
  const offeredPacks = (server: readonly string[] | null | undefined) => {
    if (!Array.isArray(server)) return actual.BUILD_PACKS;
    const key = server.join(',');
    if (!interned.has(key)) interned.set(key, new Set(server));
    return interned.get(key)!;
  };
  return { ...actual, offeredPacks };
});

import { PackTabEmbed, usePackTabOffered, type PackTabEmbedKind } from '..';

const NOTE = 'note' as PackTabEmbedKind;
const ask = (value: NoteAsk) => value as never;
const UNAVAILABLE = 'This view isn\'t available here.';
const FAILED = /Couldn't load this view/;

function client(packs?: string[]): QueryClient {
  const c = createTestQueryClient();
  c.setQueryDefaults(queryKeys.features.list(), { gcTime: Infinity });
  if (packs) c.setQueryData(queryKeys.features.list(), { packs });
  return c;
}
const wrap = (c: QueryClient) => ({ children }: { children: React.ReactNode }) => <QueryClientProvider client={c}>{children}</QueryClientProvider>;
const page = (c: QueryClient, ui: React.ReactElement) => render(ui, { wrapper: wrap(c) });

beforeEach(() => {
  vi.clearAllMocks();
  boom.current = false;
});

describe('a pack tab on a page', () => {
  it('draws the body in the page\'s box, offered nothing a page has not', async () => {
    page(client(['p', 'q']), <PackTabEmbed kind={NOTE} ask={ask({ text: 'hello' })} workspaceId="ws" className="my-box" style={{ height: 300 }} />);
    expect(await screen.findByTestId('note')).toHaveTextContent('hello · 0');
    const box = screen.getByTestId('note').parentElement!;
    expect(box).toHaveClass('my-box');
    expect(box).toHaveClass('relative');
    expect(box).toHaveStyle({ height: '300px' });
    expect(body.mock.lastCall![0]).toMatchObject({
      spec: { text: 'hello', edits: 0 }, workspaceId: 'ws', onAddContext: null, onOpenPage: null, commentUi: null, active: true, fixedView: true,
    });
  });

  it('keeps what the reader did over an equal ask, and starts afresh for another', async () => {
    const c = client(['p', 'q']);
    const { rerender } = page(c, <PackTabEmbed kind={NOTE} ask={ask({ text: 'hello' })} />);
    const edit = await screen.findByRole('button', { name: 'edit' });
    act(() => edit.click());
    act(() => edit.click());
    expect(await screen.findByTestId('note')).toHaveTextContent('hello · 2');
    // A new object, equal to the last, with its keys in another order.
    rerender(<PackTabEmbed kind={NOTE} ask={ask({ text: 'hello', source: undefined })} />);
    expect(screen.getByTestId('note')).toHaveTextContent('hello · 2');
    // A move within the kind is the tab's own.
    act(() => screen.getByRole('button', { name: 'move' }).click());
    expect(screen.getByTestId('note')).toHaveTextContent('moved · 2');
    rerender(<PackTabEmbed kind={NOTE} ask={ask({ text: 'other' })} />);
    expect(await screen.findByTestId('note')).toHaveTextContent('other · 0');
  });

  it.each([
    ['the kind\'s pack is not offered', ['q'], { text: 'hello' }],
    ['the source\'s pack is not offered', ['p'], { text: 'hello', source: 'shelf' }],
    ['no pack serves the source', ['p', 'q'], { text: 'hello', source: 'nowhere' }],
    ['the kind opens nothing for the ask', ['p', 'q'], { text: '' }],
  ])('says it is not available where %s', async (_, packs, value) => {
    page(client(packs), <PackTabEmbed kind={NOTE} ask={ask(value)} />);
    expect(await screen.findByText(UNAVAILABLE)).toBeInTheDocument();
    await act(async () => {});
    expect(body).not.toHaveBeenCalled();
  });

  it('says it is not available for a kind no pack adds', async () => {
    page(client(['p', 'q']), <PackTabEmbed kind={'nothing' as PackTabEmbedKind} ask={ask({ text: 'hello' })} />);
    expect(await screen.findByText(UNAVAILABLE)).toBeInTheDocument();
  });

  it('says it is loading, not missing, until the server has said which packs it runs', async () => {
    const c = client();
    page(c, <PackTabEmbed kind={NOTE} ask={ask({ text: 'hello' })} />);
    await act(async () => {});
    expect(screen.getByRole('status')).toHaveTextContent('Loading...');
    act(() => { c.setQueryData(queryKeys.features.list(), { packs: ['p'] }); });
    expect(await screen.findByTestId('note')).toBeInTheDocument();
  });

  it('has a height of its own for a page that names none, which any the page names replaces', () => {
    const { container, rerender } = page(client(['p']), <PackTabEmbed kind={NOTE} ask={ask({ text: 'hello' })} />);
    const box = container.querySelector('[data-pack-tab]');
    expect(box).toHaveClass('h-80');
    expect(box!.className).not.toMatch(/min-h/);
    rerender(<PackTabEmbed kind={NOTE} ask={ask({ text: 'hello' })} className="h-40" />);
    expect(box).not.toHaveClass('h-80');
    expect(box).toHaveClass('h-40');
  });

  it('keeps a body\'s failure to its box, and to the ask that failed', async () => {
    const error = vi.spyOn(console, 'error').mockImplementation(() => {});
    boom.current = true;
    const ui = (text: string) => <div><h1>The page</h1><PackTabEmbed kind={NOTE} ask={ask({ text })} /></div>;
    const { rerender } = page(client(['p']), ui('hello'));
    expect(await screen.findByText(FAILED)).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'The page' })).toBeInTheDocument();
    boom.current = false;
    rerender(ui('other'));
    expect(await screen.findByTestId('note')).toHaveTextContent('other · 0');
    error.mockRestore();
  });
});

describe('asking whether a page can show a pack tab', () => {
  it('says once the server and the kinds have answered', async () => {
    const offered = client(['p', 'q']);
    const yes = renderHook(() => usePackTabOffered(NOTE, ask({ text: 'hello', source: 'shelf' })), { wrapper: wrap(offered) });
    await waitFor(() => expect(yes.result.current).toBe(true));
    const no = renderHook(() => usePackTabOffered(NOTE, ask({ text: 'hello', source: 'shelf' })), { wrapper: wrap(client(['p'])) });
    await waitFor(() => expect(no.result.current).toBe(false));
  });

  it('does not know before the server has said which packs it runs', async () => {
    const { result } = renderHook(() => usePackTabOffered(NOTE, ask({ text: 'hello' })), { wrapper: wrap(client()) });
    await act(async () => {});
    expect(result.current).toBeUndefined();
  });
});
