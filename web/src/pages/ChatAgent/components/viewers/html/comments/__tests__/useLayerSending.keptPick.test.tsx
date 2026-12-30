import React from 'react';
import { describe, expect, it, vi, beforeEach } from 'vitest';
import { waitFor, renderHook } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import type { Artifact, ArtifactDestinations, ArtifactTarget, DestinationThread } from '@/types/api';
import type { CommentTarget } from '../../../../../utils/api/artifacts';
import { CommentSurfaceContext } from '../commentSurface';
import { useLayerSending } from '../useLayerSending';
import type { CommentUi } from '../useCommentUi';

const api = vi.hoisted(() => ({
  findArtifact: vi.fn(),
  getArtifactDestinations: vi.fn(),
  findDestinationThread: vi.fn(),
  bindArtifact: vi.fn(),
  unbindArtifact: vi.fn(),
}));
vi.mock('@/pages/ChatAgent/utils/api/artifacts', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/pages/ChatAgent/utils/api/artifacts')>()),
  ...api,
}));

const drive: ArtifactTarget = { kind: 'drive', path: 'e1' };
const record = { artifact_id: 'art-1', workspace_id: 'home', kind: 'drive', path: 'e1' } as unknown as Artifact;
const destinations = {
  default: { rule: 'new', thread: null, workspace_id: 'home' }, bound: null, beside: null, creator: null, worked: null,
  home_workspace_id: 'home',
} as unknown as ArtifactDestinations;
const picked: DestinationThread = {
  thread_id: 'th-picked', title: 'Q3 notes', workspace_id: 'ws-2', workspace_name: 'Research', home: false, updated_at: null,
};

/** The layer on a Drive file unless `target` says another, with a draft kept from an earlier visit that picked `to` (read each render). */
function layer(to: CommentTarget | null | (() => CommentTarget | null), onTo = vi.fn(), target = drive) {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const wrapper = ({ children }: { children: React.ReactNode }) => (
    <QueryClientProvider client={qc}>
      <MemoryRouter>
        <CommentSurfaceContext value={{ enter: 'send', pickAnyChat: true }}>{children}</CommentSurfaceContext>
      </MemoryRouter>
    </QueryClientProvider>
  );
  const ui = { sends: { get: () => undefined } } as unknown as CommentUi;
  return renderHook(
    () => useLayerSending({ workspaceId: 'home', doc: target, draft: target, ui, to: typeof to === 'function' ? to() : to, onTo }),
    { wrapper },
  );
}

beforeEach(() => {
  api.findArtifact.mockResolvedValue(record);
  api.getArtifactDestinations.mockResolvedValue(destinations);
  api.findDestinationThread.mockReset();
});

describe('a draft kept with a chat picked through "Another chat…"', () => {
  it('goes there when it comes back, and its "To:" line says so', async () => {
    api.findDestinationThread.mockResolvedValue(picked);
    const { result } = layer({ threadId: 'th-picked' });

    await waitFor(() => expect(result.current.draftRoute('send')).toEqual({ kind: 'send', to: { threadId: 'th-picked' } }));
    expect(api.findDestinationThread).toHaveBeenCalledWith('art-1', 'th-picked');
    expect(result.current.destination.status).toEqual({ kind: 'ready', selected: 'thread:th-picked' });
    expect(result.current.destination.choices.find((c) => c.key === 'thread:th-picked')?.label).toBe('Q3 notes');
  });

  it('holds the send until the server has said, rather than sending it to the default meanwhile', async () => {
    api.findDestinationThread.mockImplementation(() => new Promise(() => {}));
    const { result } = layer({ threadId: 'th-picked' });

    await waitFor(() => expect(api.findDestinationThread).toHaveBeenCalled());
    expect(result.current.draftRoute('send')).toBeNull();
    expect(result.current.draftRoute('note')).toEqual({ kind: 'note' });
  });

  it('goes to the default when that chat no longer takes the comments', async () => {
    api.findDestinationThread.mockResolvedValue(null);
    const { result } = layer({ threadId: 'th-archived' });

    await waitFor(() => expect(result.current.draftRoute('send')).toEqual({ kind: 'send', to: { newThreadIn: 'home' } }));
    expect(result.current.destination.status).toEqual({ kind: 'ready', selected: 'new:home' });
  });
});

describe('a chat picked through "Another chat…"', () => {
  it('counts at once, the search having said it takes the comments', async () => {
    let to: { threadId: string } | null = null;
    const { result, rerender } = layer(() => to, vi.fn((next) => { to = next; }));
    await waitFor(() => expect(result.current.destination.search).not.toBeNull());

    result.current.destination.search!.onPick(picked);
    rerender();
    expect(to).toEqual({ threadId: 'th-picked' });
    expect(result.current.destination.status).toEqual({ kind: 'ready', selected: 'thread:th-picked' });
    expect(result.current.draftRoute('send')).toEqual({ kind: 'send', to: { threadId: 'th-picked' } });
    expect(api.findDestinationThread).not.toHaveBeenCalled();
  });
});

describe('a bot picked for one comment', () => {
  const bot = (name: string) => ({ bot_id: name, name, handle: name.toLowerCase(), avatar: null, thread_id: `th-${name}` });
  const goes = (rule: string, id: string) => ({ rule, thread: { thread_id: id, title: id, workspace_id: 'home', usable: true, home: true }, workspace_id: 'home' });

  it('can keep the file, the bot that sent it included', async () => {
    api.bindArtifact.mockResolvedValue(record);
    api.unbindArtifact.mockResolvedValue(record);
    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, default: goes('bot', 'th-Wren'), automatic: goes('bot', 'th-Wren'), bots: [bot('Scout'), bot('Wren')],
    });
    const scout = layer({ threadId: 'th-Scout' });
    await waitFor(() => expect(scout.result.current.destination.keep?.bot).toBe('Scout'));
    scout.result.current.destination.keep!.run();
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalledWith('art-1', 'th-Scout'));

    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, default: goes('bound', 'th-Scout'), automatic: goes('bot', 'th-Wren'), bots: [bot('Scout'), bot('Wren')],
    });
    const wren = layer({ threadId: 'th-Wren' }, vi.fn(), { kind: 'file', path: 'cycle.html' });
    await waitFor(() => expect(wren.result.current.destination.keep?.bot).toBe('Wren'));
    wren.result.current.destination.keep!.run();
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalledWith('art-1', 'th-Wren'));
    // A workspace file is unbound from its header.
    expect(wren.result.current.destination.release).toBeNull();
  });

  it('stays with its bot while the file is assigned to it and after', async () => {
    let land!: (artifact: Artifact) => void;
    api.bindArtifact.mockReturnValue(new Promise((resolve) => { land = resolve; }));
    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, automatic: goes('worked', 'th-work'), bots: [bot('Scout')],
    });
    let to: { threadId: string } | null = { threadId: 'th-Scout' };
    const { result, rerender } = layer(() => to, vi.fn((next) => { to = next; }));
    await waitFor(() => expect(result.current.destination.keep?.bot).toBe('Scout'));
    // The read after the bind never answers: the bind alone moves the default.
    api.getArtifactDestinations.mockReturnValue(new Promise(() => {}));
    result.current.destination.keep!.run();
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalled());
    const toScout = { kind: 'send', to: { threadId: 'th-Scout' } };
    expect(result.current.draftRoute('send')).toEqual(toScout);

    land(record);
    await waitFor(() => expect(result.current.destination.choices.find((c) => c.isDefault)?.bot?.name).toBe('Scout'));
    rerender();
    expect(result.current.draftRoute('send')).toEqual(toScout);
  });

  it('leaves the bot with the rest of the file when that is unassigned, unless it was picked to go elsewhere', async () => {
    api.unbindArtifact.mockResolvedValue(record);
    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, default: goes('bound', 'th-Scout'), bound: goes('bound', 'th-Scout').thread, automatic: goes('worked', 'th-work'), bots: [bot('Scout'), bot('Wren')],
    });
    for (const [pick, left] of [['th-Scout', true], ['th-Wren', false]] as const) {
      const onTo = vi.fn();
      const { result } = layer({ threadId: pick }, onTo);
      await waitFor(() => expect(result.current.destination.release?.bot).toBe('Scout'));
      result.current.destination.release!.run();
      if (left) expect(onTo).toHaveBeenCalledWith(null);
      else expect(onTo).not.toHaveBeenCalled();
    }
  });

  it('picked away and back while the file was being assigned, goes where it was last picked', async () => {
    let land!: (artifact: Artifact) => void;
    api.bindArtifact.mockReturnValue(new Promise((resolve) => { land = resolve; }));
    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, default: goes('bot', 'th-Wren'), automatic: goes('bot', 'th-Wren'), bots: [bot('Scout'), bot('Wren')],
    });
    let to: CommentTarget | null = { threadId: 'th-Scout' };
    const { result, rerender } = layer(() => to, vi.fn((next) => { to = next; }));
    await waitFor(() => expect(result.current.destination.keep?.bot).toBe('Scout'));
    api.getArtifactDestinations.mockReturnValue(new Promise(() => {}));
    result.current.destination.keep!.run();
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalled());
    const pick = (name: string) => {
      result.current.destination.onPick(result.current.destination.choices.find((c) => c.bot?.name === name)!);
      rerender();
    };
    pick('Wren');
    pick('Scout');
    land(record);
    await waitFor(() => expect(result.current.destination.choices.find((c) => c.isDefault)?.bot?.name).toBe('Scout'));
    expect(to).toEqual({ threadId: 'th-Scout' });
  });

  it('keeps a new thread picked while that was the default, though the file is assigned after', async () => {
    api.bindArtifact.mockResolvedValue(record);
    const answer = { ...destinations, home_workspace_id: 'elsewhere', automatic: goes('new', 'none'), bots: [bot('Scout')] };
    api.getArtifactDestinations.mockResolvedValue(answer);
    let to: CommentTarget | null = null;
    const { result, rerender } = layer(() => to, vi.fn((next) => { to = next; }));
    await waitFor(() => expect(result.current.destination.choices.find((c) => c.isDefault)?.key).toBe('new:home'));
    result.current.destination.onPick(result.current.destination.choices.find((c) => c.isDefault)!);
    api.getArtifactDestinations.mockResolvedValue({ ...answer, default: goes('bound', 'th-Scout'), bound: goes('bound', 'th-Scout').thread });
    const assigned = layer(() => to);
    await waitFor(() => expect(assigned.result.current.destination.choices.find((c) => c.isDefault)?.bot?.name).toBe('Scout'));
    rerender();
    expect(assigned.result.current.draftRoute('send')).toEqual({ kind: 'send', to: { newThreadIn: 'home' } });
    expect(assigned.result.current.destination.status).toEqual({ kind: 'ready', selected: 'new:home' });
  });

  it('keeps another picked while the file was being assigned', async () => {
    let land!: (artifact: Artifact) => void;
    api.bindArtifact.mockReturnValue(new Promise((resolve) => { land = resolve; }));
    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, automatic: goes('worked', 'th-work'), bots: [bot('Scout'), bot('Wren')],
    });
    let to: { threadId: string } | null = { threadId: 'th-Scout' };
    const { result, rerender } = layer(() => to, vi.fn((next) => { to = next; }));
    await waitFor(() => expect(result.current.destination.keep?.bot).toBe('Scout'));
    // As above, the bind alone moves the default.
    api.getArtifactDestinations.mockReturnValue(new Promise(() => {}));
    result.current.destination.keep!.run();
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalled());
    to = { threadId: 'th-Wren' };
    rerender();

    land(record);
    await waitFor(() => expect(result.current.destination.choices.find((c) => c.isDefault)?.bot?.name).toBe('Scout'));
    expect(to).toEqual({ threadId: 'th-Wren' });
  });

  it.each(['the menu', 'the search'])('keeps the bot that was the default when picked in %s while the file was being assigned', async (where) => {
    let land!: (artifact: Artifact) => void;
    api.bindArtifact.mockReturnValue(new Promise((resolve) => { land = resolve; }));
    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, default: goes('bot', 'th-Wren'), automatic: goes('bot', 'th-Wren'), bots: [bot('Scout'), bot('Wren')],
    });
    let to: { threadId: string } | null = { threadId: 'th-Scout' };
    const { result, rerender } = layer(() => to, vi.fn((next) => { to = next; }));
    await waitFor(() => expect(result.current.destination.keep?.bot).toBe('Scout'));
    api.getArtifactDestinations.mockReturnValue(new Promise(() => {}));
    result.current.destination.keep!.run();
    await waitFor(() => expect(api.bindArtifact).toHaveBeenCalled());
    const { choices, onPick, search } = result.current.destination;
    if (where === 'the menu') onPick(choices.find((c) => c.bot?.name === 'Wren')!);
    else search!.onPickBot(search!.bots.find((b) => b.name === 'Wren')!);
    rerender();

    land(record);
    await waitFor(() => expect(result.current.destination.choices.find((c) => c.isDefault)?.bot?.name).toBe('Scout'));
    rerender();
    expect(result.current.draftRoute('send')).toEqual({ kind: 'send', to: { threadId: 'th-Wren' } });
  });

  it('can be let go from the menu itself on a Drive file, whose header has no control for it', async () => {
    api.unbindArtifact.mockResolvedValue(record);
    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, default: goes('bound', 'th-Scout'), bound: goes('bound', 'th-Scout').thread, automatic: goes('worked', 'th-work'), bots: [bot('Scout')],
    });
    const { result } = layer(null);
    await waitFor(() => expect(result.current.destination.release?.bot).toBe('Scout'));
    result.current.destination.release!.run();
    await waitFor(() => expect(api.unbindArtifact).toHaveBeenCalledWith('art-1'));
  });

  it('can be let go though the chat it was bound to is archived, and no bot is named for it', async () => {
    api.getArtifactDestinations.mockResolvedValue({
      ...destinations, default: goes('bot', 'th-Scout'), automatic: goes('bot', 'th-Scout'), bots: [bot('Scout')],
      bound: { ...goes('bound', 'th-old').thread, usable: false },
    });
    const { result } = layer(null);
    await waitFor(() => expect(result.current.destination.release).toMatchObject({ bot: null }));
  });
});
