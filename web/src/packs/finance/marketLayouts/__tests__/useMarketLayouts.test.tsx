import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { act, renderHook, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { expect, it, vi } from 'vitest';
import { avoidSelfComparison } from '../builtins';
import { LayoutPicker } from '../LayoutPicker';
import * as storage from '@/lib/userStorage';
import { userLocalStorage } from '@/lib/userStorage';
import { GuardedLink } from '@/components/GuardedLink';
import { layoutHistory, listLayouts, saveLayout, type Entry } from '../library';
import { useLayoutHistory, useLayoutLibrary, useMarketLayouts } from '../useMarketLayouts';

vi.mock('../library', async importOriginal => ({
  ...await importOriginal<typeof import('../library')>(), layoutHistory: vi.fn(), listLayouts: vi.fn(), saveLayout: vi.fn(), removeLayout: vi.fn(),
}));

function OpenMarket() {
  const { layout } = useMarketLayouts('NVDA');
  return <><GuardedLink to="/market?layout=preview">Open preview</GuardedLink><output>{layout?.name}</output></>;
}

it('refreshes an already-open MarketView on a chat link, including an in-place preview revision', async () => {
  const client = new QueryClient();
  const list = vi.mocked(listLayouts);
  const entry = (name: string): Entry => ({
    id: 'preview', updated_at: name, revision: 0,
    layout: { name, arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }] },
  });
  list.mockResolvedValue([]);
  const view = render(<QueryClientProvider client={client}>
    <MemoryRouter initialEntries={['/market']}><OpenMarket /></MemoryRouter>
  </QueryClientProvider>);
  await waitFor(() => expect(client.isFetching()).toBe(0));
  let release!: (rows: Entry[]) => void;
  const held = new Promise<Entry[]>(resolve => { release = resolve; });
  list.mockReturnValueOnce(held);
  fireEvent.click(screen.getByText('Open preview'));
  await waitFor(() => expect(client.isFetching()).toBe(1));
  list.mockResolvedValue([entry('Revised proposal')]);
  fireEvent.click(screen.getByText('Open preview'));
  await act(async () => { release([entry('Initial proposal')]); });
  expect(await screen.findByText('Revised proposal')).toBeVisible();
  view.unmount();
  client.clear();
});

it('preserves local changes when another tab accepts the open preview', async () => {
  const client = new QueryClient();
  const entry: Entry = {
    id: 'preview', updated_at: 'a', revision: 0,
    layout: { name: 'Prices', arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }] },
  };
  const list = vi.mocked(listLayouts).mockResolvedValue([entry]);
  const { result, unmount } = renderHook(() => useLayoutLibrary('preview', () => {}, null, 'NVDA'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await waitFor(() => expect(result.current.layout?.name).toBe('Prices'));
  act(() => result.current.changeStyle(0, { candle: 'ohlc' }));
  list.mockResolvedValue([{ ...entry, id: 'saved', preview_ids: ['preview'], revision: 1 }]);
  await act(async () => { await result.current.refresh(); });
  await waitFor(() => expect(result.current.conflict).toBe(true));
  expect(result.current.layout?.panes[0].candle).toBe('ohlc');
  unmount();
  client.clear();
});

it.each([404, 409])('preserves edits and refreshes stale revisions on %i', async status => {
  const client = new QueryClient();
  const entry: Entry = {
    id: 'saved', updated_at: 'a', revision: 1,
    layout: { name: 'Prices', arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }] },
  };
  const list = vi.mocked(listLayouts).mockResolvedValue([entry]);
  const { result, unmount } = renderHook(() => useLayoutLibrary('saved', () => {}, null, 'NVDA'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await waitFor(() => expect(result.current.layout?.name).toBe('Prices'));
  act(() => result.current.changeStyle(0, { candle: 'ohlc' }));
  list.mockResolvedValue([{ ...entry, id: 'other' }, structuredClone(entry)]);
  await act(async () => { await result.current.refresh(); });
  expect(result.current.layout?.panes[0].candle).toBe('ohlc');
  expect(result.current.conflict).toBe(false);
  let refresh!: (entries: Entry[]) => void;
  list.mockReturnValueOnce(new Promise(resolve => { refresh = resolve; }));
  vi.mocked(saveLayout).mockRejectedValueOnce({ status });
  await act(async () => {
    await expect(result.current.update(result.current.layout!, entry)).rejects.toMatchObject({ status });
  });
  expect(result.current.saving).toBe(false);
  expect(client.isFetching()).toBe(1);
  await act(async () => { refresh([{ ...entry, revision: 2 }]); });
  await waitFor(() => expect(result.current.conflict).toBe(true));
  expect(result.current.layout?.panes[0].candle).toBe('ohlc');
  act(() => result.current.resetStyle());
  expect(result.current.layout?.panes[0].candle).toBeUndefined();
  unmount();
  client.clear();
});

it.each(['save', 'remove'])('does not undo a later selection when %s completes', async action => {
  const client = new QueryClient();
  const select = vi.fn();
  const entry: Entry = {
    id: 'saved', updated_at: 'a', revision: 1,
    layout: { name: 'Prices', arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }] },
  };
  const list = vi.mocked(listLayouts).mockResolvedValue([entry]);
  const { result, unmount } = renderHook(() => useLayoutLibrary('saved', select, null, 'NVDA'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await waitFor(() => expect(result.current.entry).toEqual(entry));
  const saved = { ...entry, revision: 2 };
  const rows = action === 'save' ? [saved] : [];
  list.mockResolvedValue(rows);
  if (action === 'save') vi.mocked(saveLayout).mockResolvedValueOnce(saved);
  await act(async () => {
    const pending = action === 'save' ? result.current.update(entry.layout, entry) : result.current.remove(entry);
    result.current.select('other');
    await pending;
  });
  await waitFor(() => expect(result.current.entries).toEqual(rows));
  expect(select.mock.calls).toEqual([['other']]);
  unmount();
  client.clear();
});

it.each(['ticker change', 'link reopen', 'Back during file read'])('keeps a pending copy in the library without selecting it after a %s', async change => {
  const client = new QueryClient();
  const select = vi.fn();
  const list = vi.mocked(listLayouts).mockResolvedValue([]);
  const { result, rerender, unmount } = renderHook(
    ({ symbol, opened }) => useLayoutLibrary('pattern-explorer', select, opened, symbol), {
      initialProps: { symbol: 'NVDA', opened: 'first' },
      wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
    });
  await waitFor(() => expect(result.current.loading).toBe(false));
  const saved = { id: 'copy', updated_at: 'b', revision: 1, layout: result.current.layout! };
  let release!: (entry: Entry) => void;
  const delayed = new Promise<Entry>(resolve => { release = resolve; });
  const importing = change === 'Back during file read';
  vi.mocked(saveLayout).mockReturnValueOnce(importing ? Promise.resolve(saved) : delayed);
  let pending!: Promise<void>;
  act(() => { pending = result.current.update(importing ? async () => (await delayed).layout : saved.layout); });
  rerender(change === 'ticker change' ? { symbol: 'AMD', opened: 'first' } : { symbol: 'NVDA', opened: 'second' });
  list.mockResolvedValue([saved]);
  await act(async () => { release(saved); await pending; });
  await waitFor(() => expect(result.current.entries).toEqual([saved]));
  expect(select).not.toHaveBeenCalled();
  unmount();
  client.clear();
});

it('removes only the selected browser row, preserving hidden records and handling refused writes', async () => {
  const client = new QueryClient();
  const select = vi.fn();
  const names = ['A-B', 'A B', ...Array.from({ length: 20 }, (_, i) => 'Test ' + i)];
  const items: unknown[] = names.map(name => ({
    name, arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }],
  }));
  items.splice(1, 0, { unsupported: true });
  let raw = JSON.stringify(items);
  const read = vi.spyOn(userLocalStorage, 'getItem').mockImplementation(k => k === 'market-chart:layouts' ? raw : null);
  const write = vi.spyOn(userLocalStorage, 'setItem').mockReturnValueOnce(false)
    .mockImplementation((_, value) => { raw = value; return true; });
  vi.mocked(listLayouts).mockResolvedValue([]);
  const { result, rerender, unmount } = renderHook(key => useLayoutLibrary(key, select, null, 'AMD'), {
    initialProps: 'local-a-b',
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.loading).toBe(false));
    expect(result.current.layout).toBeUndefined();
    rerender(result.current.local[1].id);
    const item = result.current.layout!;
    expect(item.name).toBe('A B');
    expect(result.current.forgetLocal(item)).toBe(false);
    expect(select).not.toHaveBeenCalled();
    expect(result.current.layout).toBe(item);
    act(() => { expect(result.current.forgetLocal(item)).toBe(true); });
    items.splice(2, 1);
    expect(JSON.parse(raw)).toEqual(items);
    rerender('local-a-b');
    expect(result.current.layout?.name).toBe('A-B');
  } finally {
    unmount();
    client.clear();
    read.mockRestore();
    write.mockRestore();
  }
});

it('refreshes stale storage and preserves duplicate browser links across deletions', async () => {
  const client = new QueryClient();
  const items = [50, 100, 150].map(sessions => ({
    name: 'Prices', arrangement: 'grid', sessions, panes: [{ study: 'price', symbol: '$symbol' }],
  }));
  let raw = JSON.stringify(items);
  const read = vi.spyOn(userLocalStorage, 'getItem').mockImplementation(k => k === 'market-chart:layouts' ? raw : null);
  const write = vi.spyOn(userLocalStorage, 'setItem').mockImplementation((_, value) => { raw = value; return true; });
  vi.mocked(listLayouts).mockResolvedValue([]);
  const { result, rerender, unmount } = renderHook(key => useLayoutLibrary(key, vi.fn(), null, 'AMD'), {
    initialProps: 'local:1:Prices',
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.loading).toBe(false));
    const [first, second, third] = result.current.local;
    raw = JSON.stringify([...items, { ...items[0], name: 'Other' }]);
    act(() => { expect(result.current.forgetLocal(first.layout)).toBe(false); });
    expect(write).not.toHaveBeenCalled();
    expect(result.current.local).toHaveLength(4);
    act(() => { expect(result.current.forgetLocal(result.current.local[0].layout)).toBe(true); });
    expect(result.current.layout?.sessions).toBe(100);
    rerender(first.id);
    expect(result.current.layout).toBeUndefined();
    rerender(third.id);
    expect(result.current.layout?.sessions).toBe(150);
    act(() => { expect(result.current.forgetLocal(result.current.local[0].layout)).toBe(true); });
    rerender(second.id);
    expect(result.current.layout).toBeUndefined();
    rerender(third.id);
    expect(result.current.layout?.sessions).toBe(150);
  } finally {
    unmount();
    client.clear();
    read.mockRestore();
    write.mockRestore();
  }
});

it('checks a preview against its target revision even when this client cannot display the target', async () => {
  const client = new QueryClient();
  const preview: Entry = {
    id: 'preview', updated_at: 'a', revision: 0, target_id: 'saved', base_revision: 2,
    layout: { name: 'Prices', arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }] },
  };
  const saved = { id: 'saved', revision: 2, updated_at: 'b', layout: { ...preview.layout, future: true } };
  const list = vi.mocked(listLayouts).mockResolvedValue([preview, saved]);
  const { result, unmount } = renderHook(() => useLayoutLibrary('preview', () => {}, null, 'NVDA'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await waitFor(() => expect(result.current.entries).toEqual([preview]));
  expect(result.current.conflict).toBe(false);
  list.mockResolvedValue([preview, { ...saved, revision: 3 }]);
  await act(async () => { await result.current.refresh(); });
  await waitFor(() => expect(result.current.conflict).toBe(true));
  unmount();
  client.clear();
});

it('drops the editor and rejects pending imports when the account changes', async () => {
  const client = new QueryClient();
  let user = 'alice';
  const owner = vi.spyOn(storage, 'useStorageUser').mockImplementation(() => user);
  const current = vi.spyOn(storage, 'storageUser').mockImplementation(() => user);
  vi.mocked(listLayouts).mockResolvedValue([]);
  vi.mocked(saveLayout).mockClear();
  const { result, rerender, unmount } = renderHook(() => useLayoutLibrary('pattern-explorer', vi.fn(), null, 'AMD'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  const picker = render(<LayoutPicker library={result.current} />, {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    fireEvent.click(picker.container.querySelector('.layout-switch')!);
    fireEvent.click(await screen.findByText(/· Pattern explorer/));
    const input = document.querySelector('.layout-editor input')!;
    fireEvent.change(input, { target: { value: 'Private changes' } });
    rerender();
    picker.rerender(<LayoutPicker library={result.current} />);
    expect(screen.getByDisplayValue('Private changes')).toBeVisible();

    const file = result.current.layout!;
    const pending = result.current.update(async () => file);
    user = 'bob';
    rerender();
    picker.rerender(<LayoutPicker library={result.current} />);
    await expect(pending).rejects.toMatchObject({ name: 'AbortError' });
    expect(document.querySelector('.layout-editor')).toBeNull();
    expect(saveLayout).not.toHaveBeenCalled();
  } finally {
    picker.unmount();
    unmount();
    client.clear();
    owner.mockRestore();
    current.mockRestore();
  }
});

it('finishes an import after its tab closes without reopening it', async () => {
  const client = new QueryClient();
  const select = vi.fn();
  vi.mocked(listLayouts).mockResolvedValue([]);
  const { result, unmount } = renderHook(() => useLayoutLibrary('pattern-explorer', select, null, 'AMD'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  const layout = result.current.layout!;
  const save = vi.mocked(saveLayout).mockClear().mockResolvedValueOnce({ id: 'new', updated_at: 'a', revision: 1, layout });
  const pending = result.current.update(async () => layout);
  unmount();
  await pending;
  expect(save).toHaveBeenCalledWith(layout, undefined);
  expect(select).not.toHaveBeenCalled();
  client.clear();
});

it.each([false, true])('clears only the saved style across a ticker change (new edit: %s)', async newer => {
  const client = new QueryClient();
  const select = vi.fn();
  const entry: Entry = { id: 'saved', updated_at: 'a', revision: 1,
    layout: { name: 'Prices', arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }] } };
  const list = vi.mocked(listLayouts).mockResolvedValue([entry]);
  const { result, rerender, unmount } = renderHook(symbol => useLayoutLibrary('saved', select, null, symbol), {
    initialProps: 'AMD', wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  await waitFor(() => expect(result.current.entry).toEqual(entry));
  act(() => result.current.changeStyle(0, { candle: 'ohlc' }));
  const saved = { ...entry, layout: result.current.layout!, revision: 2 };
  let release!: (row: Entry) => void;
  vi.mocked(saveLayout).mockReturnValueOnce(new Promise(resolve => { release = resolve; }));
  let pending!: Promise<void>;
  act(() => { pending = result.current.update(saved.layout, entry); });
  rerender('NVDA');
  if (newer) act(() => result.current.changeStyle(0, { candle: 'hollow' }));
  list.mockResolvedValue([saved]);
  await act(async () => { release(saved); await pending; });
  await waitFor(() => expect(result.current.entry?.revision).toBe(2));
  expect(result.current.conflict).toBe(newer);
  expect(result.current.layout?.panes[0].candle).toBe(newer ? 'hollow' : 'ohlc');
  expect(select).not.toHaveBeenCalled();
  unmount();
  client.clear();
});

it('only loads history for revised layouts and cancels a stale editor request', async () => {
  const client = new QueryClient();
  const entry: Entry = {
    id: 'saved', updated_at: 'a', revision: 1,
    layout: { name: 'Prices', arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }] },
  };
  const read = vi.mocked(layoutHistory).mockClear().mockImplementationOnce(() => new Promise(() => {}))
    .mockResolvedValueOnce([{ revision: 2, layout: entry.layout }]);
  const { result, rerender, unmount } = renderHook((base: Entry) => useLayoutHistory('alice', base), {
    initialProps: entry,
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  expect(read).not.toHaveBeenCalled();
  rerender({ ...entry, revision: 2 });
  const signal = read.mock.calls[0][1];
  expect(signal.aborted).toBe(false);
  rerender({ ...entry, revision: 3 });
  expect(signal.aborted).toBe(true);
  await waitFor(() => expect(result.current.data?.[0].revision).toBe(2));
  unmount();
  client.clear();
});

it('clears the draft when the last pane interval edit is undone', async () => {
  const client = new QueryClient();
  vi.mocked(listLayouts).mockResolvedValue([{
    id: 'saved', revision: 1, updated_at: 'a',
    layout: { name: 'Prices', arrangement: 'grid', sessions: 100, panes: [{ study: 'price', symbol: '$symbol' }] },
  }]);
  const { result, unmount } = renderHook(() => useLayoutLibrary('saved', () => {}, null, 'NVDA'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    await waitFor(() => expect(result.current.layout?.name).toBe('Prices'));
    act(() => result.current.changePaneTimeframe(0, '5min'));
    expect(result.current.layout).not.toBe(result.current.original);
    act(() => result.current.changePaneTimeframe(0));
    expect(result.current.layout).toBe(result.current.original);
    act(() => result.current.changeTimeframe('15min'));
    act(() => result.current.changePaneTimeframe(0, '5min'));
    act(() => result.current.changePaneTimeframe(0));
    expect(result.current.layout?.timeframe).toBe('15min');
    act(() => result.current.changeTimeframe('1day'));
    expect(result.current.layout).toBe(result.current.original);
  } finally { unmount(); client.clear(); }
});

it('links built-in comparisons and their price chart, but keeps personal benchmarks independent', async () => {
  const client = new QueryClient();
  vi.mocked(listLayouts).mockResolvedValue([{
    id: 'saved', revision: 1, updated_at: 'a',
    layout: { name: 'Comparisons', arrangement: 'stack', sessions: 63, panes: [
      { study: 'index', symbol: '$symbol', benchmark: 'SPY' },
      { study: 'strength', symbol: '$symbol', benchmark: 'SPY', period: 10 },
    ] },
  }]);
  const { result, rerender, unmount } = renderHook((id: string) => useLayoutLibrary(id, () => {}, null, 'NVDA'), {
    initialProps: 'peer-divergence',
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  const panes = () => result.current.layout!.panes;
  try {
    act(() => result.current.changeStudy(1, { benchmark: 'AMD' }));
    expect(panes().map(p => p.benchmark)).toEqual(['AMD', 'AMD', 'AMD']);
    act(() => result.current.changeStudy(2, { benchmark: 'MSFT' }));
    expect(result.current.layout).toBe(result.current.original);
    rerender('trend-vs-market');
    act(() => result.current.changeStudy(2, { benchmark: 'QQQ' }));
    expect(panes().map(p => p.benchmark ?? p.symbol)).toEqual(['$symbol', 'QQQ', 'QQQ', 'QQQ']);
    rerender('saved');
    await waitFor(() => expect(result.current.entry?.id).toBe('saved'));
    act(() => result.current.changeStudy(0, { benchmark: 'AMD' }));
    expect(panes().map(p => p.benchmark)).toEqual(['AMD', 'SPY']);
  } finally { unmount(); client.clear(); }
});

it('keeps the opening window on whole bars when changing the layout interval', () => {
  const client = new QueryClient();
  const { result, unmount } = renderHook(() => useLayoutLibrary('opening-range', () => {}, null, 'NVDA'), {
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    act(() => result.current.changeTimeframe('30min'));
    expect(result.current.layout).toMatchObject({ timeframe: '30min', openingMinutes: 30 });
    act(() => result.current.changeTimeframe('1hour'));
    expect(result.current.layout?.timeframe).toBe('30min');
    act(() => result.current.changeTimeframe('1min'));
    expect(result.current.layout).toMatchObject({ timeframe: '1min', openingMinutes: 30 });
  } finally { unmount(); client.clear(); }
});

it('edits the chosen peer even while a ticker collision temporarily displays another benchmark', () => {
  const client = new QueryClient();
  const { result, rerender, unmount } = renderHook((symbol: string) => useLayoutLibrary('peer-divergence', () => {}, null, symbol), {
    initialProps: 'NVDA',
    wrapper: ({ children }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>,
  });
  try {
    act(() => result.current.changeStudy(0, { benchmark: 'AMD' }));
    rerender('AMD');
    act(() => result.current.changeStudy(1, { period: 30 }));
    const draft = result.current.layout!;
    expect(draft.panes[1]).toMatchObject({ period: 30, benchmark: 'AMD' });
    expect(avoidSelfComparison(draft, 'AMD').panes.every(p => p.benchmark === 'SPY')).toBe(true);
    rerender('NVDA');
    expect(result.current.layout).toBe(draft);
    expect(draft.panes.map(p => p.benchmark)).toEqual(['AMD', 'AMD', 'AMD']);
  } finally { unmount(); client.clear(); }
});
