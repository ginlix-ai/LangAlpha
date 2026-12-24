import type { StudyEdit } from './PaneHeading';
import { useCallback, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { replaceEqualDeep, skipToken, useQuery, useQueryClient } from '@tanstack/react-query';
import { useLocation, useNavigationType, useSearchParams } from 'react-router';
import { useEditSearchParams } from '@/hooks/useEditSearchParams';
import { storageUser, subscribeStorageUser, userLocalStorage, useStorageUser } from '@/lib/userStorage';
import type { BarFeed } from '@/pages/MarketView/hooks/useQuoteSourceLines';
import { chartHistory } from './queryKeys';
import { openingWindows, panelIntervals, validateMarketLayout, type Layout, type PriceStyle } from './model.mjs';
import { layoutHistory, listLayouts, removeLayout, saveLayout, staleLayout, type Entry } from './library';
import { builtinLayout, changeBenchmark, examples, layoutKey } from './builtins';

const importsKey = 'market-chart:layouts';
type BrowserLayout = { id: string; layout: Layout; ordinal: number; index: number };

function readImports() {
  const raw = userLocalStorage.getItem(importsKey);
  const items: BrowserLayout[] = [];
  try {
    const stored = JSON.parse(raw ?? '[]');
    if (Array.isArray(stored)) stored.slice(0, 20).forEach((item, index) => {
      try {
        const saved = Number.isSafeInteger(item?.localOrdinal) && item.localOrdinal >= 0;
        const layout = validateMarketLayout(saved ? item.layout : item);
        const previous = items.findLast(row => row.layout.name === layout.name);
        const ordinal = saved ? item.localOrdinal : (previous?.ordinal ?? -1) + 1;
        items.push({ id: `local:${ordinal}:${layout.name}`, layout, ordinal, index });
      } catch { /* Preserve unrecognized records on disk. */ }
    });
  } catch { /* Storage can be unavailable. */ }
  return { raw, items };
}

function importedLayout(items: BrowserLayout[], key: string | null) {
  const exact = items.find(item => item.id === key);
  if (exact) return exact.layout;
  const aliases = items.filter(({ layout }) => {
    const slug = layoutKey(layout);
    return key === slug || key === 'local-' + slug;
  });
  return aliases.length === 1 ? aliases[0].layout : undefined;
}

export function useLayoutHistory(user: string | null, entry?: Entry) {
  return useQuery({
    queryKey: chartHistory.revisions(user, entry?.id, entry?.revision),
    queryFn: entry && entry.revision > 1 ? ({ signal }) => layoutHistory(entry.id, signal) : skipToken,
    retry: false,
  });
}

export function useMarketLayouts(symbol: string) {
  const [params] = useSearchParams();
  const edit = useEditSearchParams();
  const navigation = useNavigationType();
  const locationKey = useLocation().key;
  const select = useCallback((id?: string) => {
    edit(p => {
      if (id) p.set('layout', id);
      else p.delete('layout');
    }, { replace: true });
  }, [edit]);
  return useLayoutLibrary(params.get('layout'), select, navigation === 'REPLACE' ? null : locationKey, symbol);
}

export function useLayoutLibrary(key: string | null, onSelect: (id?: string) => void, opened: string | object | null, symbol: string) {
  const user = useStorageUser();
  const [barFeeds, setBarFeeds] = useState<BarFeed[]>();
  const client = useQueryClient();
  const cacheKey = chartHistory.layouts(user);
  const library = useQuery({
    queryKey: cacheKey, queryFn: ({ signal }) => listLayouts(signal), staleTime: 0, retry: false,
  });
  const [local, setLocal] = useState(() => ({ user, ...readImports() }));
  if (local.user !== user) setLocal({ user, ...readImports() });
  // A newer client may have saved an unsupported study. Keep every revision
  // for conflict checks, but only offer layouts this client can open.
  const entries = useMemo(() => (library.data ?? []).filter(row => {
    try { validateMarketLayout(row.layout); return true; } catch { return false; }
  }), [library.data]);
  const entry = entries.find(row => row.id === key || (key && row.preview_ids?.includes(key)));
  const builtin = entry ? undefined : builtinLayout(key);
  const original = builtin ?? entry?.layout ?? importedLayout(local.items, key);
  // React Query can replace every object when the list order changes.
  const owner = JSON.stringify([user, key]);
  const version = entry?.revision === 0 ? entry.updated_at : entry?.revision;
  const [draft, setDraft] = useState<{
    owner: string; version: typeof version; layout: Layout;
  } | null>(null);
  const current = draft?.owner === owner ? draft : null;
  // A sibling preview may have been accepted. Keep this one available to
  // copy or discard, but never apply it to a newer saved revision.
  const staleTarget = !!entry?.target_id &&
    library.data?.find(row => row.id === entry.target_id)?.revision !== entry.base_revision;
  const conflict = staleTarget || (!!current && current.version !== version);
  const layout = current?.layout ?? original;
  const edit = useCallback((apply: (layout: Layout) => Layout) => {
    if (!original) return;
    setDraft(prev => {
      const base = prev?.owner === owner ? prev : { owner, version, layout: original };
      // Undoing a pin clears the draft only when all other edits are undone too.
      const next = replaceEqualDeep(original, apply(base.layout));
      return next === original ? null : { ...base, layout: next };
    });
  }, [original, owner, version]);
  const changeStyle = useCallback((index: number, style: PriceStyle) => edit(layout => ({
    ...layout, panes: layout.panes.map((pane, i) =>
      i === index && (pane.study === 'price' || pane.study === 'breakout') ? { ...pane, ...style } : pane),
  })), [edit]);
  // Built-ins use one benchmark throughout, including the pinned price
  // chart in Trend vs market. User-authored panes can be independent.
  const sharedBenchmark = !!builtin;
  const changeStudy = useCallback((index: number, change: StudyEdit) => edit(layout => {
    if ('openingMinutes' in change) return { ...layout, ...change };
    const previous = layout.panes[index].benchmark;
    if ('benchmark' in change && sharedBenchmark && previous) return changeBenchmark(layout, previous, change.benchmark);
    const panes = layout.panes.map((pane, i) => {
      if ('period' in change) {
        return i === index && pane.period != null ? { ...pane, period: change.period } : pane;
      }
      return i === index && pane.benchmark ? { ...pane, benchmark: change.benchmark } : pane;
    });
    return { ...layout, panes };
  }), [edit, sharedBenchmark]);
  const changePaneTimeframe = useCallback((index: number, timeframe?: Layout['timeframe']) => edit(layout => {
    const panes = layout.panes.map((pane, i) => {
      if (i !== index) return pane;
      const next = { ...pane };
      if (timeframe) next.timeframe = timeframe;
      else delete next.timeframe;
      return next;
    });
    return { ...layout, panes };
  }), [edit]);
  const changeTimeframe = useCallback((timeframe: NonNullable<Layout['timeframe']>) => edit(layout => {
    if (!panelIntervals(layout.panels).includes(timeframe)) return layout;
    const next: Layout = { ...layout, timeframe };
    if (layout.panels?.includes('opening-range')) {
      const windows = openingWindows(timeframe);
      if (!windows.includes(layout.openingMinutes ?? 15)) next.openingMinutes = windows[0];
    }
    if (!original?.timeframe && timeframe === '1day') delete next.timeframe;
    return next;
  }), [edit, original]);
  const resetStyle = useCallback(() => setDraft(null), []);
  // A pending write may update the library, but must not undo a later
  // selection, route change or tab close.
  const generation = useRef(0);
  useLayoutEffect(() => () => { generation.current++; }, [owner, symbol, opened]);
  const select = useCallback((id?: string) => {
    generation.current++;
    setDraft(null);
    onSelect(id);
  }, [onSelect]);
  const refresh = library.refetch;
  // Chat publishes outside this tab. A link can point to a preview the
  // agent just revised in place, even when the address did not change.
  useLayoutEffect(() => {
    if (opened && key && !builtinLayout(key)) {
      // Refetch supersedes a cached result. An in-flight first load has no
      // result yet, so cancel it explicitly when another link arrives.
      const queryKey = chartHistory.layouts(user);
      if (!client.getQueryData(queryKey) && client.isFetching({ queryKey })) {
        void client.cancelQueries({ queryKey });
      }
      void refresh();
    }
  }, [client, user, opened, key, refresh]);
  const [write, setWrite] = useState<{ user: typeof user }>();
  const saving = !!write && write.user === user;
  const update = useCallback(async (input: Layout | (() => Promise<Layout>), current?: Entry) => {
    // Back or a symbol change during File.text() supersedes auto-selection too.
    const started = generation.current;
    const submitted = typeof input === 'function' ? null : draft;
    let item: Layout;
    let switched = false;
    if (typeof input === 'function') {
      // File reads outlive the tab. An account switch, even away and back,
      // must cancel the write independently of navigation.
      const unsubscribe = subscribeStorageUser(() => { switched = true; });
      try { item = await input(); }
      finally { unsubscribe(); }
    } else item = input;
    if (switched || storageUser() !== user) {
      throw new DOMException('Account changed', 'AbortError');
    }
    // A copy has no target. Give it a distinct, valid name even when the
    // source already uses all 38 characters and the library has other copies.
    if (!current) {
      const used = new Set(library.data?.filter(row => row.revision > 0 && typeof row.layout?.name === 'string')
        .map(row => row.layout.name.toLowerCase()));
      let n = 1;
      const original = Array.from(item.name);
      while (used.has(item.name.toLowerCase())) {
        const suffix = ' (' + (++n) + ')';
        item = { ...item, name: original.slice(0, 38 - suffix.length).join('').trimEnd() + suffix };
      }
    }
    const pending = { user };
    setWrite(pending);
    let row: Entry;
    try {
      row = await saveLayout(item, current);
    } catch (error) {
      if (storageUser() === user && staleLayout(error)) void refresh();
      throw error;
    } finally {
      setWrite(active => active === pending ? undefined : active);
    }
    if (storageUser() !== user) return;
    client.setQueryData<Entry[]>(chartHistory.layouts(user), prev =>
      [row, ...(prev ?? []).filter(r => r.id !== current?.id && r.id !== row.id)]);
    // Changing ticker keeps the same layout. Retire just the submitted
    // style even when navigation superseded the automatic selection.
    setDraft(prev => prev === submitted ? null : prev);
    if (started === generation.current) {
      generation.current++;
      onSelect(row.id);
    }
    void refresh();
  }, [client, user, onSelect, refresh, library.data, draft]);
  const remove = useCallback(async (item: Entry) => {
    const started = generation.current;
    try {
      await removeLayout(item);
    } catch (error) {
      if (storageUser() === user && staleLayout(error)) void refresh();
      throw error;
    }
    if (storageUser() !== user) return;
    client.setQueryData<Entry[]>(chartHistory.layouts(user), prev =>
      prev?.filter(r => r.id !== item.id && r.target_id !== item.id));
    if (started === generation.current) select(item.target_id ?? undefined);
    void refresh();
  }, [client, user, select, refresh]);
  const forgetLocal = useCallback((item: Layout) => {
    const row = local.items.find(r => r.layout === item);
    if (!row || !local.raw) return false;
    if (userLocalStorage.getItem(importsKey) !== local.raw) {
      setLocal({ user, ...readImports() });
      return false;
    }
    // Keep links to same-name imports stable when an earlier copy disappears.
    const stored = JSON.parse(local.raw);
    let ordinal = row.ordinal;
    for (let i = row.index + 1; i < stored.length; i++) {
      const sibling = stored[i];
      if (sibling?.layout?.name === item.name && Number.isSafeInteger(sibling.localOrdinal)) {
        ordinal = sibling.localOrdinal;
      } else if (sibling?.name === item.name) {
        try {
          validateMarketLayout(sibling);
          stored[i] = { localOrdinal: ++ordinal, layout: sibling };
        } catch { /* Preserve unrecognized records on disk. */ }
      }
    }
    stored.splice(row.index, 1);
    if (!userLocalStorage.setItem(importsKey, JSON.stringify(stored))) return false;
    setLocal({ user, ...readImports() });
    select();
    return true;
  }, [local, user, select]);

  return useMemo(() => ({
    barFeeds, setBarFeeds, user, keyId: key, saving, conflict, original, changeStyle, changeStudy, sharedBenchmark, changePaneTimeframe, changeTimeframe, resetStyle, layout, entry, builtin, examples, local: local.items, entries,
    loading: library.isFetching, failed: library.isError, select, update, remove, refresh, forgetLocal,
  }), [barFeeds, user, key, saving, conflict, original, changeStyle, changeStudy, sharedBenchmark, changePaneTimeframe, changeTimeframe, resetStyle, layout, entry, builtin, local, entries, library.isFetching, library.isError, select, update, remove, refresh, forgetLocal]);
}
export type Library = ReturnType<typeof useMarketLayouts>;
