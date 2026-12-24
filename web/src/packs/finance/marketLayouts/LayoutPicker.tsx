import { useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Activity, ChartBar, Sunrise, Shrink, ChartNoAxesCombined, ChartSpline, Check, ChevronDown, Columns2, GalleryVerticalEnd, LayoutGrid, Lightbulb, PanelTop, Sparkles, TrendingDown, Upload } from 'lucide-react';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { apiErrorDetail, apiValidationErrors } from '@/api/errors';
import { layoutKey } from './builtins';
import { useLayoutHistory, type Library } from './useMarketLayouts';
import { staleLayout, type Entry } from './library';
import { validateMarketLayout, type Layout } from './model.mjs';
import './layouts.css';

const builtinIcons: Record<string, typeof LayoutGrid> = {
  'pattern-explorer': LayoutGrid, 'big-moves': Activity, 'three-timeframes': GalleryVerticalEnd,
  'breakout-radar': ChartNoAxesCombined, 'peer-divergence': ChartSpline, 'drawdown-replay': TrendingDown,
  'volume-map': ChartBar, 'opening-range': Sunrise, 'squeeze-replay': Shrink,
};

function reason(error: unknown, fallback: string) {
  const detail = apiErrorDetail(error);
  if (typeof detail === 'string') return detail;
  const invalid = apiValidationErrors(error)[0];
  if (invalid) return invalid.loc + ' · ' + invalid.message;
  return error instanceof Error && !('response' in error) && !(error instanceof SyntaxError)
    ? error.message : fallback;
}

type PickerProps = { library: Library; ask?: (explore?: boolean) => void };

export function LayoutPicker(props: PickerProps) {
  // Never carry editor content, pending imports or revision history across accounts.
  return <AccountPicker key={props.library.user} {...props} />;
}

function AccountPicker({ library, ask }: PickerProps) {
  const { layout, select, entry, entries, examples, local, refresh } = library;
  const { t } = useTranslation('marketView', { keyPrefix: 'layouts' });
  const [open, setOpen] = useState(false);
  const [error, setError] = useState('');
  const [browserSource, setBrowserSource] = useState<Layout>();
  const [editing, setEditing] = useState<Layout | null>(null);
  // Save against the revision the editor opened, even after a background refetch.
  const [ma, setMA] = useState<string[]>([]);
  const [base, setBase] = useState<Entry>();
  const history = useLayoutHistory(library.user, open ? base : undefined);
  const [deleting, setDeleting] = useState(false);
  const [pending, setPending] = useState(false);
  const file = useRef<HTMLInputElement>(null);
  const [discardable, setDiscardable] = useState<Entry>();
  const change = (value: boolean) => {
    if (pending || library.saving) return;
    setOpen(value);
    setEditing(null);
    setBrowserSource(undefined);
    setBase(undefined);
    setError('');
    setDeleting(false);
    if (value) void refresh();
  };
  const perform = async (action: () => Promise<void>) => {
    setPending(true);
    setError('');
    try {
      await action();
      change(false);
    } catch (err) {
      if (err instanceof DOMException && err.name === 'AbortError') return;
      if (deleting && staleLayout(err)) {
        // The editor still holds the old revision. Require the user to open
        // the refreshed entry before confirming its removal.
        setDeleting(false);
        setDiscardable(undefined);
      }
      setError(reason(err, t('failed')));
    } finally { setPending(false); }
  };
  const activeName = library.builtin ? t(`builtins.${library.keyId}.name`, { defaultValue: library.builtin.name }) : layout?.name;
  const choose = (item: Layout, key: string, caption?: string) => {
    const builtin = examples.includes(item);
    const selected = builtin ? library.builtin === item : library.original === item;
    const name = builtin ? t(`builtins.${key}.name`, { defaultValue: item.name }) : item.name;
    const description = builtin ? t(`builtins.${key}.description`) : caption ?? item.description ?? item.panes.map(p => t(p.study)).join(' · ');
    const Icon = builtin ? builtinIcons[key] ?? LayoutGrid : item.arrangement === 'grid' ? LayoutGrid : Columns2;
    return <button type="button" className="layout-choice" key={key} aria-pressed={selected}
      onClick={() => { select(key); change(false); }}>
      <Icon size={15} className={Icon === Columns2 ? 'rotate-90' : ''} />
      <span>{name}<small>{description}</small></span>
      {selected && <Check size={15} />}
    </button>;
  };
  const personal = entries.filter(row => row.revision > 0);
  const drafts = entries.filter(row => row.revision === 0);
  const edit = (item: Layout) => {
    setMA(item.panes.map(p => p.ma?.join(', ') ?? ''));
    setBase(library.conflict ? undefined : entry);
    setDiscardable(entry?.revision === 0 || !library.conflict ? entry : undefined);
    setBrowserSource(local.find(row => row.layout === library.original)?.layout);
    setEditing(item);
  };
  function edited(item: Layout): Layout {
    return { ...item, panes: item.panes.map((pane, i) => {
      if (pane.study !== 'price' && pane.study !== 'breakout') return pane;
      const next = { ...pane };
      if (!ma[i]?.trim()) delete next.ma;
      else next.ma = ma[i].split(',').map(Number);
      return next;
    }) };
  }
  return (
    <Popover open={open} onOpenChange={change}>
      <PopoverTrigger asChild>
        <button type="button" disabled={library.saving} className="chart-tool-btn layout-switch tap-target" aria-label={t('title')} title={t('title')}>
          <LayoutGrid size={14} /><span>{activeName ?? t('picker')}</span><ChevronDown size={12} />
        </button>
      </PopoverTrigger>
      <PopoverContent align="end" className="layout-menu max-h-[75vh] w-[22rem] overflow-y-auto p-1.5" sideOffset={6}>
        {editing ? <form className="layout-editor" onSubmit={event => {
          event.preventDefault();
          if (pending) return;
          void perform(() => library.update(edited(editing), base));
        }}>
          <strong>{base?.target_id ? t('accept') : base?.revision ? t('edit') : t('save')}</strong>
          <label>{t('name')}<input disabled={pending} required value={editing.name}
            onChange={e => setEditing({ ...editing, name: e.target.value })} /></label>
          <label>{t('description')}<input disabled={pending} value={editing.description ?? ''}
            onChange={e => setEditing({ ...editing, description: e.target.value })} /></label>
          <label>{t(editing.timeframe && editing.timeframe !== '1day' ? 'bars' : 'sessions')}<input disabled={pending} type="number" min={10} max={1260} value={editing.sessions || ''}
            onChange={e => setEditing({ ...editing, sessions: Number(e.target.value) })} /></label>
          {editing.panes.map((pane, i) => {
            const patch = (fields: { symbol?: string; period?: number; benchmark?: string }) => setEditing({
              ...editing, panes: editing.panes.map((p, j) => {
                if (i !== j) return p;
                const next = { ...p };
                if (fields.symbol != null) next.symbol = fields.symbol;
                if (fields.period != null && next.period != null) next.period = fields.period;
                if (fields.benchmark != null && next.benchmark != null) next.benchmark = fields.benchmark;
                return next;
              }),
            });
            return <fieldset disabled={pending} key={i}>
              <legend>{pane.symbol} · {t(pane.study)}</legend>
              {pane.symbol !== '$symbol' && <label>{t('pinned')}<input required value={pane.symbol}
                onChange={e => patch({ symbol: e.target.value.toUpperCase() })} /></label>}
              {(pane.study === 'price' || pane.study === 'breakout') && <label>{t('ma')}<input value={ma[i] ?? ''}
                onChange={e => setMA(ma.map((v, j) => i === j ? e.target.value : v))} /></label>}
              {pane.benchmark != null && <label>{t('benchmark')}<input required value={pane.benchmark}
                onChange={e => patch({ benchmark: e.target.value.toUpperCase() })} /></label>}
              {pane.period != null && <label>{t('period')}<input type="number" required min={3} max={200} value={pane.period || ''}
                onChange={e => patch({ period: Number(e.target.value) })} /></label>}
            </fieldset>;
          })}
          {history.error && <p role="alert">{reason(history.error, t('historyFailed'))}</p>}
          {history.data?.map(row => <button type="button" className="tap-target" key={row.revision} disabled={pending}
            onClick={() => { setEditing(row.layout); setMA(row.layout.panes.map(p => p.ma?.join(', ') ?? '')); }}>{t('restore', { revision: row.revision })} · {row.layout.name}</button>)}
          <div className="layout-actions">
            <button type="submit" className="tap-target" disabled={pending}>{base?.target_id ? t('accept') : t('save')}</button>
            {base && <button type="button" className="tap-target" disabled={pending}
              onClick={() => void perform(() => library.update(edited(editing)))}>{t('copy')}</button>}
            <button type="button" className="tap-target" onClick={() => change(false)}>{t('cancel')}</button>
          </div>
          {discardable && <button type="button" className="layout-remove tap-target" disabled={pending}
            onClick={() => deleting ? void perform(() => library.remove(discardable)) : setDeleting(true)}>
            {deleting ? t('confirmRemove') : discardable.revision ? t('remove') : t('discard')}
          </button>}
          {browserSource && local.some(row => row.layout === browserSource) && <button type="button" className="tap-target" disabled={pending}
            onClick={() => {
              if (library.forgetLocal(browserSource)) change(false);
              else setError(t('forgetFailed'));
            }}>{t('forgetLocal')}</button>}
        </form> : <>
          {ask && <><button type="button" className="layout-choice layout-ask" onClick={() => { change(false); ask(); }}>
            <Sparkles size={15} />{layout ? t('refine') : t('ask')}
          </button>
          <button type="button" className="layout-choice" onClick={() => { change(false); ask(true); }}>
            <Lightbulb size={15} />{t('explore')}
          </button></>}
          {layout && <button type="button" className="layout-choice" onClick={() => edit(library.builtin && activeName ? { ...layout, name: activeName } : layout)}>
            {library.conflict ? t('copy') : entry?.revision ? t('edit') : t('saveCopy')} · {activeName}
          </button>}
          <button type="button" className="layout-choice rule-t" aria-pressed={!library.keyId}
            onClick={() => { select(); change(false); }}>
            <PanelTop size={15} /><span>{t('single')}</span>{!library.keyId && <Check size={15} />}
          </button>
          <div className="layout-heading">{t('examples')}</div>
          {examples.map(item => choose(item, layoutKey(item)))}
          {!!drafts.length && <div className="layout-heading">{t('previews')}</div>}
          {drafts.map(row => choose(row.layout, row.id, row.target_id ? t('proposed') : t('preview')))}
          {!!personal.length && <div className="layout-heading">{t('personal')}</div>}
          {personal.map(row => choose(row.layout, row.id))}
          {!!local.length && <div className="layout-heading">{t('browser')}</div>}
          {local.map(item => choose(item.layout, item.id))}
          {library.failed && <button className="layout-choice" onClick={() => void refresh()}>{t('retryLibrary')}</button>}
          <button type="button" className="layout-choice rule-t" onClick={() => file.current?.click()} disabled={pending}>
            <Upload size={15} />{t('import')}
          </button>
          <input hidden ref={file} type="file" accept=".json,application/json" onChange={event => {
            const input = event.target.files?.[0];
            event.target.value = '';
            if (!input) return;
            void perform(() => library.update(async () => {
              if (input.size > 512 * 1024) throw Error(t('tooLarge'));
              let parsed;
              try { parsed = JSON.parse(await input.text()); } catch { throw Error(t('invalid')); }
              return validateMarketLayout(parsed);
            }));
          }} />
        </>}
        {error && <p role="alert" className="p-2 text-xs">{error}</p>}
      </PopoverContent>
    </Popover>
  );
}

export function LayoutPreview({ library }: { library: Library }) {
  const { t } = useTranslation('marketView', { keyPrefix: 'layouts' });
  const [error, setError] = useState('');
  const [pending, setPending] = useState(false);
  const { entry } = library;
  const name = library.builtin ? t(`builtins.${library.keyId}.name`, { defaultValue: library.builtin.name }) : library.layout?.name;
  const changed = library.layout !== library.original;
  if (!library.layout || (entry?.revision !== 0 && !changed)) return null;
  const save = async () => {
    setPending(true);
    setError('');
    try { await library.update(library.builtin && name ? { ...library.layout!, name } : library.layout!, library.conflict ? undefined : entry); }
    catch (err) { setError(reason(err, t('failed'))); }
    finally { setPending(false); }
  };
  return <div className="layout-preview rule-b">
    <span>{library.conflict ? t('conflict') : changed ? t('unsavedStyle') : entry?.target_id ? t('proposed') : t('preview')} · {library.layout.description || name}</span>
    {changed && <button className="tap-target" disabled={pending} onClick={() => { setError(''); library.resetStyle(); }}>{t('resetStyle')}</button>}
    <button className="tap-target" disabled={pending} onClick={() => void save()}>{library.conflict ? t('copy') : entry?.target_id ? t('accept') : entry ? t('save') : t('saveCopy')}</button>
    {entry?.revision === 0 && <button className="tap-target" disabled={pending} onClick={() => library.select(entry.target_id ?? undefined)}>{t('close')}</button>}
    {error && <span role="alert">{error}</span>}
  </div>;
}
