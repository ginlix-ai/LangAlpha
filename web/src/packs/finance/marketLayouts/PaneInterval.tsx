import { Check, ChevronDown } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { DropdownMenu, DropdownMenuContent, DropdownMenuRadioGroup, DropdownMenuRadioItem, DropdownMenuSeparator, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import { useLocale } from '@/hooks/useLocale';
import { useNow } from '@/hooks/useNow';
import { INTERVALS, INTERVAL_LABEL } from '@/lib/bars';
import { normalizeTimeframe, type Timeframe } from '@/lib/bars/chartId';
import { barFeedDetail } from '@/pages/MarketView/hooks/useQuoteSourceLines';
import { panelIntervals, type Pane, type Panel } from './model.mjs';
import type { Axis } from './paneAxis';

export function PaneInterval({ pane, symbols, index, shared, status, locked, panels, onShared, onChange }: {
  pane: Pane; symbols: string[]; index: number; shared: Timeframe; status: Axis['status']; locked: boolean;
  panels?: Panel[]; onShared?: (timeframe: Timeframe) => void;
  onChange?: (index: number, timeframe?: Timeframe) => void;
}) {
  const { t } = useTranslation();
  const locale = useLocale();
  const now = useNow(60_000, !!onChange);
  const interval = INTERVAL_LABEL[pane.timeframe ?? shared];
  if (!onChange) return <span>{interval}</span>;
  const rows = symbols.map(ticker => {
    const { tone, line } = barFeedDetail(t, { symbol: ticker, interval, ...status[ticker] }, locale, now);
    return { ticker, tone, line: ticker + ' · ' + line };
  });
  const selected = locked ? shared : pane.timeframe ?? 'shared';
  const allowed = panelIntervals(panels);
  const choices = locked ? INTERVALS.filter(i => allowed.includes(normalizeTimeframe(i.key))) :
    [{ key: 'shared', label: t('marketView:layouts.followInterval', { interval: INTERVAL_LABEL[shared] }) }, ...INTERVALS];
  const title = rows.map(r => r.line).join('\n');
  const label = t('marketView:layouts.paneInterval', { number: index + 1, interval });
  return (
    <DropdownMenu>
      <DropdownMenuTrigger className="layout-sync pane-interval tap-target" title={title} aria-label={label + '. ' + title}>
        {rows.map(r => r.tone && <i className="pane-source-dot" key={r.ticker} aria-hidden data-tone={r.tone} />)}
        {interval}<ChevronDown size={11} />
      </DropdownMenuTrigger>
      <DropdownMenuContent align="start" className="min-w-40 max-w-[min(22rem,90vw)]">
        <div className="px-2 py-1 text-xs text-muted-foreground">
          {rows.map(r => <div className="flex items-center gap-2" key={r.ticker}>
            {r.tone && <i className="pane-source-dot" aria-hidden data-tone={r.tone} />}
            {r.line}
          </div>)}
        </div>
        <DropdownMenuSeparator />
        {locked && <div className="px-2 py-1 text-xs">{t(allowed.length === 1 ? 'marketView:layouts.dailyOnly' : 'marketView:layouts.panelInterval')}</div>}
        {(!locked || (onShared && allowed.length > 1)) &&
          <DropdownMenuRadioGroup value={selected} onValueChange={value => {
            if (value === selected) return;
            if (locked) onShared?.(normalizeTimeframe(value));
            else onChange(index, value === 'shared' ? undefined : normalizeTimeframe(value));
          }}>
            {choices.map(({ key, label }) => (
                <DropdownMenuRadioItem key={key} value={key} className="justify-between pointer-coarse:min-h-11">
                  {label}{selected === key && <Check size={14} aria-hidden />}
                </DropdownMenuRadioItem>
              ))}
          </DropdownMenuRadioGroup>}
      </DropdownMenuContent>
    </DropdownMenu>
  );
}
