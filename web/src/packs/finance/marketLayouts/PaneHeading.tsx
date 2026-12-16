import { useState, type ReactNode } from 'react';
import { ChevronDown } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { SymbolSearch } from '@/components/SymbolSearch';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { DropdownMenu, DropdownMenuContent, DropdownMenuRadioGroup, DropdownMenuRadioItem, DropdownMenuTrigger } from '@/components/ui/dropdown-menu';
import type { Timeframe } from '@/lib/bars/chartId';
import type { RangeStudy } from './rangeStudies';
import { openingWindows, isLayoutTicker, type Pane, type Layout, type PriceStyle } from './model.mjs';

export type StudyEdit = { period: number } | { benchmark: string } | { openingMinutes: NonNullable<Layout['openingMinutes']> };
export type StudyChange = (index: number, change: StudyEdit) => void;

interface Props {
  pane: Pane;
  index: number;
  symbol: string;
  sharedBenchmark?: boolean;
  overlay?: RangeStudy['kind'];
  openingMinutes: NonNullable<Layout['openingMinutes']>;
  timeframe: Timeframe;
  onStyle?: (index: number, style: PriceStyle) => void;
  onChange?: StudyChange;
}

export function PaneHeading({ children, ...props }: Props & { children: ReactNode }) {
  const { pane, symbol, index, onChange, onStyle, overlay, timeframe, openingMinutes } = props;
  const intraday = timeframe !== '1day';
  const profile = pane.volumeOverlays?.includes('profile') && pane.profileRange;
  const { t } = useTranslation();
  const name = t(`marketView:layouts.${intraday && pane.study === 'volatility' ? 'barVolatility' : pane.study}`);
  const style = pane.candle && pane.candle !== 'standard'
    ? t(`marketView:priceStyle.${pane.candle === 'heikin-ashi' ? 'actual' : pane.candle}`) : null;
  return <>
    <strong>{symbol}</strong>
    {pane.benchmark && <><span>/</span><Benchmark {...props} benchmark={pane.benchmark} /></>}
    {children}
    {style && <span className={pane.candle === 'volume-profile' ? 'profile-kind' : undefined}>{style}</span>}
    {pane.period && <Period name={name} period={pane.period} index={index} onChange={onChange} />}
    {!pane.period && !style && !overlay && !profile && <span>{name}</span>}
    {overlay === 'squeezes' && <span>{t('marketView:layouts.squeezeLegend')}</span>}
    {overlay === 'opening-range' && <>
      <span className="study-range">{t('marketView:layouts.openingLabel')}</span>
      <StudyOption title={t('marketView:layouts.openingWindow')} value={openingMinutes}
        choices={openingWindows(timeframe)} label={n => n + 'm'} disabled={!onChange}
        choose={n => onChange?.(index, { openingMinutes: n })} />
      <span className="study-key">VWAP</span>
    </>}
    {profile && <>
      <span title={t('marketView:layouts.volumeHint')}>{t('marketView:layouts.valueArea')}</span>
      {intraday && <StudyOption title={t('marketView:layouts.profileWindow')} value={profile}
        choices={['visible', 'previous'] as const} label={v => t(`marketView:layouts.${v}`)} disabled={!onStyle}
        choose={profileRange => onStyle?.(index, { profileRange })} />}
    </>}
  </>;
}

function StudyOption<T extends string | number>({ title, choices, value, label, disabled, choose }: {
  title: string; choices: readonly T[]; value: T; label: (v: T) => string; disabled: boolean; choose: (v: T) => void;
}) {
  if (disabled) return <span>{label(value)}</span>;
  return <DropdownMenu>
    <DropdownMenuTrigger className="study-control tap-target" aria-label={title + ' · ' + label(value)}>
      {label(value)} <ChevronDown size={11} />
    </DropdownMenuTrigger>
    <DropdownMenuContent align="start">
      <DropdownMenuRadioGroup value={String(value)} onValueChange={v => choose(choices.find(c => String(c) === v)!)}>
        {choices.map(c => <DropdownMenuRadioItem key={c} value={String(c)}>{label(c)}</DropdownMenuRadioItem>)}
      </DropdownMenuRadioGroup>
    </DropdownMenuContent>
  </DropdownMenu>;
}

function Period({ name, period, index, onChange }: Pick<Props, 'index' | 'onChange'> & { name: string; period: number }) {
  const { t } = useTranslation('marketView', { keyPrefix: 'layouts' });
  const [open, setOpen] = useState(false);
  if (!onChange) return <span>{name} ({period})</span>;
  const label = t('studyPeriod', { study: name });
  return <Popover open={open} onOpenChange={setOpen}>
    <PopoverTrigger className="study-control tap-target" aria-label={label + ', ' + period} title={label}>
      {name} ({period})<ChevronDown size={11} />
    </PopoverTrigger>
    <PopoverContent align="start" className="w-fit p-3">
      <form className="study-period" onSubmit={event => {
        event.preventDefault();
        const value = Number(new FormData(event.currentTarget).get('period'));
        setOpen(false);
        if (value !== period) onChange(index, { period: value });
      }}>
        <label>{label}
          <input type="number" name="period" required min={3} max={200} defaultValue={period}
            onFocus={event => event.currentTarget.select()} />
        </label>
        <button type="submit">{t('apply')}</button>
      </form>
    </PopoverContent>
  </Popover>;
}

function Benchmark({ benchmark, symbol, index, sharedBenchmark, onChange }: Props & { benchmark: string }) {
  const { t } = useTranslation('marketView', { keyPrefix: 'layouts' });
  const [open, setOpen] = useState(false);
  const [error, setError] = useState('');
  if (!onChange) return <span>{benchmark}</span>;
  return <Popover open={open} onOpenChange={value => {
    setError('');
    setOpen(value);
  }}>
    <PopoverTrigger className="study-control study-benchmark tap-target" aria-label={t('changeBenchmark', { ticker: benchmark })}
      title={t(sharedBenchmark ? 'layoutBenchmark' : 'paneBenchmark')}>
      <span>{benchmark}</span><ChevronDown size={11} />
    </PopoverTrigger>
    <PopoverContent align="start" onInput={() => setError('')} className="study-search w-72 max-w-[calc(100vw-16px)] p-2">
      <div className="mb-2 px-1 text-xs text-muted-foreground">{t(sharedBenchmark ? 'layoutBenchmark' : 'paneBenchmark')}</div>
      <SymbolSearch onPick={ticker => {
        if (ticker === symbol) return setError(t('sameTicker'));
        if (!isLayoutTicker(ticker)) return setError(t('invalidTicker'));
        setOpen(false);
        onChange(index, { benchmark: ticker });
      }} />
      {error && <p className="mt-2 px-1 text-xs text-destructive" role="alert">{error}</p>}
    </PopoverContent>
  </Popover>;
}
