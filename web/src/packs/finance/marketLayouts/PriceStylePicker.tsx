import { Check, ChartCandlestick, ChartNoAxesColumn, ChartBar, CircleDot } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Popover, PopoverContent, PopoverTrigger } from '@/components/ui/popover';
import { candleTypes, volumeTypes, type PriceStyle, type CandleType } from './model.mjs';
import './priceStyle.css';

function Glyph({ kind }: { kind: CandleType }) {
  if (kind === 'volume-profile') return <svg width="32" height="22" viewBox="0 0 32 22" aria-hidden="true" fill="none">
    <path d="M8 4v4m0 9v4M2 8h12v9H2z" stroke="var(--color-profit)" />
    <path d="M24 1v4m0 10v4M18 5h12v10H18z" stroke="var(--color-loss)" />
    <path d="M2 6h4M2 8h6M2 10h9M2 14h8M2 16h5M18 3h5M18 5h7M18 7h9M18 11h8M18 13h4M18 15h5" stroke="var(--color-chart-1)" />
    <path d="M2 12h12M18 9h12" stroke="var(--color-chart-5)" />
  </svg>;
  return <svg width="32" height="22" viewBox="0 0 32 22" aria-hidden="true" strokeWidth="1.4">
    {(kind === 'heikin-ashi' ? [12, 9, 6] : [11, 6, 9]).map((y, i) => {
      const x = 5 + i * 11, up = i !== 2 || kind === 'heikin-ashi';
      const color = up ? 'var(--color-profit)' : 'var(--color-loss)';
      return <g key={i} stroke={color}>
        {kind === 'ohlc' ? <path d={`M${x} ${y - 5}v14 M${x-4} ${y+(up?5:0)}h4 M${x} ${y+(up?0:5)}h4`} />
          : <><path d={`M${x} ${y - 5}v5 M${x} ${y + 5}v4`} />
            <rect x={x-2.5} y={y} width="5" height="6" fill={kind === 'hollow' && up ? 'none' : color} /></>}
      </g>;
    })}
  </svg>;
}

const icons = { session: ChartNoAxesColumn, profile: ChartBar, bubbles: CircleDot };
export function PriceStylePicker({ style, onChange, compact = false, allowProfile = true }: {
  style: PriceStyle; onChange: (next: PriceStyle) => void; compact?: boolean; allowProfile?: boolean;
}) {
  const { t } = useTranslation('marketView', { keyPrefix: 'priceStyle' });
  const { candle: preferred = 'standard', volumeOverlays = [] } = style;
  const candle = !allowProfile && preferred === 'volume-profile' ? 'standard' : preferred;
  const title = [t('title'), t(candle), ...volumeOverlays.map(v => t(v))].join(' · ');
  return <Popover>
    <PopoverTrigger asChild>
      <button type="button" title={title} aria-label={title} className={compact ? 'price-picker-mini tap-target' : 'chart-tool-btn price-picker tap-target'}>
        {candle === 'standard' ? <ChartCandlestick size={15} /> : <Glyph kind={candle} />}
        {volumeOverlays.some(v => v !== 'session') && <i />}
      </button>
    </PopoverTrigger>
    <PopoverContent align="start" sideOffset={6} className="price-menu w-72">
      <h3>{t('candles')}</h3>
      <div className="price-types">
        {candleTypes.map(kind => <button type="button" className="tap-target" key={kind} aria-pressed={candle === kind}
          disabled={kind === 'volume-profile' && !allowProfile}
          onClick={() => onChange({ candle: kind, volumeOverlays })}>
          <Glyph kind={kind} />{t(kind)}
          {kind === 'volume-profile' && !allowProfile && <small>{t('profileInterval')}</small>}
        </button>)}
      </div>
      <p>{t(`${candle}Hint`)}</p>
      <h3>{t('volume')}</h3>
      {volumeTypes.map(type => {
        const Icon = icons[type], enabled = volumeOverlays.includes(type);
        return <button type="button" className="price-overlay" role="checkbox" aria-checked={enabled} key={type}
          onClick={() => onChange({ candle: preferred, volumeOverlays: enabled ? volumeOverlays.filter(v => v !== type) : [...volumeOverlays, type] })}>
          <Icon size={16} /><span>{t(type)}<small>{t(`${type}Hint`)}</small></span>
          <i>{enabled && <Check size={12} strokeWidth={3} />}</i>
        </button>;
      })}
    </PopoverContent>
  </Popover>;
}
