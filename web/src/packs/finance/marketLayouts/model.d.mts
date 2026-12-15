import type { Timeframe } from '@/lib/bars/chartId';
import type { ChartBar } from '@/lib/bars/marketProtocol';

export type Study = Pane['study'];
export const candleTypes: readonly ['standard', 'hollow', 'heikin-ashi', 'ohlc', 'volume-profile'];
export const volumeTypes: readonly ['session', 'profile', 'bubbles'];
export type CandleType = typeof candleTypes[number];
export type VolumeType = typeof volumeTypes[number];
export interface PriceStyle {
  candle?: CandleType;
  volumeOverlays?: VolumeType[];
}
type Candles = PriceStyle & { ma?: number[]; draw?: string };
type Indicator = { ma?: never; draw?: never; candle?: never; volumeOverlays?: never };
export type Pane = { symbol: string; timeframe?: Timeframe } & (
  | (Candles & { study: 'price'; period?: never; benchmark?: never })
  | (Candles & { study: 'breakout'; period: number; benchmark?: never })
  | (Indicator & { study: 'drawdown'; period?: never; benchmark?: never })
  | (Indicator & { study: 'rsi'; period: number; benchmark?: never })
  | (Indicator & { study: 'volume' | 'volatility'; period: number; benchmark?: never })
  | (Indicator & { study: 'index'; benchmark: string; period?: never })
  | (Indicator & { study: 'strength' | 'correlation'; benchmark: string; period: number })
);
export type CustomPanel = { id: `custom-${string}`; title: string; render: string };
export type Panel = 'similar-periods' | 'monthly-returns' | CustomPanel;
export type PanelId = Exclude<Panel, CustomPanel> | CustomPanel['id'];
export interface SelectionRule {
  before: number | 'auto';
  after: number;
  opacity?: Partial<Record<'before' | 'selected' | 'after', number>>;
}
export interface Layout {
  onSelect?: Partial<Record<PanelId, SelectionRule>>;
  panels?: Panel[];
  name: string;
  description?: string;
  arrangement: 'stack' | 'grid';
  timeframe?: Timeframe;
  sessions: number;
  panes: Pane[];
}
export interface Point {
  value: number | null;
  upper?: number;
  lower?: number;
  other?: number;
}
export function validateMarketLayout(layout: unknown): Layout;
export function compute(pane: Exclude<Pane, { study: 'rsi' }>, selected: string, data: Record<string, ChartBar[]>, end: number, count: number, baseline?: number, annualize?: boolean): Point[];
