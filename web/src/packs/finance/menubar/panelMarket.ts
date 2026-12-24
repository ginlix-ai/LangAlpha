/** What the panel's market sections share, kept apart from the components so they hot-reload. */
import { createContext, useContext } from 'react';
import type { MarketStatusData } from '@/lib/marketUtils';

export const MarketStatusContext = createContext<MarketStatusData | null>(null);

export function usePanelMarketStatus(): MarketStatusData | null {
  return useContext(MarketStatusContext);
}

/** A symbol's page in the main window. */
export const marketPath = (symbol: string) => `/market?symbol=${encodeURIComponent(symbol)}`;
