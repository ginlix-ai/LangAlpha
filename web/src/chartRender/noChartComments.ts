/**
 * `useChartComments` for the chart render page, which gives MarketChart no
 * comments host: what the hook returns then (no mode, no tool, no layer)
 * without the comment UI behind it, whose code and copy the page would only
 * carry. `vite.chart-render.config.js` puts it in the hook's place.
 */
import type { useChartComments as withComments } from '@/pages/MarketView/hooks/useChartComments';

export const useChartComments: typeof withComments = () => ({ mode: false, tools: null, layer: () => null });
