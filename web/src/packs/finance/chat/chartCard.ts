import { randomUUID } from '@/lib/randomUUID';
import { INTERVAL_LABEL } from '@/lib/bars/chartConstants';
import type { WidgetContextSnapshot } from '@/lib/chatContext/contextSnapshot';
import { wrapWidgetContext } from '@/lib/chatContext/wrapWidgetContext';
import { formatCalendarDayRange } from '@/lib/format';
import type { SurfaceSnapshot } from '@/pages/MarketView/components/MarketChartSurface';

/** The `widget_type` of a picture of the chart beside the chat; its `chat.` keeps the card in that chat's box (`isChatCard`). */
const CHART_CONTEXT_TYPE = 'chat.chart';

/** The composer's card for a picture of the chart tab. Each picture is a card of its own, so two views can be compared. */
export function chartCard({ symbol, timeframe, image, locale }: {
  symbol: string; timeframe: string; image: SurfaceSnapshot; locale: string;
}): WidgetContextSnapshot {
  const { layout, span, view } = image;
  const takenAt = new Date().toISOString();
  return {
    widget_type: CHART_CONTEXT_TYPE,
    widget_id: randomUUID(),
    label: [symbol, layout ?? INTERVAL_LABEL[timeframe] ?? timeframe].join(' · '),
    description: span && formatCalendarDayRange(span.from.slice(0, 10), span.to.slice(0, 10), locale),
    captured_at: takenAt,
    text: wrapWidgetContext(CHART_CONTEXT_TYPE, { symbol, interval: layout ? undefined : timeframe, layout, as_of: takenAt }, image.report),
    // The server matches these to the message's chart views (`chart_view_context.py`).
    data: { symbol, layout, view, timeframes: image.timeframes ?? [timeframe] },
    image_jpeg_data_url: image.png,
  };
}
