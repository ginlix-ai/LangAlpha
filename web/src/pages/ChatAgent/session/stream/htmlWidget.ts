import type { HtmlWidgetData, MessageRecord } from '../../hooks/utils/types';
import { widgetSegmentId } from './widgetIds';

/**
 * `msg` with the widget of artifact `artifactId` drawn at `order`, and itself
 * when it holds that widget already: a reconnect sends the artifact again.
 */
export function withHtmlWidget(msg: MessageRecord, artifactId: string, payload: HtmlWidgetData, order: number): MessageRecord {
  const widgetId = widgetSegmentId(artifactId);
  const segments = (msg.contentSegments as Record<string, unknown>[]) || [];
  if (segments.some((s) => s.widgetId === widgetId)) return msg;

  const widget: HtmlWidgetData = { html: payload.html || '', title: payload.title || '' };
  if (payload.data) widget.data = payload.data;
  return {
    ...msg,
    contentSegments: [...segments, { type: 'html_widget', widgetId, order }],
    htmlWidgetProcesses: { ...((msg.htmlWidgetProcesses as Record<string, HtmlWidgetData>) || {}), [widgetId]: widget },
  };
}
