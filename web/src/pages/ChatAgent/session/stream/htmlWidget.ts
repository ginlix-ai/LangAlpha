import type { CallDraft } from '@/types/chat';
import type { HtmlWidgetData, MessageRecord, SetMessages } from '../../hooks/utils/types';
import { withoutCallDraft } from './toolCallChunks';
import { widgetSegmentId } from './widgetIds';

/** `msg` without the widget draft of `toolCallId`, and itself when it has none. */
export function withoutDraftOf(msg: MessageRecord, toolCallId: string): MessageRecord {
  const drafts = msg.callDrafts as Record<string, CallDraft> | undefined;
  const next = drafts && withoutCallDraft(drafts, toolCallId);
  return next === drafts ? msg : { ...msg, callDrafts: next };
}

/** `msg` with the widget of artifact `artifactId` drawn at `order`, and itself
 *  when it holds that widget already: a reconnect sends the artifact again. */
function withHtmlWidget(msg: MessageRecord, artifactId: string, payload: Partial<HtmlWidgetData>, order: number): MessageRecord {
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

/**
 * Draws one `html_widget` artifact on the bubble `bubbleId`, for the stream
 * and a replay alike. The artifact's id is its call's, so it takes the place
 * of the preview drawn from that call's arguments; a replay has none.
 */
export function applyHtmlWidget(
  setMessages: SetMessages, bubbleId: string, artifactId: string, payload: Partial<HtmlWidgetData>, order: number,
): void {
  setMessages((prev) => prev.map((msg) => (
    msg.id === bubbleId ? withoutDraftOf(withHtmlWidget(msg, artifactId, payload, order), artifactId) : msg
  )));
}
