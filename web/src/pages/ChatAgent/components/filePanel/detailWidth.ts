import type { ToolCallProcessRecord } from '../ToolCallDetailView';
import { cardDetailWidth } from '../charts/InlineArtifactCards';
import { isTaskTool } from '../toolDisplayConfig';

/** What a tool result opens at before its record is there to size it. */
const UNSIZED_DETAIL_WIDTH = 550;
/** What the file panel opens at before a drag has said otherwise. */
export const DEFAULT_PANEL_WIDTH = 850;
/** A running app, a live chart or the browser opens wide, so its toolbar has room. */
export const PREVIEW_MAX_RATIO = 0.92;

/** How wide a tool result wants the panel: a file read needs the room, a data card does not, and a card may say. */
export function detailPanelWidth(toolCallProcess: ToolCallProcessRecord | null): number {
  if (!toolCallProcess) return UNSIZED_DETAIL_WIDTH;
  const toolName = toolCallProcess.toolName || '';
  const cardWidth = cardDetailWidth(toolCallProcess.toolCallResult?.artifact?.type);
  if (cardWidth === 'panel' || toolName === 'Read') return DEFAULT_PANEL_WIDTH;
  if (isTaskTool(toolName)) return 750;
  return cardWidth ?? 650;
}
