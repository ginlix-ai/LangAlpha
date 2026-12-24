import type React from 'react';
import panelParts from 'virtual:packs/chatPanels';
import { mergeLookup } from '@/packs/merge';
import type { PanelEntry } from '@/packs/slots/chat';
import { MessageDeliveryPanel } from '../messaging/MessageDeliveryDetail';
import { readMessageDelivery } from '../messaging/messageDelivery';
import AutomationDetailPanel from './AutomationDetailPanel';
import type { PanelProps } from './cardReaders';

/**
 * Maps an artifact `type` to the detail panel that draws it, as
 * `INLINE_ARTIFACT_MAP` does its card; a pack adds its own through
 * `virtual:packs/chatPanels`. A module of its own, since the panels draw
 * charts and the cards are on the chat's first paint. The host frames every
 * panel in one `TermPanel`.
 */
const BASE_PANELS = {
  automations: { Panel: AutomationDetailPanel },
  message_delivery: { Panel: MessageDeliveryPanel, accepts: (data, toolArgs) => readMessageDelivery(data, toolArgs) != null },
} satisfies Record<string, PanelEntry>;

const PANEL_ARTIFACT_MAP = mergeLookup<PanelEntry>(
  'detail panels',
  BASE_PANELS,
  panelParts.map(({ pack, part }) => ({ pack, entries: part.panels })),
);

/** The panel an artifact opens, or null for one the tool's text should say instead. */
export function artifactPanel(
  artifact: Record<string, unknown> | undefined,
  toolArgs?: Record<string, unknown>,
): React.ComponentType<PanelProps> | null {
  const type = artifact?.type;
  if (!artifact || typeof type !== 'string' || !Object.hasOwn(PANEL_ARTIFACT_MAP, type)) return null;
  const { Panel, accepts } = PANEL_ARTIFACT_MAP[type];
  return !accepts || accepts(artifact, toolArgs) ? Panel : null;
}
