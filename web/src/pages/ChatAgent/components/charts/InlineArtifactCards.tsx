import type React from 'react';
import chatParts from 'virtual:packs/chat';
import { KeyOwners, mergeLookup } from '@/packs/merge';
import { BASE_OWNER } from '@/packs/types';
import type { CardEntry, DetailWidth } from '@/packs/slots/chat';
import type { PackTarget } from '@/packs/slots/filePanel';
import type { InlineCardProps } from './cardReaders';
import { InlineAutomationCard } from './InlineAutomationCards';
import { InlinePreviewCard } from './InlinePreviewCard';
import { ArtifactCommentReplyCard } from '../artifactComments/ArtifactCommentReplyLine';
import { InlineWebSearchCard } from './InlineWebSearchCard';
import { MessageDeliveryCard } from '../messaging/MessageDeliveryCard';
import { McpAppCard } from '../mcpApp/McpAppCard';
import { ThreadPostNote } from '../threadPosts/ThreadPostNote';

/**
 * The cards the chat draws by itself, by artifact `type`. A pack adds its own
 * through `virtual:packs/chat`; an artifact whose type nothing registers keeps
 * its plain tool row.
 *
 * Which cards are kept when a turn folds is a product decision: outcomes stay
 * and lookups fold. A preview is a deliverable, a sent message has already
 * left for another app, where the turn cannot take it back, and an answer to a
 * file comment has left for the file in the same way, its line being the
 * chat's only way there. `contentProjection.foldRole.test.ts` pins the split.
 */
const BASE_CARDS = {
  automations: { Inline: InlineAutomationCard, tools: ['check_automations', 'create_automation'], detailWidth: 480 },
  preview_url: { Inline: InlinePreviewCard, tools: ['GetPreviewUrl'], retained: true },
  artifact_comment: { Inline: ArtifactCommentReplyCard, retained: true },
  web_search: { Inline: InlineWebSearchCard, tools: ['WebSearch'] },
  message_delivery: { Inline: MessageDeliveryCard, retained: true },
  // A bot's message posted into a shared thread: it has left, as a delivery has.
  thread_post: { Inline: ThreadPostNote, retained: true },
  // A connector's page: what the turn made, and worked in after it.
  mcp_app: { Inline: McpAppCard, retained: true },
} satisfies Record<string, CardEntry>;

/** Base's cards and each selected pack's; a type or a tool two of them claim fails at load. */
function mergeCards(): Readonly<Record<string, CardEntry>> {
  const packs = chatParts.map(({ pack, part }) => ({ pack, entries: part.cards }));
  const cards = mergeLookup<CardEntry>('inline cards', BASE_CARDS, packs);
  const tools = new KeyOwners('card tools');
  for (const { pack, entries } of [{ pack: BASE_OWNER, entries: BASE_CARDS }, ...packs]) {
    for (const entry of Object.values<CardEntry>(entries ?? {})) for (const tool of entry.tools ?? []) tools.claim(tool, pack);
  }
  return cards;
}

const CARDS = mergeCards();

/**
 * Maps an artifact `type` to its inline card component, for both the activity
 * timeline (ActivityBlock) and the message list (MessageList). Both surfaces
 * pass the call's arguments as `toolArgs`; a card that needs only its artifact
 * ignores them.
 */
export const INLINE_ARTIFACT_MAP: Readonly<Record<string, React.ComponentType<InlineCardProps>>> =
  Object.fromEntries(Object.entries(CARDS).map(([type, entry]) => [type, entry.Inline]));

/** The tools whose call draws a card, before its artifact has arrived. */
export const INLINE_ARTIFACT_TOOLS: ReadonlySet<string> = new Set(Object.values(CARDS).flatMap((entry) => entry.tools ?? []));

function cardOf(type: unknown): CardEntry | undefined {
  return typeof type === 'string' && Object.hasOwn(CARDS, type) ? CARDS[type] : undefined;
}

/** Whether a card of this type stays when its turn folds. */
export function isRetainedCard(type: string): boolean {
  return cardOf(type)?.retained === true;
}

/** How wide the detail panel opens for a result of this type, when its card says. */
export function cardDetailWidth(type: unknown): DetailWidth | undefined {
  return cardOf(type)?.detailWidth;
}

/** The pack tab a card opens (a stock's live chart), or null for a card that opens its result. */
export function cardTargetOf(artifact: Record<string, unknown> | null | undefined): PackTarget | null {
  return (artifact && cardOf(artifact.type)?.opens?.(artifact)) ?? null;
}

/**
 * What a click on a card does: a card whose pack says (one about a stock)
 * opens that tab, and every other card falls back to the raw tool result.
 * Either way the tool-call row beside the card stays the way to the result itself.
 */
export function openCardTarget(
  artifact: Record<string, unknown> | null | undefined,
  onOpenPackTab: ((target: PackTarget) => void) | null | undefined,
  fallback: () => void,
): void {
  const target = cardTargetOf(artifact);
  if (target && onOpenPackTab) onOpenPackTab(target);
  else fallback();
}

/**
 * Whether a completed tool call has an artifact this build draws a card for.
 *
 * The artifact's own type is asked first, which is what lets a tool nobody can
 * enumerate register a card: a direct MCP tool is named
 * `mcp__<server>__<tool>`, one name per user per connection, so the tool names
 * could never hold it. The names stay because they are also the gate a tool
 * passes before its artifact has arrived.
 */
export function isInlineArtifactReady(
  toolName: string | null | undefined,
  artifact: unknown,
): boolean {
  if (!artifact || typeof artifact !== 'object') return false;
  const type = (artifact as { type?: unknown }).type;
  if (typeof type === 'string' && INLINE_ARTIFACT_MAP[type]) return true;
  return INLINE_ARTIFACT_TOOLS.has(toolName || '');
}
