import type { ReactNode } from 'react';
import { cn } from '@/lib/utils';
import './botSurface.css';
import './BotAttachment.css';

/** The class holding a block to a bubble's cap (`--bot-cap`, botSurface.css),
 *  for what a bot hands over beside its bubbles: what a turn hands the person
 *  (files, a widget, a hand-off, an approval) is drawn beside bubbles, at
 *  their width, rather than across a prose answer's full column. A subagent's
 *  tab opened from a bot's chat reads as a thread (`SubagentLane`). */
export const BOT_CAP = 'bot-att-wide';

/**
 * A card asking the person something (an approval, a question), boxed at a
 * bubble's width. Only a bot's chat frames one, so its caller decides.
 * `bare` only holds it to the width, for a card that draws its own box.
 */
export function BotCardFrame({ bare = false, children }: { bare?: boolean; children: ReactNode }) {
  return (
    <div data-bot-card="" className={cn(BOT_CAP, !bare && 'bot-att bot-att-card')}>
      {children}
    </div>
  );
}
