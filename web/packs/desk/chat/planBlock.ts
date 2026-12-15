import { blockKind } from '@/packs/slots/chat';
import type { DeskPlan, DeskSetup } from '../api';
import { InlinePlanCard } from './InlinePlanCard';

/** What the card under a TrackPlan call draws: the plan as the agent sent it, once the Desk accepted it. */
export interface PlanBlock {
  id: string;
  plan: Pick<DeskPlan, 'instrument' | 'quote_symbol' | 'venue' | 'reference_price' | 'headline' | 'valid_until' | 'setups'>;
}

function asSetups(value: unknown): DeskSetup[] | null {
  if (!Array.isArray(value)) return null;
  const setups = value.filter(
    (s): s is DeskSetup =>
      !!s && typeof s === 'object' && typeof (s as DeskSetup).entry_low === 'number'
      && typeof (s as DeskSetup).stop === 'number' && Array.isArray((s as DeskSetup).targets),
  );
  return setups.length ? setups.map((s) => ({ ...s, entry_high: s.entry_high ?? null })) : null;
}

/**
 * The plan's card, under the call that put it on the Desk. Only a call the
 * Desk accepted draws one (its result opens "On the Desk"), so a refused plan
 * leaves the agent's corrected call to show instead.
 */
export const planBlock = blockKind<PlanBlock>({
  plan(segments, toolCallProcesses) {
    const out = new Map<string, PlanBlock[]>();
    for (const seg of segments) {
      if (seg.type !== 'tool_call' || !seg.toolCallId) continue;
      const proc = toolCallProcesses[seg.toolCallId];
      if (proc?.toolName !== 'TrackPlan' || !proc.isComplete) continue;
      const content = proc.toolCallResult?.content;
      if (typeof content !== 'string' || !content.startsWith('On the Desk')) continue;
      const args = proc.toolCall?.args ?? {};
      const setups = asSetups(args.setups);
      if (!setups || typeof args.instrument !== 'string') continue;
      out.set(seg.toolCallId, [
        {
          id: seg.toolCallId,
          plan: {
            instrument: args.instrument.toUpperCase(),
            quote_symbol: typeof args.quote_symbol === 'string' ? args.quote_symbol.toUpperCase() : null,
            venue: typeof args.venue === 'string' ? args.venue : '',
            reference_price: typeof args.reference_price === 'number' ? args.reference_price : null,
            headline: typeof args.headline === 'string' ? args.headline : '',
            valid_until: typeof args.valid_until === 'string' ? args.valid_until : '',
            setups,
          },
        },
      ]);
    }
    return out.size ? out : null;
  },
  key: (card) => `desk-plan-${card.id}`,
  same: (a, b) => a.id === b.id && a.plan === b.plan,
  retained: true,
  holdsForProse: true,
  Block: InlinePlanCard,
});
