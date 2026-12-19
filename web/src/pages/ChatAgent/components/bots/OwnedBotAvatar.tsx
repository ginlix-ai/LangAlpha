import type { CSSProperties } from 'react';
import { PersonAvatar } from '@/components/organization/PersonAvatar';
import type { BotCharacterState } from '@/components/botCharacter/look';
import type { StoredBotLook } from '@/types/bots';
import { BotAvatar } from './BotAvatar';

export interface BotOwnerFace {
  name: string | null;
  email?: string | null;
  avatarUrl: string | null;
}

/**
 * A bot among people, where bots of more than one person can meet: a shared
 * chat's posts, its `@` menu, its Bots panel. The viewer's own bot, and one
 * whose owner is not known yet, is its character alone. Anyone else's carries
 * its owner's picture as a badge on the bottom-right corner. The character is
 * cut away around the badge rather than the badge being ringed in a fill, so
 * the gap shows whatever is behind it (a hovered menu row, a popover, either
 * theme). Decorative, as `BotAvatar` is: the text beside it says whose it is,
 * to a screen reader too.
 */
export function OwnedBotAvatar({ name, owner, mine = false, size = 24, look, motion, state }: {
  name: string;
  /** Null while the owner is unknown: the bot alone. */
  owner: BotOwnerFace | null;
  /** The viewer's own. */
  mine?: boolean;
  size?: number;
  /** The bot's look as the server sends it; none draws the look seeded
   *  from the name. */
  look?: StoredBotLook;
  motion?: 'live' | 'hover';
  state?: BotCharacterState;
}) {
  const avatar = <BotAvatar name={name} size={size} look={look} motion={motion} state={state} />;
  if (mine || !owner) return avatar;
  const badge = Math.max(12, Math.round(size * 0.5));
  const gap = badge >= 14 ? 2 : 1.5;
  // The badge hangs a little below the character and just past its right edge.
  const left = size - badge + Math.round(badge * 0.14);
  const top = size - badge + Math.round(badge * 0.2);
  const r = badge / 2;
  const cut = `radial-gradient(circle ${r + gap}px at ${left + r}px ${top + r}px, transparent 97%, #000 100%)`;
  const disc: CSSProperties = { display: 'inline-flex', WebkitMaskImage: cut, maskImage: cut };
  const badgeBox: CSSProperties = { position: 'absolute', left, top, lineHeight: 0 };
  return (
    <span aria-hidden="true" className="relative inline-flex shrink-0" style={{ width: size, height: size }} data-testid="owned-bot-avatar">
      <span style={disc}>{avatar}</span>
      <span style={badgeBox} data-testid="bot-owner-badge">
        <PersonAvatar name={owner.name} email={owner.email} avatarUrl={owner.avatarUrl} size={badge} />
      </span>
    </span>
  );
}
