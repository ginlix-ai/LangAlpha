import type { CSSProperties } from 'react';
import { PersonAvatar } from '@/components/organization/PersonAvatar';
import { BotAvatar } from './BotAvatar';

export interface BotOwnerFace {
  name: string | null;
  email?: string | null;
  avatarUrl: string | null;
}

/**
 * A bot among people, where bots of more than one person can meet: a shared
 * chat's posts, its `@` menu, its Bots panel. The viewer's own bot is told
 * apart by its fill alone (`mine`: the solid disc it has in its own chat, no
 * badge). Anyone else's is quiet, with its owner's picture as a badge on the bottom-right corner. The
 * disc is cut away around the badge rather than the badge being ringed in a
 * fill, so the gap shows whatever is behind it (a hovered menu row, a
 * popover, either theme). Decorative, as `BotAvatar` is: the text beside it
 * says whose it is, to a screen reader too.
 */
export function OwnedBotAvatar({ name, owner, mine = false, size = 24 }: {
  name: string;
  /** Null while the owner is unknown: the bot alone. */
  owner: BotOwnerFace | null;
  /** The viewer's own. */
  mine?: boolean;
  size?: number;
}) {
  if (mine) return <BotAvatar name={name} size={size} />;
  if (!owner) return <BotAvatar name={name} size={size} filled={false} />;
  const badge = Math.max(12, Math.round(size * 0.5));
  const gap = badge >= 14 ? 2 : 1.5;
  // The badge hangs a little below the disc and just past its right edge.
  const left = size - badge + Math.round(badge * 0.14);
  const top = size - badge + Math.round(badge * 0.2);
  const r = badge / 2;
  const cut = `radial-gradient(circle ${r + gap}px at ${left + r}px ${top + r}px, transparent 97%, #000 100%)`;
  const disc: CSSProperties = { display: 'inline-flex', WebkitMaskImage: cut, maskImage: cut };
  const badgeBox: CSSProperties = { position: 'absolute', left, top, lineHeight: 0 };
  return (
    <span aria-hidden="true" className="relative inline-flex shrink-0" style={{ width: size, height: size }} data-testid="owned-bot-avatar">
      <span style={disc}><BotAvatar name={name} size={size} filled={false} /></span>
      <span style={badgeBox} data-testid="bot-owner-badge">
        <PersonAvatar name={owner.name} email={owner.email} avatarUrl={owner.avatarUrl} size={badge} />
      </span>
    </span>
  );
}
