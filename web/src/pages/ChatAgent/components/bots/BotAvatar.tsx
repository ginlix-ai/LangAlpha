import { lazy, Suspense } from 'react';
import type { BotAvatarProps } from './BotAvatarView';
import { loadBotAvatarView } from './botAvatarLoad';

export type { BotAvatarProps } from './BotAvatarView';

/**
 * The drawing (`BotAvatarView`: the character renderer, its stylesheet and
 * the hover wake) loads apart from the entry, since the sidebar that shows
 * bots is on first paint. Its rows wait on the bots list from the server, so
 * the sidebar asks for the drawing as it mounts (`preloadBotAvatar`) and it
 * is almost always in by the time a row draws.
 */
const View = lazy(() => loadBotAvatarView().then((m) => ({ default: m.BotAvatar })));

/**
 * A bot's avatar: its character, or its own photo, round. Live characters
 * respond to pats and the rest are decorative. The fallback holds its
 * box until the drawing loads, so nothing beside it moves.
 */
export function BotAvatar(props: BotAvatarProps) {
  const size = props.size ?? 22;
  return (
    <Suspense
      fallback={<span aria-hidden="true" data-testid="bot-avatar-pending" className="inline-block shrink-0" style={{ width: size, height: size }} />}
    >
      <View {...props} />
    </Suspense>
  );
}
