import type { BotUnavailable } from '@/types/bots';

const UNAVAILABLE_KEY: Record<BotUnavailable, string> = {
  kept_inside: 'bots:unavailable.keptInside',
  outside_calls_off: 'bots:unavailable.outsideCallsOff',
  members_bots_off: 'bots:unavailable.membersBotsOff',
  not_for_you: 'bots:unavailable.notForYou',
};

/** The words for each reason a workspace's bot cannot be called in a chat,
 *  as the `@` menu and the bot's card say it; each takes `workspace`, the
 *  bot's own. One given no reason, or a reason this client has no words for,
 *  is said to live elsewhere, which holds for each. */
export const unavailableKey = (reason: BotUnavailable | null | undefined): string =>
  (reason && UNAVAILABLE_KEY[reason]) || UNAVAILABLE_KEY.outside_calls_off;
