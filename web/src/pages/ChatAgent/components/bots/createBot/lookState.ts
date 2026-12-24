/**
 * The new bot's look as the dialog holds it: the character its name draws,
 * in the colour the person's other bots use least, until they change it in
 * the studio, after which it stays as they made it.
 */
import { useState } from 'react';
import { readLook, seededLook, type BotAccessory, type CharacterLook } from '@/components/botCharacter';
import { useBots } from '@/hooks/useBots';
import type { Bot } from '@/types/bots';

/** The colours the person's bots wear now, drawn or chosen; a photo has none. */
export function takenHues(bots: readonly Bot[] | undefined): string[] {
  return (bots ?? []).flatMap((bot) => {
    const look = readLook(bot.settings.avatar, bot.name) ?? seededLook(bot.name);
    return look.kind === 'character' ? [look.hue] : [];
  });
}

/** The look a new bot named `name` starts with: the name's, a preset's
 *  accessory on it, and its colour the least used. */
export function startingLook(name: string, bots: readonly Bot[] | undefined, accessory?: BotAccessory): CharacterLook {
  const seeded = seededLook(name.trim() || '?', takenHues(bots));
  return accessory ? { ...seeded, accessory } : seeded;
}

export interface NewBotLookState {
  shown: CharacterLook;
  /** The look the person made, so a new name no longer redraws it; null
   *  while it is the name's own. */
  made: CharacterLook | null;
  /** Sets the look the person made, or with null goes back to the name's. */
  change: (look: CharacterLook | null) => void;
}

export function useNewBotLook(name: string, accessory?: BotAccessory): NewBotLookState {
  const { data: bots } = useBots();
  const [made, setMade] = useState<CharacterLook | null>(null);
  return { shown: made ?? startingLook(name, bots, accessory), made, change: setMade };
}
