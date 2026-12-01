import packParts from 'virtual:packs/onboarding';
import { KeyOwners } from '@/packs/merge';
import type { OfferedPacks } from '@/packs/offered';
import type { PackWelcome } from '@/packs/slots/onboarding';

function welcomeFlow(): { flow: PackWelcome; pack: string } | null {
  const owners = new KeyOwners('welcome flow');
  let found: { flow: PackWelcome; pack: string } | null = null;
  for (const { pack, part } of packParts) {
    if (!part.welcome) continue;
    owners.claim('welcome', pack);
    found = { flow: part.welcome, pack };
  }
  return found;
}

const FOUND = welcomeFlow();

/**
 * The first-run flow at `WELCOME_PATH`, from the one selected pack that adds
 * one. Null in a build without it, where everything that would open the flow
 * (the end of setup, the old brokerage link, `/welcome` itself) goes to the
 * opening page instead. At run time read `welcomeFor`, since the server may
 * not run that pack.
 */
export const WELCOME: PackWelcome | null = FOUND?.flow ?? null;

/** The flow with these packs offered: null, as in a build without it, when its pack is not among them. */
export function welcomeFor(offered: OfferedPacks): PackWelcome | null {
  return FOUND && offered.has(FOUND.pack) ? FOUND.flow : null;
}
