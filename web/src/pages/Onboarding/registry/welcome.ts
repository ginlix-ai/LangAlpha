import packParts from 'virtual:packs/onboarding';
import { KeyOwners } from '@/packs/merge';
import type { PackWelcome } from '@/packs/slots/onboarding';

function welcomeFlow(): PackWelcome | null {
  const owners = new KeyOwners('welcome flow');
  let flow: PackWelcome | null = null;
  for (const { pack, part } of packParts) {
    if (!part.welcome) continue;
    owners.claim('welcome', pack);
    flow = part.welcome;
  }
  return flow;
}

/**
 * The first-run flow at `WELCOME_PATH`, from the one selected pack that adds
 * one. Null in a build without it, where everything that would open the flow
 * (the end of setup, the old brokerage link, `/welcome` itself) goes to the
 * opening page instead.
 */
export const WELCOME: PackWelcome | null = welcomeFlow();
