import { OPENING_PATH, openingPathFor } from '@/lib/appRoutes';
import type { OfferedPacks } from '@/packs/offered';
import { WELCOME, welcomeFor } from '@/pages/Onboarding/registry/welcome';
import { WELCOME_PATH } from '@/pages/Onboarding/welcome/paths';

/** Where setup hands over once it is done: a pack's welcome flow, else the opening page. */
export const AFTER_SETUP_PATH = WELCOME ? WELCOME_PATH : OPENING_PATH;

/** `AFTER_SETUP_PATH` with these packs offered, which the server may run fewer of than the build carries. */
export function afterSetupPathFor(offered: OfferedPacks): string {
  return welcomeFor(offered) ? WELCOME_PATH : openingPathFor(offered);
}
