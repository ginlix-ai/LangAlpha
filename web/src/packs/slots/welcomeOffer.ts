import type { WelcomeOffer } from '@/pages/Onboarding/welcome/useWelcomeOffer';

/**
 * The offer of a pack's welcome flow, from `src/packs/<name>/slots/welcomeOffer.ts`.
 * Apart from `onboarding.welcome`, which is eager, since what decides the offer
 * (a draft the flow keeps, say) belongs with the pages that make it.
 */
export interface WelcomeOfferPart {
  /** Called on every render of what makes the offer, so it follows the rules of hooks. */
  useOffer: () => WelcomeOffer | null;
}
