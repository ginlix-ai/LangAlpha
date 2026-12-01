import parts from 'virtual:packs/welcomeOffer';
import { KeyOwners } from '@/packs/merge';
import { useServerPacks } from '@/hooks/useServerPacks';

export interface WelcomeOffer {
  /**
   * Whether the flow starts or picks up where the user left off, so the
   * button says which it is about to do. Short, for a button beside a heading
   * that names what the flow sets up; one with nothing beside it to say so
   * (the empty gallery, the end of setup) keeps words of its own that name it.
   */
  label: string;
  /** Opens the flow. `replace` for a screen the user is done with, so Back
   *  does not return to it. */
  open: (options?: { replace?: boolean }) => void;
}

const noOffer = (): WelcomeOffer | null => null;

function packOffer(): { use: () => WelcomeOffer | null; pack: string | null } {
  const owners = new KeyOwners('welcome offer');
  let found: { use: () => WelcomeOffer | null; pack: string | null } = { use: noOffer, pack: null };
  for (const { pack, part } of parts) {
    owners.claim('offer', pack);
    found = { use: part.useOffer, pack };
  }
  return found;
}

/** Fixed for the build, so every render calls the same hook. */
const { use: usePackOffer, pack: OFFER_PACK } = packOffer();

/**
 * The welcome flow, offered wherever a user who has not taken it up might: the
 * empty workspace gallery, the end of setup, and the pack's own pages. Null
 * once it is done, and always in a build whose packs add no flow or where
 * the server does not run the pack that adds it.
 */
export function useWelcomeOffer(): WelcomeOffer | null {
  const offer = usePackOffer();
  const offered = useServerPacks();
  // The pack's hook still runs, so the hooks are the same on every render.
  return OFFER_PACK !== null && offered.has(OFFER_PACK) ? offer : null;
}
