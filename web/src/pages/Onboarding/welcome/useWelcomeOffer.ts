import parts from 'virtual:packs/welcomeOffer';
import { KeyOwners } from '@/packs/merge';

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

function packOffer(): () => WelcomeOffer | null {
  const owners = new KeyOwners('welcome offer');
  let use = noOffer;
  for (const { pack, part } of parts) {
    owners.claim('offer', pack);
    use = part.useOffer;
  }
  return use;
}

/** Fixed for the build, so every render calls the same hook. */
const usePackOffer = packOffer();

/**
 * The welcome flow, offered wherever a user who has not taken it up might: the
 * empty workspace gallery, the end of setup, and the pack's own pages. Null
 * once it is done, and always in a build whose packs add no flow.
 */
export function useWelcomeOffer(): WelcomeOffer | null {
  return usePackOffer();
}
