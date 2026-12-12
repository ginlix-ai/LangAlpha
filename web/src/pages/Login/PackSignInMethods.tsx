import parts from 'virtual:packs/signInMethods';
import { usePublicServerPacks } from '@/hooks/useServerPacks';
import { offeredParts } from '@/packs/offered';
import type { PackEntry } from '@/packs/types';
import type { SignInMethodsPart } from '@/packs/slots/signInMethods';

// The ways in that packs add to the sign-in page (`SignInMethodsPart`), for
// the packs the server runs. Signed out there is no features read, so that
// comes from the server's public list; none shows until the tab's first answer.

function useOfferedParts(): PackEntry<SignInMethodsPart>[] {
  const offered = usePublicServerPacks(parts.length > 0);
  return offered ? offeredParts(parts, offered) : [];
}

/** Each offered pack's button, for the page's list of methods. */
export function PackSignInMethods() {
  return <>{useOfferedParts().map(({ pack, part: { Method } }) => (
    <Method key={pack} className="login-page__method-btn" />
  ))}</>;
}

/** Each offered pack's notice, where the page shows its own errors. */
export function PackSignInNotices() {
  return <>{useOfferedParts().map(({ pack, part: { Notice } }) => (
    Notice && <Notice key={pack} className="login-page__error" />
  ))}</>;
}
