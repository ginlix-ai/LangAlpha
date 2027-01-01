/**
 * What a page does when another account takes over with no sign-out between
 * (a sign-in from another tab): it gives up everything on it, then loads again
 * (`AuthProvider`). What the last account left open (chats, half-made edits,
 * saves still waiting) goes with the document, so none of it is shown to the
 * next one or saved as theirs.
 */
import { APP_ENTRY_PATH } from '../config/hostMode';

let leaving = false;
let signingIn = false;
const listeners = new Set<() => void>();

export function subscribeLeaving(listener: () => void): () => void {
  listeners.add(listener);
  return () => listeners.delete(listener);
}

/** Whether this page is on its way out, and takes no account any more. */
export function leavingForNextAccount(): boolean {
  return leaving;
}

/** Give the page up to the next account. False, and nothing given up, when it is this page's own sign-in. */
export function giveUpPage(): boolean {
  if (signingIn) return false;
  leaving = true;
  for (const listener of listeners) listener();
  return true;
}

/**
 * Run a sign-in this page makes itself, as one an email link opens does over
 * the last account's session. It takes the account in place: leaving would
 * lose what the link opened, as the new-password form.
 */
export async function signInHere<T>(signIn: () => Promise<T>): Promise<T> {
  signingIn = true;
  try {
    return await signIn();
  } finally {
    signingIn = false;
  }
}

/**
 * Load the app's entry, not the same address: that can name the last account's
 * file or search. The address changes first, so a load that is stopped and one
 * tried again open the entry too. The menu bar panel has one address and no way
 * back to it.
 */
export function loadForNextAccount(): void {
  const { pathname } = window.location;
  const entry = pathname === '/desktop/menubar' ? pathname : APP_ENTRY_PATH;
  window.history.replaceState(null, '', entry);
  window.location.replace(entry);
}
