import type { ComponentType } from 'react';

/**
 * A way to sign in that a pack adds to the sign-in page, from
 * `<root>/<name>/slots/signInMethods.tsx`. Each offered pack's comes in
 * `VITE_PACKS` order on the page's first view, the one that lists the ways in.
 * Its own slot, not a field of the shell's, because only the sign-in page's
 * lazy chunk draws it: in the shell slot it would load with the entry.
 *
 * They follow the packs the server runs: the features read's answer where one
 * is cached, else the server's public list of its packs
 * (`usePublicServerPacks`). None shows until the tab's first answer, and the
 * last answer stands while a read is asked again. Any failure of the public
 * read offers the build's packs, so a method must still fail gracefully
 * against a server that does not run its pack.
 *
 * A method that sends the visitor away and back takes the path to return to
 * through `inAppPath` (`lib/inAppPath`), as the app does `?redirect=` after
 * sign-in, never straight from a query parameter: anyone can write one.
 */
export interface SignInMethodsPart {
  /**
   * Its button among the page's, after "Continue with email". `className`
   * makes it look like the buttons beside it.
   */
  Method: ComponentType<{ className: string }>;
  /**
   * What it has to say above the buttons, such as why a sign-in that left the
   * app came back unfinished. `className` is the page's error box. It renders
   * nothing when there is nothing to say.
   */
  Notice?: ComponentType<{ className: string }>;
}
