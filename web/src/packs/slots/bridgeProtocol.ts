import type { Anchor } from '../types';

/** A scope a pack adds to the app bridge: a kind of thing a page may read, which its methods are gated on. */
export interface PackBridgeScope {
  /** The name a page declares in its hello. */
  scope: string;
  /** Read only once the user allows it in the consent bar; otherwise granted on asking. */
  askFirst: boolean;
  /** Its words in the consent bar's sentence ("This app asks to read your {{scopes}}."). */
  labelKey: string;
  /** Among the scopes: next to base's `threads` or an earlier pack's. */
  place: Anchor;
}

/** A place a page may send the user with `open`, besides a thread or a workspace. */
export interface PackOpenTarget {
  /** Its name, for a clash. */
  kind: string;
  /**
   * The path in the app for a page's untrusted target, or null when it is not
   * one of this kind. Read in order after base's thread and workspace.
   */
  path(target: Readonly<Record<string, unknown>>): string | null;
}

/**
 * What a pack adds to the app bridge's wire, from
 * `src/packs/<name>/slots/bridgeProtocol.ts`. Apart from `bridge`, since the
 * grant store and the parsing of a page's messages are read by chunks that
 * never answer a call (the file panel names a frame's grant key): this part
 * is data, and what reads a method lives with the bridge.
 */
export interface BridgeProtocolPart {
  scopes?: readonly PackBridgeScope[];
  opens?: readonly PackOpenTarget[];
}
