import { createContext, type ReactNode } from 'react';

/** Where a sent message's token (`@handle`, `/skill`) wraps:
 *  `messageList/sentMessage.ts` marks it, the chat variant of the Markdown
 *  renderer draws it (`DraftToken.tsx`). */
export const DRAFT_TOKEN_TAG = 'draft-token';

/** What draws a sent message's token in place of its tint, or null to leave
 *  it as it is. */
export type DraftTokenRenderer = (token: string) => ReactNode | null;

export const DraftTokenContext = createContext<DraftTokenRenderer | null>(null);
