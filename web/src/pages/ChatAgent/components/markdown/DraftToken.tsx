/**
 * A sent message's token (`@handle`, `/skill`) as the chat's markdown draws
 * it: tinted, as the draft drew it. A host that knows what a token names
 * hands a renderer down (`draftTokenContext.ts`): a post's called bot opens
 * its card from its `@handle`.
 */
import { use, type ReactNode } from 'react';
import { DraftTokenContext } from './draftTokenContext';

export function DraftToken({ children }: { children?: ReactNode }) {
  const render = use(DraftTokenContext);
  const drawn = typeof children === 'string' ? render?.(children) : null;
  return drawn ?? <span className="draft-token">{children}</span>;
}
