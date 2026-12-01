import type { ReactNode } from 'react';
import chatViewParts from 'virtual:packs/chatView';
import type { ChatViewProviderProps } from '@/packs/slots/chatView';

const PROVIDERS = chatViewParts.map(({ part }) => part.Provider);

/** The selected packs' providers around the owner's chat view, the first pack's outermost. */
export function PackChatProviders({ composer, sendContext, children }: ChatViewProviderProps): ReactNode {
  return PROVIDERS.reduceRight<ReactNode>(
    (inner, Provider) => <Provider composer={composer} sendContext={sendContext}>{inner}</Provider>,
    children,
  );
}
