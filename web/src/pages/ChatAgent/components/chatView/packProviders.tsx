import type { ReactNode } from 'react';
import chatViewParts from 'virtual:packs/chatView';
import type { ChatViewProviderProps, ThreadProviderProps } from '@/packs/slots/chatView';

const PROVIDERS = chatViewParts.flatMap(({ part }) => part.Provider ?? []);
const THREAD_PROVIDERS = chatViewParts.flatMap(({ part }) => part.ThreadProvider ?? []);

/** The selected packs' providers around the owner's chat view, the first pack's outermost. */
export function PackChatProviders({ composer, sendContext, children }: ChatViewProviderProps): ReactNode {
  return PROVIDERS.reduceRight<ReactNode>(
    (inner, Provider) => <Provider composer={composer} sendContext={sendContext}>{inner}</Provider>,
    children,
  );
}

/** The selected packs' providers inside the thread's status, the first pack's outermost. */
export function PackThreadProviders({ contents, active, children }: ThreadProviderProps): ReactNode {
  return THREAD_PROVIDERS.reduceRight<ReactNode>(
    (inner, Provider) => <Provider contents={contents} active={active}>{inner}</Provider>,
    children,
  );
}
