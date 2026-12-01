import type { ReactNode } from 'react';
import chatViewParts from 'virtual:packs/chatView';
import { useSettledServerPacks } from '@/hooks/useServerPacks';
import { KeyOwners } from '@/packs/merge';
import type { ChatViewProviderProps, ThreadProviderProps } from '@/packs/slots/chatView';
import type { SendContext } from './sendContext';
import { threadReadingsProvider } from './threadReadings';

const PROVIDERS = chatViewParts.flatMap(({ pack, part }) => (part.Provider ? [{ pack, Provider: part.Provider }] : []));

const readingOwners = new KeyOwners('thread readings');
const THREAD_PROVIDERS = chatViewParts.flatMap(({ pack, part }) => {
  for (const key of part.readings ?? []) readingOwners.claim(key, pack);
  return part.ThreadProvider
    ? [{ pack, ThreadProvider: part.ThreadProvider, Readings: threadReadingsProvider(pack, part.readings ?? []) }]
    : [];
});

interface PackChatProvidersProps extends Omit<ChatViewProviderProps, 'sendContext'> {
  sendContext: SendContext;
}

/**
 * The selected packs' providers around the owner's chat view, the first
 * pack's outermost, each handed the send context as its own.
 */
export function PackChatProviders({ composer, sendContext, children }: PackChatProvidersProps): ReactNode {
  return PROVIDERS.reduceRight<ReactNode>(
    (inner, { pack, Provider }) => <Provider composer={composer} sendContext={sendContext.sinkFor(pack)}>{inner}</Provider>,
    children,
  );
}

/**
 * The selected packs' providers inside the thread's status, the first pack's
 * outermost. Each is mounted whatever the server runs, so the thread keeps its
 * state when the features read lands, and told whether its pack is offered
 * once the server has said, so nothing of the pack's is asked before then.
 */
export function PackThreadProviders({ contents, active, children }: Pick<ThreadProviderProps, 'contents' | 'active' | 'children'>): ReactNode {
  const offered = useSettledServerPacks();
  return THREAD_PROVIDERS.reduceRight<ReactNode>(
    (inner, { pack, ThreadProvider, Readings }) => (
      <ThreadProvider contents={contents} active={active} offered={offered?.has(pack) === true} Readings={Readings}>
        {inner}
      </ThreadProvider>
    ),
    children,
  );
}
