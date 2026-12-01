import type { ComponentType, ReactNode, RefObject } from 'react';
import type { ChatInputHandle } from '@/components/ui/chat-input';
import type { PackRequestContext } from '../wire';

/** Where a pack says what each send from the chat carries for it. */
export interface SendContextSink {
  /** `read` is asked at every send; the returned function stops that. */
  register(read: () => PackRequestContext): () => void;
}

export interface ChatViewProviderProps {
  /** This thread's composer, which the pack's surfaces hand context to. */
  composer: RefObject<ChatInputHandle | null>;
  sendContext: SendContextSink;
  children?: ReactNode;
}

/**
 * What a pack wraps the owner's chat view in, from
 * `src/packs/<name>/slots/chatView.ts(x)`: a provider around the whole view,
 * the file panel included, so what the pack draws there reaches this thread's
 * composer and no other. Read by the chat view alone, not a share.
 */
export interface ChatViewPart {
  Provider: ComponentType<ChatViewProviderProps>;
}
