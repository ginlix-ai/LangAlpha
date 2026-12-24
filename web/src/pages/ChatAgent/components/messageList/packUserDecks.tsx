import type { ReactNode } from 'react';
import chatParts from 'virtual:packs/chat';
import type { UserMessage } from '@/types/chat';

const DECKS = chatParts.flatMap(({ part }) => part.userDecks ?? []);

/** What the selected packs draw under a user's message, in the order they list them. */
export function PackUserDecks({ message }: { message: UserMessage }): ReactNode {
  return DECKS.map((Deck, i) => <Deck key={i} message={message} />);
}
