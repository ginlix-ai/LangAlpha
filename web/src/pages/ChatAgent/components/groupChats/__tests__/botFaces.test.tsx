import { describe, expect, it, vi } from 'vitest';
import { render } from '@testing-library/react';
import type { ReactNode } from 'react';
import type { SeatedBot, ThreadPost, ThreadPostAuthor } from '@/types/bots';
import { chatBotDirectory, ChatBotsContext } from '../../threadPosts/chatBots';
import { CommentsLine } from '../GroupChatComments';
import { SpotBotMark } from '../SpotBotMark';
import type { SpotMessage } from '../postSpots';

const faces: { name: string; look: unknown }[] = [];
vi.mock('../../bots/OwnedBotAvatar', () => ({
  OwnedBotAvatar: ({ name, look }: { name: string; look?: unknown }) => {
    faces.push({ name, look });
    return null;
  },
}));
vi.mock('@/hooks/useUser', () => ({ useUser: () => ({ user: { user_id: 'u-me' } }) }));

const seated = (avatar: unknown): SeatedBot => ({
  bot_id: 'b1', name: 'Renamed', handle: 'ada', owner: { user_id: 'u-bo', name: 'Bo' }, mine: false,
  added_at: '', place: 'chats', chat_count: 1, avatar,
});
const wrap = (avatar: unknown) => {
  const dir = chatBotDirectory({ seated: [seated(avatar)], seatedRead: true, posts: [], mine: null, meId: 'u-me' });
  return ({ children }: { children: ReactNode }) => <ChatBotsContext value={dir}>{children}</ChatBotsContext>;
};
const author: ThreadPostAuthor = {
  kind: 'bot', user_id: 'u-bo', name: 'Ada', bot_id: 'b1', bot_name: 'Ada', bot_handle: 'ada', bot_avatar: { cached: true },
};

describe('a bot beside its comments and in a spot', () => {
  it('draws the comment line face from the bot as it is now, as the bot row does', () => {
    faces.length = 0;
    render(
      <CommentsLine comments={{ count: 1, last_at: '', last_post_id: 'p', last_seq: 1, people: [author] }} onOpen={() => {}} />,
      { wrapper: wrap({ current: true }) },
    );
    expect(faces).toEqual([{ name: 'Renamed', look: { current: true } }]);
  });

  it('draws the spot mark from the bot as it is now, not the look the post cached', () => {
    faces.length = 0;
    const message = { bot: { bot_id: 'b1', owner_id: 'u-bo', name: 'Ada' }, post: { author } as ThreadPost } as SpotMessage;
    render(<SpotBotMark message={message} />, { wrapper: wrap({ current: true }) });
    expect(faces).toEqual([{ name: 'Renamed', look: { current: true } }]);
  });

  it('falls back to the cached look where the directory does not know the bot', () => {
    faces.length = 0;
    render(<CommentsLine comments={{ count: 1, last_at: '', last_post_id: 'p', last_seq: 1, people: [author] }} onOpen={() => {}} />);
    expect(faces).toEqual([{ name: 'Ada', look: { cached: true } }]);
  });
});
