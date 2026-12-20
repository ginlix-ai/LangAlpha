import { afterEach, describe, expect, it } from 'vitest';
import { QueryClient } from '@tanstack/react-query';
import { runAuthResets } from '@/lib/authResets';
import { botsQuery } from '@/hooks/useBots';
import { featuresQuery } from '@/hooks/useFeatures';
import { botFilterMoved, navHidesBotWork, threadPlaces } from '../navBotThreads';
import { resetNavPrefs, setNavPrefs } from '../navPrefs';

const MINE = ['bot-1'];

describe('threadPlaces', () => {
  const work = { bot_id: 'bot-1', bot_role: 'work' as const };

  it.each([
    ['bot', { underBot: true, inWorkspace: false }],
    ['workspace', { underBot: false, inWorkspace: true }],
    ['both', { underBot: true, inWorkspace: true }],
  ] as const)('puts my bot\'s work where "%s" says', (place, places) => {
    expect(threadPlaces(work, place, MINE)).toEqual(places);
  });

  it("keeps a colleague's bot's work in its workspace", () => {
    expect(threadPlaces({ bot_id: 'their-bot', bot_role: 'work' }, 'bot', MINE))
      .toEqual({ underBot: false, inWorkspace: true });
  });

  it("lists a bot's conversation under the bot alone, whatever the choice", () => {
    expect(threadPlaces({ bot_id: 'bot-1', bot_role: 'conversation' }, 'workspace', MINE))
      .toEqual({ underBot: true, inWorkspace: false });
  });

  it('keeps an ordinary thread in its workspace', () => {
    expect(threadPlaces({ bot_id: null, bot_role: null }, 'bot', MINE))
      .toEqual({ underBot: false, inWorkspace: true });
  });
});

describe('botFilterMoved', () => {
  afterEach(runAuthResets);

  it('records the first filter without asking for a new read', () => {
    expect(botFilterMoved(true, undefined)).toBe(false);
    expect(botFilterMoved(true, MINE)).toBe(false);
  });

  it('asks for a new read when the threads go in or out of the lists', () => {
    botFilterMoved(true, MINE);
    expect(botFilterMoved(false, MINE)).toBe(true);
    expect(botFilterMoved(false, MINE)).toBe(false);
    expect(botFilterMoved(true, MINE)).toBe(true);
  });

  it('asks for one when a bot whose work the lists left out is gone', () => {
    botFilterMoved(true, ['bot-1', 'bot-2']);
    expect(botFilterMoved(true, ['bot-2'])).toBe(true);
  });

  it('asks for none when a bot is added, or one goes while nothing was left out', () => {
    botFilterMoved(true, MINE);
    expect(botFilterMoved(true, ['bot-1', 'bot-2'])).toBe(false);
    botFilterMoved(false, MINE);
    expect(botFilterMoved(false, [])).toBe(false);
  });

  it('keeps the bots it knew while they are read again', () => {
    botFilterMoved(true, MINE);
    expect(botFilterMoved(true, undefined)).toBe(false);
    expect(botFilterMoved(true, [])).toBe(true);
  });
});

describe('navHidesBotWork', () => {
  afterEach(resetNavPrefs);

  const client = () => {
    const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    qc.setQueryData(featuresQuery.queryKey, { features: [{ key: 'bots', enabled: true }] } as never);
    setNavPrefs({ botThreadsIn: 'bot' });
    return qc;
  };

  it('leaves the bots\' work out of the workspace lists in Bot mode, the bots read or still on the way', () => {
    const qc = client();
    expect(navHidesBotWork(qc)).toBe(true);
    qc.setQueryData(botsQuery.queryKey, []);
    expect(navHidesBotWork(qc)).toBe(true);
  });

  it('keeps it in them while the bots cannot be read, so it is listed somewhere', async () => {
    const qc = client();
    await qc.prefetchQuery({ queryKey: botsQuery.queryKey, queryFn: () => Promise.reject(new Error('403')) });
    expect(navHidesBotWork(qc)).toBe(false);
  });
});
