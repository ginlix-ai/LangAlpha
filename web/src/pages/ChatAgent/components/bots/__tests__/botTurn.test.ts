import { describe, expect, it, vi } from 'vitest';

import { botTurnEnd } from '../botTurn';

describe('the retry a stopped turn of a bot offers', () => {
  const offered = { retry: false, regenerate: true };

  it('sends a message that never went again with all it carried, and otherwise answers anew', () => {
    const [retry, regenerate] = [vi.fn(), vi.fn()];
    expect(botTurnEnd(true, undefined, 'not_sent', offered, retry, regenerate).onRetry).toBe(retry);
    expect(botTurnEnd(true, undefined, true, offered, retry, regenerate).onRetry).toBe(regenerate);
  });
});
