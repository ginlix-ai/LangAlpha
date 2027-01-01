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

it("leaves a plan's limit to its card, which has the links that lift it", () => {
  const limit = { message: 'No credits.', ruleStop: { kind: 'limit' as const } };
  const offered = { retry: false, regenerate: false };
  expect(botTurnEnd(true, limit, undefined, offered, undefined, undefined).failure).toBeNull();
});
