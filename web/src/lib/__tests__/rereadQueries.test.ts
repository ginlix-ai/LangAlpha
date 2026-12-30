import { describe, expect, it } from 'vitest';
import { QueryClient, QueryObserver } from '@tanstack/react-query';
import { rereadQueries } from '../rereadQueries';

const key = ['skills', 'list'];

/** A query whose first read is still out, and answers only when told to. */
function reading(active: boolean) {
  const client = new QueryClient();
  const answers: ((value: string) => void)[] = [];
  const options = {
    queryKey: key,
    queryFn: () => new Promise<string>((resolve) => answers.push(resolve)),
    staleTime: 60_000,
  };
  const stop = active ? new QueryObserver(client, options).subscribe(() => {}) : () => {};
  if (!active) client.fetchQuery(options).catch(() => {});
  return { client, options, answers, stop };
}

describe('rereadQueries', () => {
  it('reads again when the first read was out as the write landed', async () => {
    const { client, answers, stop } = reading(true);
    rereadQueries(client, key);
    expect(answers).toHaveLength(2);
    answers[0]('before');
    answers[1]('after');
    await expect.poll(() => client.getQueryData(key)).toBe('after');
    stop();
  });

  it('keeps no answer from before the write for a page not on screen', async () => {
    const { client, options, answers } = reading(false);
    rereadQueries(client, key);
    answers[0]('before');
    const next = client.fetchQuery(options);
    answers[1]('after');
    await expect(next).resolves.toBe('after');
  });
});
