/**
 * A feed reconnect may have missed a machine coming up, so its resync has to
 * read again everything the `running` event would have.
 */
import { describe, expect, it } from 'vitest';
import { QueryClient } from '@tanstack/react-query';

import { queryKeys } from '@/lib/queryKeys';

import { applyComputerHealthEvent, applyComputerStatusEvent, resyncComputers } from '../computerStatusFeed';

const ID = 'c1';
const OTHER = 'c2';
const RUNNING_READS = [
  queryKeys.computers.storage(ID),
  queryKeys.features.claudeCodeComputers(),
  queryKeys.features.claudeCodeSetup(),
  queryKeys.workspaceFiles.all,
] as const;

function seeded() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, gcTime: Infinity } } });
  for (const key of [...RUNNING_READS, queryKeys.computers.storage(OTHER)]) client.setQueryData(key, {});
  return client;
}

const invalidated = (client: QueryClient, key: readonly unknown[]) =>
  client.getQueryState(key)?.isInvalidated === true;

describe('computer status from the user feed', () => {
  it('reads again what a machine coming up changes, for that machine only', () => {
    const client = seeded();
    applyComputerStatusEvent(client, { computer_id: ID, status: 'running', stopped_at: null });
    for (const key of RUNNING_READS) expect(invalidated(client, key)).toBe(true);
    expect(invalidated(client, queryKeys.computers.storage(OTHER))).toBe(false);
  });

  it('reads a move again when its computer stops, as one gone on with elsewhere does', () => {
    const client = seeded();
    for (const id of [ID, OTHER]) client.setQueryData(queryKeys.computers.move(id), null);
    applyComputerStatusEvent(client, { computer_id: ID, status: 'stopped' });
    expect(invalidated(client, queryKeys.computers.move(ID))).toBe(true);
    expect(invalidated(client, queryKeys.computers.move(OTHER))).toBe(false);
  });

  it('reads the lists again for a report, and nothing a machine coming up changes', () => {
    const client = seeded();
    client.setQueryData(queryKeys.computers.lists(), []);
    applyComputerHealthEvent(client);
    expect(invalidated(client, queryKeys.computers.lists())).toBe(true);
    for (const key of RUNNING_READS) expect(invalidated(client, key)).toBe(false);
  });

  it('reads all of it again on a resync, for every machine', () => {
    const client = seeded();
    client.setQueryData(queryKeys.computers.move(ID), null);
    resyncComputers(client);
    for (const key of RUNNING_READS) expect(invalidated(client, key)).toBe(true);
    expect(invalidated(client, queryKeys.computers.storage(OTHER))).toBe(true);
    expect(invalidated(client, queryKeys.computers.move(ID))).toBe(true);
  });
});
