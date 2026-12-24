import { QueryClient, useQuery } from '@tanstack/react-query';
import { waitFor } from '@testing-library/react';
import i18n from 'i18next';
import { describe, expect, it, vi } from 'vitest';
import { queryKeys } from '@/lib/queryKeys';
import { renderHookWithProviders } from '@/test/utils';
import type { DriveSpace } from '@/types/drive';
import { findSpace, spaceInView, useLostSpace } from '../driveSpaces';

const usage = { bytes: 0, entries: 0, max_bytes: null, pool_bytes: null, max_entries: 1, max_file_bytes: 1 };
const space = (id: string, kind: DriveSpace['kind'], folder: string, name: string | null): DriveSpace => ({
  id, kind, folder, name, created_at: '2026-11-01T00:00:00Z', usage, change_seq: 0, trash_days: 14, manager: true, purpose: 'files', can_publish: false, team_id: null,
});
const personal = space('sp-p', 'personal', 'personal', null);
const org = space('sp-o', 'org', 'org', 'Acme');
const team = space('sp-t', 'team', 'team-research', 'Research');
const all = [personal, org, team];

describe('spaceInView with a knowledge base listed', () => {
  const kb: DriveSpace = { ...space('sp-kb', 'team', 'kb-team-research', 'Research'), purpose: 'knowledge' };
  const listed = [personal, org, team, kb];

  it('finds the knowledge base by its id or folder, but offers only files spaces', () => {
    for (const named of ['sp-kb', 'kb-team-research']) {
      const here = spaceInView(i18n.t, listed, named);
      expect(here.space).toBe(kb);
      expect(here.spaces).toEqual([personal, org, team]);
      expect(here.title).toBe('Research knowledge base');
    }
  });

  it('keeps the personal space as the default', () => {
    const here = spaceInView(i18n.t, [kb, personal], null);
    expect(here.space).toBe(personal);
    expect(here.several).toBe(false);
  });

  it('allows every change in a files space, and the trash and a switch where it can', () => {
    expect(spaceInView(i18n.t, listed, 'sp-t').allows).toEqual({
      change: true, trashView: true, clearRecord: true, switchSpace: true, keepsVersions: false,
    });
    const alone = spaceInView(i18n.t, [{ ...personal, manager: false }], null).allows;
    expect(alone).toEqual({ change: true, trashView: true, clearRecord: false, switchSpace: false, keepsVersions: false });
  });

  it('allows no change until the space is known', () => {
    expect(spaceInView(i18n.t, undefined, null).allows.change).toBe(false);
    expect(spaceInView(i18n.t, listed, 'sp-gone').allows.change).toBe(false);
  });

  it('allows a knowledge base no change; its trash and the versions kept are for who manages it', () => {
    const managed = spaceInView(i18n.t, listed, 'sp-kb').allows;
    expect(managed).toEqual({ change: false, trashView: true, clearRecord: false, switchSpace: false, keepsVersions: true });
    const member = spaceInView(i18n.t, [personal, { ...kb, manager: false }], 'sp-kb').allows;
    expect(member).toEqual({ change: false, trashView: false, clearRecord: false, switchSpace: false, keepsVersions: true });
  });
});

describe('findSpace', () => {
  it('takes no name as the personal space', () => {
    expect(findSpace(all, null)).toBe(personal);
  });

  it('matches a space by its id', () => {
    expect(findSpace(all, 'sp-t')).toBe(team);
    expect(findSpace(all, 'sp-o')).toBe(org);
  });

  it('matches a space by its folder, as an agent link names it', () => {
    expect(findSpace(all, 'team-research')).toBe(team);
    expect(findSpace(all, 'org')).toBe(org);
    expect(findSpace(all, 'personal')).toBe(personal);
  });

  it('finds no space for a name none answers to, nor for a bare kind of team', () => {
    expect(findSpace(all, 'team-gone')).toBeUndefined();
    expect(findSpace(all, 'team')).toBeUndefined();
  });
});

describe('the space in view', () => {
  const title = (spaces: DriveSpace[], named: string | null) => spaceInView(i18n.t, spaces, named).title;

  it('is the Drive with one space', () => {
    expect(title([personal], null)).toBe('Drive');
  });

  it('names each space once there are several', () => {
    expect(title(all, null)).toBe('Personal');
    expect(title(all, 'sp-o')).toBe('Acme');
    expect(title(all, 'sp-t')).toBe('Research');
  });
});

describe('a shared space that answers 404', () => {
  const notFound = () => Object.assign(new Error('Request failed with status code 404'), { response: { status: 404, data: {}, headers: {} } });

  it('reads the spaces again for a refused listing, and again when its change feed is refused later', async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const relists = vi.spyOn(queryClient, 'refetchQueries');
    const spacesRead = () => relists.mock.calls.filter(([filters]) => (
      JSON.stringify(filters?.queryKey) === JSON.stringify(queryKeys.drive.spaces())
    )).length;
    const here = spaceInView(i18n.t, all, 'sp-t');
    renderHookWithProviders(() => {
      useQuery({ queryKey: queryKeys.drive.list(here.ref!, ''), queryFn: () => Promise.reject(notFound()) });
      useLostSpace('sp-t', here, false);
    }, { queryClient });
    await waitFor(() => expect(spacesRead()).toBe(1));

    // The space is still listed; then the person is taken off it and the feed is refused too.
    await queryClient.prefetchQuery({ queryKey: queryKeys.drive.changes(here.ref!), queryFn: () => Promise.reject(notFound()) });
    await waitFor(() => expect(spacesRead()).toBe(2));
  });
});
