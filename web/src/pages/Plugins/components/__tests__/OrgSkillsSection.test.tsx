import { describe, it, expect, vi, beforeEach } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import '@testing-library/jest-dom';
import React from 'react';
import { renderWithProviders } from '@/test/utils';
import { OrgSkillsSection } from '../discover/OrgSkillsSection';
import type { LibraryItem } from '@/types/orgLibrary';

const lib = vi.hoisted(() => ({
  enabled: true,
  items: [] as LibraryItem[],
  mutate: vi.fn(),
  remove: vi.fn(),
}));

vi.mock('@/hooks/useOrgLibrary', () => ({
  useLibraryEnabled: () => lib.enabled,
  useLibrary: () => ({
    data: { pages: [{ items: lib.items, next_cursor: null, can_publish: true }] },
    hasNextPage: false,
    isFetchingNextPage: false,
    isFetchNextPageError: false,
    fetchNextPage: vi.fn(),
  }),
  useInstallFromLibrary: () => ({ mutate: lib.mutate, isPending: false }),
  useRemoveFromLibrary: () => ({ mutate: lib.remove, isPending: false }),
}));

vi.mock('@/components/ui/use-toast', () => ({ toast: vi.fn() }));

function item(overrides: Partial<LibraryItem>): LibraryItem {
  return {
    item_id: 'i1',
    kind: 'skill',
    title: 'DCF model',
    summary: 'Discounted cash flow',
    publisher_name: 'Ada',
    mine: false,
    audience: 'organization',
    published_at: new Date().toISOString(),
    updated_at: new Date().toISOString(),
    skill_name: 'dcf',
    installed: false,
    update_available: false,
    ...overrides,
  };
}

describe('OrgSkillsSection', () => {
  beforeEach(() => {
    lib.enabled = true;
    lib.items = [item({}), item({ item_id: 'i2', title: 'Comps', installed: true })];
    lib.mutate.mockReset();
    lib.remove.mockReset();
  });

  it('offers Remove only on skills the viewer shared, and removes after a confirm', async () => {
    lib.items = [item({ item_id: 'mine', title: 'My model', mine: true }), item({ item_id: 'theirs', title: 'Their model' })];
    renderWithProviders(<OrgSkillsSection />);
    expect(screen.queryByRole('button', { name: 'Actions for Their model' })).toBeNull();
    await userEvent.click(screen.getByRole('button', { name: 'Actions for My model' }));
    await userEvent.click(await screen.findByRole('menuitem', { name: 'Remove from organization' }));
    expect(screen.getByText(/Anyone who installed it keeps their copy/)).toBeInTheDocument();
    expect(lib.remove).not.toHaveBeenCalled();
    await userEvent.click(screen.getByRole('button', { name: 'Remove from organization' }));
    expect(lib.remove.mock.calls[0][0]).toBe('mine');
  });

  it('backs out of a remove on Cancel', async () => {
    lib.items = [item({ item_id: 'mine', title: 'My model', mine: true })];
    renderWithProviders(<OrgSkillsSection />);
    await userEvent.click(screen.getByRole('button', { name: 'Actions for My model' }));
    await userEvent.click(await screen.findByRole('menuitem', { name: 'Remove from organization' }));
    await userEvent.click(screen.getByRole('button', { name: 'Cancel' }));
    expect(screen.queryByText(/keeps their copy/)).toBeNull();
    expect(lib.remove).not.toHaveBeenCalled();
  });

  it('renders nothing when the library is off', () => {
    lib.enabled = false;
    const { container } = renderWithProviders(<OrgSkillsSection />);
    expect(container).toBeEmptyDOMElement();
  });

  it('lists the skills with their state', () => {
    renderWithProviders(<OrgSkillsSection />);
    expect(screen.getByText('From your organization')).toBeInTheDocument();
    expect(screen.getByText('DCF model')).toBeInTheDocument();
    expect(screen.getAllByText(/Published by Ada/)).toHaveLength(2);
    expect(screen.getByTestId('org-skill-i2')).toHaveTextContent('Comps');
    expect(screen.getAllByRole('img', { name: 'Installed' })).toHaveLength(1);
  });

  it('installs, and offers Update when the library has a newer copy', async () => {
    lib.items = [item({}), item({ item_id: 'i2', title: 'Comps', installed: true, update_available: true })];
    renderWithProviders(<OrgSkillsSection />);
    expect(screen.getByRole('button', { name: 'Update' })).toBeInTheDocument();
    await userEvent.click(screen.getByRole('button', { name: 'Install' }));
    expect(lib.mutate).toHaveBeenCalledWith('i1', expect.any(Object));
  });
});
