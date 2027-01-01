import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { beforeEach, expect, it, vi } from 'vitest';
import { getSpaces, listEntries } from '@/api/drive';
import { getPublishedAs, listKnowledgeEntries, publishToKnowledge } from '@/api/knowledge';
import { renderWithProviders } from '@/test/utils';
import type { DriveEntry, DriveSpace } from '@/types/drive';
import PublishToKnowledgeDialog from '../PublishToKnowledgeDialog';

/** A knowledge base's own Publish: the person picks from their Drive, then publishes into the base they were in. */

vi.mock('@/api/drive', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/drive')>()),
  getSpaces: vi.fn(),
  listEntries: vi.fn(),
}));
vi.mock('@/api/knowledge', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/knowledge')>()),
  listKnowledgeEntries: vi.fn(),
  getPublishedAs: vi.fn(),
  publishToKnowledge: vi.fn(),
}));

const space = (id: string, over: Partial<DriveSpace>) => ({
  id, kind: 'org', name: 'Northwind', folder: id, team_id: null, can_publish: true, manager: true, purpose: 'knowledge',
  created_at: '2026-11-01T00:00:00Z', change_seq: 0, trash_days: 14,
  usage: { bytes: 0, entries: 0, max_bytes: 1, pool_bytes: null, max_entries: 1, max_file_bytes: 1 }, ...over,
}) as DriveSpace;
const item = (path: string, kind: 'file' | 'folder') => ({
  id: `e-${path}`, path, name: path.split('/').at(-1), kind, size: 1, sha256: null, content_type: null, is_text: true, version: 1,
  created_at: '2026-11-01T00:00:00Z', modified_at: '2026-11-01T00:00:00Z', modified_by: { kind: 'person', yours: true }, deleted_at: null, memo: null, undo_until: null,
}) as unknown as DriveEntry;

beforeEach(() => {
  vi.mocked(getSpaces).mockResolvedValue([
    space('personal', { kind: 'personal', name: null, purpose: 'files', can_publish: false }),
    space('kb-first', { kind: 'team', name: 'Desk' }),
    space('kb-org', {}),
  ] as never);
  vi.mocked(listEntries).mockImplementation(async (_space, dir) => (
    dir ? [item('Research/Q4 notes.md', 'file')] : [item('Research', 'folder'), item('Pricing.xlsx', 'file')]
  ) as never);
  vi.mocked(listKnowledgeEntries).mockResolvedValue({ entries: [], next_cursor: null } as never);
  vi.mocked(getPublishedAs).mockResolvedValue([] as never);
});

it('walks into a folder, publishes what is picked into the base it was opened from, and can go back', async () => {
  renderWithProviders(<PublishToKnowledgeDialog into="kb-org" onClose={vi.fn()} />);
  const next = await screen.findByRole('button', { name: 'Continue' });
  expect(next).toBeDisabled();

  fireEvent.click(await screen.findByRole('option', { name: /Research/ }));
  // A folder can be published itself.
  expect(next).toBeEnabled();
  fireEvent.click(await screen.findByRole('option', { name: /Q4 notes/ }));
  fireEvent.click(next);

  expect(await screen.findByRole('heading', { name: /Q4 notes\.md/ })).toBeInTheDocument();
  expect(await screen.findByDisplayValue('Q4 notes')).toBeInTheDocument();
  expect(screen.getAllByRole('combobox')[0]).toHaveValue('kb-org');

  fireEvent.click(screen.getByRole('button', { name: 'Back' }));
  expect(await screen.findByRole('button', { name: 'Continue' })).toBeInTheDocument();
});

it('reads a listing that failed again, without closing', async () => {
  const answers = vi.mocked(listEntries).getMockImplementation()!;
  vi.mocked(listEntries).mockRejectedValue(new Error('offline'));
  renderWithProviders(<PublishToKnowledgeDialog into="kb-org" onClose={vi.fn()} />);
  const retry = within(await screen.findByRole('alert', {}, { timeout: 4000 })).getByRole('button', { name: 'Retry' });
  vi.mocked(listEntries).mockImplementation(answers);
  fireEvent.click(retry);
  expect(await screen.findByRole('option', { name: /Pricing/ })).toBeInTheDocument();
  expect(screen.queryByRole('alert')).not.toBeInTheDocument();
});

it('names the item picked, and never moves the publish to a base nobody chose', async () => {
  vi.mocked(getSpaces).mockResolvedValue([
    space('personal', { kind: 'personal', name: null, purpose: 'files', can_publish: false }),
    space('kb-first', { kind: 'team', name: 'Desk' }),
    space('kb-org', { can_publish: false }),
  ] as never);
  vi.mocked(publishToKnowledge).mockReturnValue(new Promise(() => {}));
  renderWithProviders(<PublishToKnowledgeDialog into="kb-org" onClose={vi.fn()} />);
  fireEvent.click(await screen.findByRole('option', { name: /Pricing/ }));
  fireEvent.click(screen.getByRole('button', { name: 'Continue' }));

  expect(await screen.findByRole('alert')).toHaveTextContent(/no longer available/);
  expect(screen.getByRole('button', { name: 'Publish' })).toBeDisabled();
  fireEvent.change(screen.getAllByRole('combobox')[0], { target: { value: 'kb-first' } });
  fireEvent.click(await screen.findByRole('button', { name: 'Publish' }));
  await waitFor(() => expect(publishToKnowledge).toHaveBeenCalledWith('kb-first', expect.objectContaining({
    source: { kind: 'drive', space: 'personal', path: 'Pricing.xlsx', entry_id: 'e-Pricing.xlsx' },
  })));
});
