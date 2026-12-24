import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { DriveEntry } from '@/types/drive';
import { DriveList } from '../components/DriveList';
import { DriveContext, type DriveContextValue } from '../driveContext';
import type { DriveActions } from '../useDriveActions';
import { askStub, knowledgeHere, personalHere } from './spaceFixture';

const state = { canPublish: true };

vi.mock('@/hooks/useKnowledge', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useKnowledge')>()),
  useCanPublishKnowledge: () => state.canPublish,
}));

const file = (name: string): DriveEntry => ({
  id: name, path: name, name, kind: 'file', size: 1, sha256: 'a'.repeat(64), content_type: null, is_text: true, version: 1,
  created_at: '2026-11-01T00:00:00Z', modified_at: '2026-11-01T00:00:00Z', modified_by: null, deleted_at: null, memo: null, undo_until: null,
});

async function openMenu(readOnly: boolean, entry: DriveEntry) {
  const ask = askStub();
  const ctx = {
    here: readOnly ? knowledgeHere() : personalHere(), actions: { moveInto: vi.fn(), pending: {} } as unknown as DriveActions, go: vi.fn(), open: vi.fn(),
    trash: vi.fn(), leaveEditor: vi.fn(), back: vi.fn(), backTo: 'folder' as const, openRoute: vi.fn(), showView: vi.fn(), host: 'page' as const, fileCrumbs: false, ask,
  } as DriveContextValue;
  renderWithProviders(
    <DriveContext value={ctx}>
      <DriveList dir="" entries={[entry]} loading={false} error={null} openPath={null} compact={false} upload={vi.fn()} onRetry={vi.fn()} />
    </DriveContext>,
  );
  fireEvent.pointerDown(screen.getByRole('button', { name: `More for ${entry.name}` }), { button: 0, ctrlKey: false });
  await screen.findAllByRole('menuitem');
  return ask;
}

afterEach(() => {
  state.canPublish = true;
});

describe('Drive row menu: Publish to knowledge base', () => {
  it('is offered to someone who can publish, and asks to publish the entry', async () => {
    const entry = file('Report.md');
    const ask = await openMenu(false, entry);
    fireEvent.click(screen.getByRole('menuitem', { name: 'Publish to knowledge base' }));
    expect(ask.publish).toHaveBeenCalledWith(entry);
  });

  it('is left out when the person can publish nowhere', async () => {
    state.canPublish = false;
    await openMenu(false, file('Report.md'));
    expect(screen.queryByRole('menuitem', { name: 'Publish to knowledge base' })).toBeNull();
  });

  it('is left out of a read-only space', async () => {
    await openMenu(true, file('Report.md'));
    expect(screen.queryByRole('menuitem', { name: 'Publish to knowledge base' })).toBeNull();
  });
});
