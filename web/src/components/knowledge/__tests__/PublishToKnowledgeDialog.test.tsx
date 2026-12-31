import { afterEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { DriveSpace } from '@/types/drive';
import type { KnowledgeEntry, KnowledgePublishedIn, KnowledgeTarget } from '@/types/knowledge';
import PublishToKnowledgeDialog from '../PublishToKnowledgeDialog';

const state: {
  spaces: DriveSpace[];
  /** What the target was published as; undefined while it is read, null once the read failed. */
  publishedAs: KnowledgePublishedIn[] | undefined | null;
  /** The base's newest entries, by base. */
  listed: Record<string, KnowledgeEntry[]>;
} = { spaces: [], publishedAs: [], listed: {} };
const mutate = vi.fn();

vi.mock('@/hooks/useKnowledge', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useKnowledge')>()),
  useKnowledgeBases: () => ({ bases: state.spaces, isSuccess: true, isError: false }),
  usePublishedAs: () => ({
    data: state.publishedAs ?? undefined,
    isPending: state.publishedAs === undefined,
    isError: state.publishedAs === null,
  }),
  useKnowledgeLookup: (base: string | null) => ({
    data: base && state.listed[base] ? { entries: state.listed[base], next_cursor: null } : undefined,
    isError: false,
  }),
  usePublishToKnowledge: () => ({ mutate, isPending: false }),
}));

const usage = { bytes: 0, entries: 0, max_bytes: null, pool_bytes: null, max_entries: 1, max_file_bytes: 1 };
const space = (id: string, over: Partial<DriveSpace> = {}): DriveSpace => ({
  id, kind: 'team', name: id, folder: `kb-team-${id}`, team_id: id, can_publish: true, manager: false,
  created_at: '2026-11-01T00:00:00Z', usage, change_seq: 0, trash_days: 14, purpose: 'knowledge', ...over,
});

const entry = (over: Partial<KnowledgeEntry> = {}): KnowledgeEntry => ({
  root_entry_id: 'root-1', path: 'Q3 notes.md', kind: 'file', memo: false, title: 'Q3 notes', summary: 'Quarter in review',
  publisher_id: 'u-1', publisher_name: 'Mia', yours: true, may_change: true, seq: 2,
  published_at: '2026-11-01T00:00:00Z', first_published_at: '2026-10-01T00:00:00Z',
  source: { kind: 'drive', space_id: 'sp', entry_id: 'f-1', path: 'Q3 notes.md' }, source_changed: false, ...over,
});

const publishedIn = (base: string, entries: KnowledgeEntry[]): KnowledgePublishedIn[] => [
  { space_id: base, folder: `kb-team-${base}`, name: base, entries },
];

const target: KnowledgeTarget = { kind: 'drive', space: 'personal', path: 'Q3 notes.md', entryId: 'f-1', name: 'Q3 notes.md', entryKind: 'file' };

function renderDialog(t: KnowledgeTarget = target) {
  return renderWithProviders(<PublishToKnowledgeDialog target={t} onClose={vi.fn()} />);
}

afterEach(() => {
  state.spaces = [];
  state.publishedAs = [];
  state.listed = {};
  mutate.mockReset();
});

describe('PublishToKnowledgeDialog', () => {
  it('lists only the bases the person can publish to', () => {
    state.spaces = [space('alpha'), space('beta', { can_publish: false }), space('org', { kind: 'org', name: 'Northfield', can_publish: true })];
    renderDialog();
    const options = screen.getByLabelText('Knowledge base').querySelectorAll('option');
    expect([...options].map((o) => o.textContent)).toEqual(['alpha', 'Organization']);
  });

  it('starts a Drive file\'s title from its name without the extension', () => {
    state.spaces = [space('alpha')];
    renderDialog();
    expect(screen.getByLabelText('Title')).toHaveValue('Q3 notes');
    expect(screen.queryByLabelText('What changed')).toBeNull();
    expect(screen.getByRole('button', { name: 'Publish' })).toBeEnabled();
  });

  it('defaults to an update of the entry the target was published as, and submits it', () => {
    state.spaces = [space('alpha')];
    state.publishedAs = publishedIn('alpha', [entry()]);
    renderDialog();
    expect(screen.getByLabelText('Publish as')).toHaveValue('root-1');
    expect(screen.getByLabelText('Title')).toHaveValue('Q3 notes');
    expect(screen.getByLabelText('Summary')).toHaveValue('Quarter in review');
    fireEvent.change(screen.getByLabelText('What changed'), { target: { value: 'Added the outlook' } });
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(mutate).toHaveBeenCalledTimes(1);
    expect(mutate.mock.calls[0][0]).toEqual({
      space: 'alpha',
      body: {
        source: { kind: 'drive', space: 'personal', path: 'Q3 notes.md', entry_id: 'f-1' },
        title: 'Q3 notes', summary: 'Quarter in review', entry: 'root-1', note: 'Added the outlook',
      },
    });
  });

  it('offers the other entries the person may change after what it was published as, each once', () => {
    state.spaces = [space('alpha', { manager: true })];
    const match = entry();
    const theirs = entry({ root_entry_id: 'root-2', path: 'Outlook.md', title: 'Outlook', yours: false, publisher_name: 'Ana' });
    const closed = entry({ root_entry_id: 'root-3', title: 'Closed', yours: false, may_change: false });
    state.publishedAs = publishedIn('alpha', [match]);
    state.listed = { alpha: [theirs, closed, match] };
    renderDialog();
    const as = screen.getByLabelText('Publish as');
    expect([...as.querySelectorAll('option')].map((o) => o.textContent)).toEqual([
      'A new entry', 'An update of Q3 notes', 'An update of Outlook',
    ]);
    // What it was published as stays the start; another member's entry is a choice.
    expect(as).toHaveValue('root-1');
    fireEvent.change(as, { target: { value: 'root-2' } });
    expect(screen.getByLabelText('Title')).toHaveValue('Outlook');
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(mutate.mock.calls[0][0].body).toMatchObject({ source: { kind: 'drive', space: 'personal', path: 'Q3 notes.md' }, entry: 'root-2' });
  });

  it('keeps sending the picked update once a refetch no longer lists it, so no second entry is made', () => {
    state.spaces = [space('alpha', { manager: true })];
    const match = entry();
    const theirs = entry({ root_entry_id: 'root-2', path: 'Outlook.md', title: 'Outlook', yours: false, publisher_name: 'Ana' });
    state.publishedAs = publishedIn('alpha', [match]);
    state.listed = { alpha: [theirs, match] };
    const view = renderDialog();
    fireEvent.change(screen.getByLabelText('Publish as'), { target: { value: 'root-2' } });
    // Another member unpublished it meanwhile: the lookup comes back without it.
    state.listed = { alpha: [match] };
    view.rerender(<PublishToKnowledgeDialog target={target} onClose={vi.fn()} />);
    expect(screen.getByLabelText('Publish as')).toHaveValue('root-2');
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(mutate.mock.calls[0][0].body).toMatchObject({ entry: 'root-2' });
  });

  it('keeps a picked update once a refetch leaves no other entry to choose', () => {
    state.spaces = [space('alpha', { manager: true })];
    const theirs = entry({ root_entry_id: 'root-2', path: 'Outlook.md', title: 'Outlook', yours: false });
    state.listed = { alpha: [theirs] };
    const view = renderDialog();
    fireEvent.change(screen.getByLabelText('Publish as'), { target: { value: 'root-2' } });
    state.listed = { alpha: [] };
    view.rerender(<PublishToKnowledgeDialog target={target} onClose={vi.fn()} />);
    const as = screen.getByLabelText('Publish as');
    expect(as).toHaveValue('root-2');
    expect([...as.querySelectorAll('option')].map((o) => o.textContent)).toEqual(['A new entry', 'An update of Outlook']);
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(mutate.mock.calls[0][0].body).toMatchObject({ entry: 'root-2' });
  });

  it('keeps the update it started on once a refetch no longer finds what it was published as', () => {
    state.spaces = [space('alpha', { manager: true })];
    state.publishedAs = publishedIn('alpha', [entry()]);
    state.listed = { alpha: [entry()] };
    const view = renderDialog();
    expect(screen.getByLabelText('Publish as')).toHaveValue('root-1');
    // Another member unpublished it meanwhile: neither read finds it now.
    state.publishedAs = [];
    state.listed = { alpha: [] };
    view.rerender(<PublishToKnowledgeDialog target={target} onClose={vi.fn()} />);
    // Still shown as the update, with the choice of a new entry instead.
    const as = screen.getByLabelText('Publish as');
    expect(as).toHaveValue('root-1');
    expect([...as.querySelectorAll('option')].map((o) => o.textContent)).toEqual(['A new entry', 'An update of Q3 notes']);
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(mutate.mock.calls[0][0].body).toMatchObject({ entry: 'root-1' });
  });

  it('sends a new entry when the person chose one, whatever it was published as', () => {
    state.spaces = [space('alpha', { manager: true })];
    state.publishedAs = publishedIn('alpha', [entry()]);
    state.listed = { alpha: [entry()] };
    renderDialog();
    fireEvent.change(screen.getByLabelText('Publish as'), { target: { value: '' } });
    fireEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(mutate.mock.calls[0][0].body.entry).toBeUndefined();
  });

  it('starts a new entry, offering the entries the person may change, when it was published nowhere', () => {
    state.spaces = [space('alpha')];
    state.listed = { alpha: [entry({ root_entry_id: 'root-2', title: 'Outlook' })] };
    renderDialog();
    expect(screen.getByLabelText('Publish as')).toHaveValue('');
    expect(screen.getByRole('button', { name: 'Publish' })).toBeEnabled();
  });

  it('points a taken name to its entry under Publish as when the person may change it', () => {
    state.spaces = [space('alpha')];
    state.listed = { alpha: [entry({ root_entry_id: 'root-2', path: 'Q3 notes', title: 'Old notes' })] };
    mutate.mockImplementation((_vars, opts: { onError: (e: unknown) => void }) =>
      opts.onError({ response: { status: 409, data: { detail: { type: 'exists', path: 'q3 notes' } } } }));
    renderDialog();
    fireEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(screen.getByRole('alert')).toHaveTextContent(/Old notes already has this name.*Pick it under Publish as/);
  });

  it('clears the refusal once the person picks the update it pointed to', () => {
    state.spaces = [space('alpha')];
    state.listed = { alpha: [entry({ root_entry_id: 'root-2', path: 'Q3 notes', title: 'Old notes' })] };
    mutate.mockImplementation((_vars, opts: { onError: (e: unknown) => void }) =>
      opts.onError({ response: { status: 409, data: { detail: { type: 'exists', path: 'q3 notes' } } } }));
    renderDialog();
    fireEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(screen.getByRole('alert')).toBeInTheDocument();
    fireEvent.change(screen.getByLabelText('Publish as'), { target: { value: 'root-2' } });
    expect(screen.queryByRole('alert')).toBeNull();
  });

  it('stays on the base it started on when a refetch no longer finds what it was published as there', () => {
    state.spaces = [space('alpha'), space('beta', { manager: true })];
    state.publishedAs = publishedIn('beta', [entry()]);
    state.listed = { beta: [entry()] };
    const view = renderDialog();
    expect(screen.getByLabelText('Knowledge base')).toHaveValue('beta');
    // Another member unpublished it meanwhile.
    state.publishedAs = [];
    state.listed = { beta: [] };
    view.rerender(<PublishToKnowledgeDialog target={target} onClose={vi.fn()} />);
    expect(screen.getByLabelText('Knowledge base')).toHaveValue('beta');
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(mutate.mock.calls[0][0]).toMatchObject({ space: 'beta', body: { entry: 'root-1' } });
  });

  it('holds an update whose base is no longer offered rather than sending it to another', () => {
    state.spaces = [space('alpha'), space('beta')];
    const view = renderWithProviders(<PublishToKnowledgeDialog update={{ space: 'beta', entry: entry() }} onClose={vi.fn()} />);
    state.spaces = [space('alpha')];
    view.rerender(<PublishToKnowledgeDialog update={{ space: 'beta', entry: entry() }} onClose={vi.fn()} />);
    expect(screen.getByRole('alert')).toHaveTextContent(/no longer available/);
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(mutate).not.toHaveBeenCalled();
  });

  it("matches a taken name by the server's name rules: full case folding and NFC", () => {
    state.spaces = [space('alpha')];
    state.listed = { alpha: [entry({ root_entry_id: 'root-2', path: 'Stra\u00dfe', title: 'Old notes' })] };
    mutate.mockImplementation((_vars, opts: { onError: (e: unknown) => void }) =>
      opts.onError({ response: { status: 409, data: { detail: { type: 'exists', path: 'STRASSE' } } } }));
    renderDialog();
    fireEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(screen.getByRole('alert')).toHaveTextContent(/Old notes already has this name/);
  });

  it('starts a long name as a title the server takes', () => {
    state.spaces = [space('alpha')];
    renderDialog({ ...target, name: `${'a'.repeat(250)}.md` });
    expect(screen.getByLabelText('Title')).toHaveValue('a'.repeat(200));
  });

  it('asks only for a rename when the taken name is an entry the person may not change', () => {
    state.spaces = [space('alpha')];
    mutate.mockImplementation((_vars, opts: { onError: (e: unknown) => void }) =>
      opts.onError({ response: { status: 409, data: { detail: { type: 'exists', path: 'Q3 notes' } } } }));
    renderDialog();
    fireEvent.click(screen.getByRole('button', { name: 'Publish' }));
    expect(screen.getByRole('alert')).toHaveTextContent('The knowledge base already has an entry by this name. Rename what you publish.');
  });

  it('says so and does not publish when what it was published as could not be read', () => {
    state.spaces = [space('alpha')];
    state.publishedAs = null;
    renderDialog();
    expect(screen.getByRole('alert')).toHaveTextContent(/Couldn't check what this was published as/);
    expect(screen.getByRole('button', { name: 'Publish' })).toBeDisabled();
  });

  it('starts on a base it was published to only where the person may publish', () => {
    state.spaces = [space('alpha'), space('beta', { can_publish: false })];
    state.publishedAs = publishedIn('beta', [entry()]);
    renderDialog();
    expect(screen.getByLabelText('Knowledge base')).toHaveValue('alpha');
    expect(screen.queryByLabelText('Publish as')).toBeNull();
  });

  it('does not offer to update an entry the person may not change', () => {
    state.spaces = [space('alpha')];
    state.publishedAs = publishedIn('alpha', [entry({ may_change: false })]);
    renderDialog();
    expect(screen.queryByLabelText('Publish as')).toBeNull();
    expect(screen.getByRole('button', { name: 'Publish' })).toBeInTheDocument();
  });

  it('sends an update opened on an entry from the entry, with no source', () => {
    state.spaces = [space('alpha', { can_publish: false })];
    renderWithProviders(<PublishToKnowledgeDialog update={{ space: 'alpha', entry: entry() }} onClose={vi.fn()} />);
    // The base it lives in is kept, though the person may no longer publish new entries there, and is fixed.
    expect(screen.getByLabelText('Knowledge base')).toBeDisabled();
    expect(screen.queryByLabelText('Publish as')).toBeNull();
    expect(screen.getByLabelText('Title')).toHaveValue('Q3 notes');
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(mutate.mock.calls[0][0]).toEqual({
      space: 'alpha',
      body: { title: 'Q3 notes', summary: 'Quarter in review', entry: 'root-1' },
    });
  });

  it('does not send a new entry while what the target was published as is still being read', () => {
    state.spaces = [space('alpha')];
    state.publishedAs = undefined;
    renderDialog();
    expect(screen.getByRole('button', { name: 'Publish' })).toBeDisabled();
  });

  it('says why a publish was refused, as an update when it was one', () => {
    state.spaces = [space('alpha')];
    state.publishedAs = publishedIn('alpha', [entry()]);
    mutate.mockImplementation((_vars, opts: { onError: (e: unknown) => void }) =>
      opts.onError({ response: { status: 403, data: { detail: { type: 'forbidden' } } } }));
    renderDialog();
    fireEvent.click(screen.getByRole('button', { name: 'Publish update' }));
    expect(screen.getByRole('alert')).toHaveTextContent(/Only whoever published this entry/);
  });

  it('says there is nowhere to publish when no base takes it', () => {
    state.spaces = [space('alpha', { can_publish: false })];
    renderDialog();
    expect(screen.getByText('There is no knowledge base you can publish to.')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Publish' })).toBeNull();
  });
});
