/**
 * A catalog publish or make-live held for the user's OK shows what changes
 * in each file: collapsible, honest about a file it cannot show, and saying
 * when only a file's executable bit changed.
 */
import { describe, expect, it, vi } from 'vitest';
import { screen, within } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { CliApproval } from '@/api/cliApprovals';
import type { CatalogFileChange } from '@/types/orgCatalog';

vi.mock('@/hooks/useAutoApprove', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/hooks/useAutoApprove')>();
  return { AUTO_APPROVE: actual.AUTO_APPROVE, useApproveAlways: () => ({ approveAlways: vi.fn(), saving: false }) };
});

import CliApprovalDialog from '../CliApprovalDialog';

const SKILL: CatalogFileChange = {
  path: 'SKILL.md',
  change: 'changed',
  diff: '--- v3/SKILL.md\n+++ new/SKILL.md\n@@ -1 +1 @@\n-old line\n+new line\n',
  omitted: null,
  mode: null,
};

const file = (path: string, over: Partial<CatalogFileChange>): CatalogFileChange => ({
  path,
  change: 'added',
  diff: null,
  omitted: null,
  mode: null,
  ...over,
});

function publish(details: Record<string, unknown>): CliApproval {
  return {
    approval_id: 'ap-1',
    status: 'pending',
    action: 'catalog_change',
    target: { id: 's-1', name: 'Earnings' },
    details: { kind: 'publish', new: false, draft: false, note: '', replaces_draft: null, audience: null, diff: [], ...details },
    requester: { kind: 'command', thread_id: null, thread_title: null, workspace_id: null, workspace_name: null, computer_name: 'My Mac' },
    created_at: '2026-12-17T00:00:00Z',
    expires_at: '2026-12-17T00:30:00Z',
  } as unknown as CliApproval;
}

function show(a: CliApproval) {
  renderWithProviders(<CliApprovalDialog approval={a} more={0} now={Date.parse('2026-12-17T00:00:00Z')} onDismiss={vi.fn()} onAnswer={vi.fn()} />);
  return screen.getByRole('dialog');
}

const fileRow = (path: string) => screen.getByText(path, { selector: 'code' }).closest('details')!;

describe('CatalogDiff in the approval dialog', () => {
  it('lists each file with its diff and opens the changed ones', () => {
    const files: CatalogFileChange[] = [
      SKILL,
      file('extra.md', { diff: '--- v3/extra.md\n+++ new/extra.md\n@@ -0,0 +1 @@\n+x\n' }),
      file('old.md', { change: 'removed', diff: '--- v3/old.md\n+++ new/old.md\n@@ -1 +0,0 @@\n-gone\n' }),
    ];
    const dialog = show(publish({ diff: files }));

    expect(within(dialog).getByText('Changes to the files')).toBeInTheDocument();
    expect(fileRow('SKILL.md').open).toBe(true);
    expect(fileRow('extra.md').open).toBe(false);
    expect(fileRow('old.md').open).toBe(false);
    expect(within(fileRow('SKILL.md')).getByText('+new line')).toHaveClass('is-add');
    expect(within(fileRow('SKILL.md')).getByText('-old line')).toHaveClass('is-del');
    // A diff gets the width its lines need.
    expect(dialog.className).toContain('sm:max-w-2xl');
  });

  it('opens the first file with a diff when none changed, as for a new skill', () => {
    show(publish({
      new: true,
      diff: [
        file('SKILL.md', { diff: '--- none/SKILL.md\n+++ new/SKILL.md\n@@ -0,0 +1 @@\n+hi\n' }),
        file('logo.png', { omitted: 'binary' }),
      ],
    }));

    expect(fileRow('SKILL.md').open).toBe(true);
    expect(fileRow('logo.png').open).toBe(false);
  });

  it('says why a file has no diff and counts them above the list', () => {
    const dialog = show(publish({
      diff: [
        SKILL,
        file('big.csv', { omitted: 'too_large' }),
        file('logo.png', { omitted: 'binary' }),
        file('notes.md', { change: 'changed', omitted: 'cap' }),
        file('empty.md', { diff: '' }),
        file('later.md', { change: 'changed', omitted: 'encrypted' }),
      ],
    }));

    expect(within(dialog).getByText('4 files are not shown line by line.')).toBeInTheDocument();
    expect(within(fileRow('big.csv')).getByText('Too large to show here.')).toBeInTheDocument();
    expect(within(fileRow('logo.png')).getByText('Not text, so no line-by-line view.')).toBeInTheDocument();
    expect(within(fileRow('notes.md')).getByText('Not shown: this request has room for only part of the changes.')).toBeInTheDocument();
    expect(within(fileRow('empty.md')).getByText('An empty file.')).toBeInTheDocument();
    // A reason from a newer server still reads as a sentence, never as a key.
    expect(within(fileRow('later.md')).getByText('Not shown line by line.')).toBeInTheDocument();
  });

  it('says when only the executable bit changed, and shows a changed bit beside the path', () => {
    show(publish({
      diff: [
        file('run.sh', { change: 'changed', diff: '', mode: '+x' }),
        file('old.sh', { change: 'changed', diff: '--- v3/old.sh\n+++ new/old.sh\n@@ -1 +1 @@\n-a\n+b\n', mode: '-x' }),
        file('new.sh', { diff: '', mode: '+x' }),
      ],
    }));

    expect(within(fileRow('run.sh')).getByText('Now executable')).toBeInTheDocument();
    expect(within(fileRow('run.sh')).getByText('The text is unchanged.')).toBeInTheDocument();
    expect(within(fileRow('old.sh')).getByText('No longer executable')).toBeInTheDocument();
    expect(within(fileRow('old.sh')).getByText('+b')).toHaveClass('is-add');
    // An added file's empty diff is an empty file, executable or not.
    expect(within(fileRow('new.sh')).getByText('An empty file.')).toBeInTheDocument();
  });

  it('says so when no file changes', () => {
    const dialog = show(publish({ diff: [] }));

    expect(within(dialog).getByText('No file changes.')).toBeInTheDocument();
  });
});
