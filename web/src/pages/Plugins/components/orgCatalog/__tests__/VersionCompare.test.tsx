import { describe, expect, it, vi } from 'vitest';
import { screen, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import type { CatalogFileChange } from '@/types/orgCatalog';
import { VersionCompare } from '../VersionCompare';
import { detail } from './fixtures';

const none = { diff: null, omitted: null, mode: null } as const;
const files: CatalogFileChange[] = [
  { ...none, path: 'SKILL.md', change: 'changed', diff: '--- v1/SKILL.md\n+++ v2/SKILL.md\n@@ -1 +1 @@\n-a\n+b\n' },
  { ...none, path: 'empty.md', change: 'added', diff: '' },
  { ...none, path: 'logo.png', change: 'added', omitted: 'binary' },
  { ...none, path: 'big.csv', change: 'removed', omitted: 'too_large' },
  { ...none, path: 'run.sh', change: 'changed', diff: '', mode: '+x' },
  { ...none, path: 'later.md', change: 'changed', omitted: 'encrypted' },
];

vi.mock('@/hooks/useOrgCatalog', () => ({
  useOrgCatalogDiff: () => ({ data: files, isLoading: false, isError: false }),
}));

const row = (path: string) => screen.getByText(path, { selector: 'code' }).closest('details')!;

describe('VersionCompare', () => {
  it('shows each file collapsible, the changed ones open, and says why one has no diff', () => {
    renderWithProviders(<VersionCompare item={detail()} pair={{ from: 1, to: 2 }} onChange={vi.fn()} />);

    expect(row('SKILL.md').open).toBe(true);
    expect(within(row('SKILL.md')).getByText('+b')).toHaveClass('is-add');
    expect(row('empty.md').open).toBe(false);
    expect(within(row('empty.md')).getByText('An empty file.')).toBeInTheDocument();
    expect(within(row('logo.png')).getByText('Not text, so no line-by-line view.')).toBeInTheDocument();
    expect(within(row('big.csv')).getByText('Too large to show here.')).toBeInTheDocument();
  });

  it('says when only the executable bit changed, and words a reason this build does not know', () => {
    renderWithProviders(<VersionCompare item={detail()} pair={{ from: 1, to: 2 }} onChange={vi.fn()} />);

    expect(within(row('run.sh')).getByText('Now executable')).toBeInTheDocument();
    expect(within(row('run.sh')).getByText('The text is unchanged.')).toBeInTheDocument();
    expect(within(row('later.md')).getByText('Not shown line by line.')).toBeInTheDocument();
  });
});
