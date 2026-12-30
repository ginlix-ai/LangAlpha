/** What the tree says when its type or folder filter leaves nothing, in the reader's language. */
import { act, fireEvent, screen } from '@testing-library/react';
import i18n from 'i18next';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';

vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { status: 'running', name: 'ws' } }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

import FilePanel from '@/pages/ChatAgent/components/FilePanel';

const panel = (files: string[], scope?: string) => (
  <FilePanel workspaceId="ws" threadId="thread-1" onClose={() => {}} files={files}
    target={scope ? { kind: 'file', dir: scope, seq: 1 } : null} />
);

beforeEach(() => { localStorage.clear(); });
afterEach(() => act(async () => { await i18n.changeLanguage('en-US'); }));

it('names the type the way its filter button does', async () => {
  const { rerender } = renderWithProviders(panel(['notes.md', 'prices.csv']));
  fireEvent.click(await screen.findByRole('button', { name: 'Docs' }));
  rerender(panel(['model.py', 'prices.csv']));
  expect(await screen.findByText('No docs files')).toBeInTheDocument();
  await act(async () => { await i18n.changeLanguage('zh-CN'); });
  expect(screen.getByText('没有文档类文件')).toBeInTheDocument();
});

it('names no type when a folder, not a type, left nothing', async () => {
  renderWithProviders(panel(['notes.md', 'prices.csv'], 'reports'));
  expect(await screen.findByText('No files match')).toBeInTheDocument();
});
