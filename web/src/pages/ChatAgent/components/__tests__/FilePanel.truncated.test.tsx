/**
 * A listing the server cut short says so under the tree, with the number of
 * files it did bring, so a folder never reads as complete when it is not.
 */
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';

vi.mock('@/hooks/useWorkspace', () => ({ useWorkspace: () => ({ data: { status: 'running', name: 'ws' } }) }));
vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));
vi.mock('@/pages/ChatAgent/components/SandboxSettingsPanel', () => ({ SandboxSettingsContent: () => null }));

import FilePanel from '@/pages/ChatAgent/components/FilePanel';

const NOTE = 'Showing the first 2 files. This folder has more.';

beforeEach(() => {
  localStorage.clear();
});

describe('FilePanel listing note', () => {
  it('says the folder has more when the listing was cut', () => {
    renderWithProviders(
      <FilePanel workspaceId="ws" onClose={() => {}} files={['notes.md', 'todo.md']} filesTruncated />,
    );
    expect(screen.getByText(NOTE)).toBeInTheDocument();
  });

  it('stays silent when the listing is whole', () => {
    renderWithProviders(
      <FilePanel workspaceId="ws" onClose={() => {}} files={['notes.md', 'todo.md']} filesTruncated={false} />,
    );
    expect(screen.queryByText(NOTE)).toBeNull();
  });

  it('stays silent when the prop is not given', () => {
    renderWithProviders(<FilePanel workspaceId="ws" onClose={() => {}} files={['notes.md', 'todo.md']} />);
    expect(screen.queryByText(NOTE)).toBeNull();
  });
});
