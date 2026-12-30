import { screen, waitFor } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import type { ArtifactComment } from '@/types/api';

const { read, readFile } = vi.hoisted(() => ({ read: { comments: [] as unknown[] }, readFile: vi.fn() }));
vi.mock('../../ChatAgent/utils/api/files', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../ChatAgent/utils/api/files')>()),
  readWorkspaceFile: readFile,
}));
vi.mock('@/hooks/useArtifact', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/hooks/useArtifact')>()),
  useArtifactRecord: () => ({ data: { artifact_id: 'a1' } }),
  useArtifactComments: () => ({ data: read.comments }),
}));
vi.mock('@/lib/threadLifecycle/ThreadLifecycleFeed', () => ({ ThreadLifecycleFeed: () => null }));
vi.mock('../../ChatAgent/components/PublishDialog', () => ({ default: () => null }));
vi.mock('../../ChatAgent/components/filePanel/FileBotChip', () => ({ FileBotChip: () => null }));
vi.mock('../../ChatAgent/components/viewers/html/ArtifactFrames', () => ({
  ArtifactFrames: ({ revision }: { revision: string }) => <div data-testid="frame">{revision}</div>,
}));

import OwnerArtifactView from '../OwnerArtifactView';

const answer = { messages: [{ message_id: 'm1', author: 'agent', thread_id: 'th-bot', created_at: '2099-01-01T00:00:00Z' }] } as unknown as ArtifactComment;
const metadata = { kind: 'file', access: 'owner', name: 'a.html', path: 'a.html', workspace_id: 'ws', frame_base: '/g/' } as never;

describe("a file's own page", () => {
  it('reloads the file when an agent answers on it, once the server is on its computer', async () => {
    let live!: () => void;
    readFile.mockReturnValue(new Promise<void>((resolve) => { live = resolve; }));
    const { rerender } = renderWithProviders(<OwnerArtifactView code="c" metadata={metadata} />);
    read.comments = [answer];
    rerender(<OwnerArtifactView code="c" metadata={metadata} />);
    await waitFor(() => expect(readFile).toHaveBeenCalledWith('ws', 'a.html'));
    expect(screen.getByTestId('frame')).toHaveTextContent('r0');
    live();
    await waitFor(() => expect(screen.getByTestId('frame')).toHaveTextContent('r1'));
  });
});
