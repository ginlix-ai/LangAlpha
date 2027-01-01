/**
 * Shared module shapes for the suites that mount the real FilePanel over a
 * mocked api barrel. Each test file still declares its own `vi.mock` calls
 * (vitest hoists mocks per file) and delegates the shapes here. Nothing here
 * imports FilePanel or a mocked module.
 */
import { vi } from 'vitest';

/** The api barrel with every file call answered by a live `# Notes` file. */
export function apiMock(original: unknown, overrides: Record<string, unknown> = {}) {
  return {
    ...(original as Record<string, unknown>),
    readWorkspaceFile: vi.fn(async () => ({ content: '# Notes', mime: 'text/markdown', truncated: false, from: { kind: 'live' } })),
    readWorkspaceFileFull: vi.fn(async () => ({ content: '# Notes', version: null, rewriting: false, from: { kind: 'live' } })),
    writeWorkspaceFile: vi.fn(async () => ({ version: null })),
    downloadWorkspaceFileAsArrayBuffer: vi.fn(),
    triggerFileDownload: vi.fn(),
    resolveWorkspaceFile: vi.fn(),
    getPreviewUrl: vi.fn(),
    ...overrides,
  };
}

/** Monaco as a textarea: the panel reads what the editor reports, not how. */
export function codeEditorMock() {
  return {
    default: ({ value, onChange }: { value?: string; onChange?: (v: string) => void }) => (
      <textarea data-testid="editor" value={value ?? ''} onChange={(e) => onChange?.(e.target.value)} />
    ),
  };
}
