// @vitest-environment node
import { describe, it, expect, vi, beforeEach } from 'vitest';
import type { Mock } from 'vitest';

vi.mock('@/api/client', () => ({
  api: { get: vi.fn(), post: vi.fn(), put: vi.fn(), delete: vi.fn(), patch: vi.fn(), defaults: { baseURL: 'http://localhost:8000' } },
}));
vi.mock('@/lib/supabase', () => ({ supabase: null }));
vi.mock('@/lib/authToken', () => ({
  getAuthHeaders: vi.fn(async () => ({})),
  getAccessToken: vi.fn(async () => null),
}));

import { api } from '@/api/client';
import { listWorkspaceFiles } from '../messages';

const mockGet = api.get as unknown as Mock;

describe('listWorkspaceFiles: truncated', () => {
  beforeEach(() => mockGet.mockReset());

  it('is true when the server cut the listing', async () => {
    mockGet.mockResolvedValue({ data: { files: ['a.md'], source: 'sandbox', truncated: true } });
    expect((await listWorkspaceFiles('ws-1')).truncated).toBe(true);
  });

  it('is false when the server says it was not cut', async () => {
    mockGet.mockResolvedValue({ data: { files: ['a.md'], truncated: false } });
    expect((await listWorkspaceFiles('ws-1')).truncated).toBe(false);
  });

  it('is false when the field is absent', async () => {
    mockGet.mockResolvedValue({ data: { files: ['a.md'] } });
    const listed = await listWorkspaceFiles('ws-1');
    expect(listed.truncated).toBe(false);
    expect(listed.files).toEqual(['a.md']);
  });

  it('is false for anything but true', async () => {
    mockGet.mockResolvedValue({ data: { files: [], truncated: 'yes' } });
    expect((await listWorkspaceFiles('ws-1')).truncated).toBe(false);
  });
});
