import { afterEach, describe, expect, it, vi } from 'vitest';
import { renderHook, waitFor } from '@testing-library/react';
import { useObjectUrl } from '../useObjectUrl';

afterEach(() => vi.restoreAllMocks());

describe('useObjectUrl', () => {
  it('gives an SVG a data: URL, never a blob: of the app\'s origin', async () => {
    const mint = vi.spyOn(URL, 'createObjectURL');
    const svg = '<svg xmlns="http://www.w3.org/2000/svg"><script>1</script></svg>';
    const file = new File([svg], 'a.svg', { type: 'image/svg+xml' });
    const { result } = renderHook(() => useObjectUrl(file));
    await waitFor(() => expect(result.current).toBe(`data:image/svg+xml;base64,${btoa(svg)}`));
    expect(mint).not.toHaveBeenCalled();
  });

  it('mints any other file under a type that cannot run as a page, and revokes it on unmount', () => {
    const minted: Blob[] = [];
    vi.spyOn(URL, 'createObjectURL').mockImplementation((blob) => {
      minted.push(blob as Blob);
      return 'blob:test/1';
    });
    const revoke = vi.spyOn(URL, 'revokeObjectURL').mockImplementation(() => {});
    const file = new File(['<script>1</script>'], 'a.html', { type: 'text/html' });
    const { result, unmount } = renderHook(() => useObjectUrl(file));
    expect(result.current).toBe('blob:test/1');
    expect(minted.map((b) => b.type)).toEqual(['application/octet-stream']);
    unmount();
    expect(revoke).toHaveBeenCalledWith('blob:test/1');
  });
});
