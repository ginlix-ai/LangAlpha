import React from 'react';
import { afterEach, describe, it, expect, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import { FileViewer, type FileViewerProps } from '../FileViewer';

vi.mock('@/contexts/ThemeContext', () => ({ useTheme: () => ({ theme: 'dark' }) }));

const SVG = '<svg xmlns="http://www.w3.org/2000/svg"><script>alert(document.cookie)</script></svg>';

const props = (path: string, text: string): FileViewerProps => ({
  path,
  body: {
    mode: 'image', content: null, mime: 'image',
    buffer: new TextEncoder().encode(text).buffer as ArrayBuffer,
    truncated: false, from: { kind: 'live' },
  },
  loading: false,
  error: null,
  onRetry: () => {},
  onAnchorLink: () => {},
  editorRef: React.createRef(),
});

afterEach(() => vi.restoreAllMocks());

describe('FileViewer images', () => {
  it('shows the filename without its folder while the image is full screen', () => {
    vi.spyOn(URL, 'createObjectURL').mockReturnValue('blob:test/png');
    render(<FileViewer {...props('charts/per_regime.png', 'png')} />);
    fireEvent.click(screen.getByAltText('per_regime.png'));
    expect(screen.getByText('per_regime.png').title).toBe('per_regime.png');
    fireEvent.keyDown(document, { key: 'Escape' });
    expect(screen.queryByText('per_regime.png')).toBeNull();
  });

  it('shows an SVG through a data: URL, never a blob: of the app\'s origin', () => {
    const mint = vi.spyOn(URL, 'createObjectURL');
    render(<FileViewer {...props('charts/evil.svg', SVG)} />);
    // An <img> runs no script; a blob: URL opened as a page would, on the app's origin.
    const src = screen.getByAltText('evil.svg').getAttribute('src');
    expect(src).toBe(`data:image/svg+xml;base64,${btoa(SVG)}`);
    expect(mint).not.toHaveBeenCalled();
  });

  it('shows a raster image through an object URL of its own type', () => {
    const minted: Blob[] = [];
    vi.spyOn(URL, 'createObjectURL').mockImplementation((blob) => {
      minted.push(blob as Blob);
      return 'blob:test/png';
    });
    render(<FileViewer {...props('charts/a.png', 'png')} />);
    expect(screen.getByAltText('a.png').getAttribute('src')).toBe('blob:test/png');
    expect(minted.map((b) => b.type)).toEqual(['image/png']);
  });
});
