import { describe, expect, it } from 'vitest';
import { render } from '@testing-library/react';
import { HostedFrame } from '../HostedFrame';
import { frameSandbox, messageOrigin } from '../frameHost';
import { APP_PREVIEW_SANDBOX, ISOLATED_PAGE_SANDBOX } from '../html/sandbox';

const tokens = (sandbox: string | null) => (sandbox ?? '').split(/\s+/).filter(Boolean);

describe('a frame on the app\'s own origin', () => {
  const src = `${window.location.origin}/api/v1/wsfiles/g/r/app.html`;

  it('never keeps allow-same-origin, whatever it was handed', () => {
    for (const sandbox of [APP_PREVIEW_SANDBOX, ISOLATED_PAGE_SANDBOX]) {
      const { container, unmount } = render(<HostedFrame src={src} sandbox={sandbox} title="page" />);
      const frame = container.querySelector('iframe')!;
      expect(frame.getAttribute('src')).toBe(src);
      expect(tokens(frame.getAttribute('sandbox'))).not.toContain('allow-same-origin');
      expect(tokens(frame.getAttribute('sandbox'))).toContain('allow-scripts');
      unmount();
    }
  });

  it('is heard from the opaque origin that leaves it', () => {
    expect(frameSandbox(src, APP_PREVIEW_SANDBOX).split(' ')).not.toContain('allow-same-origin');
    expect(messageOrigin(src)).toBe('null');
  });
});

describe('a frame on another origin', () => {
  it('keeps the sandbox it was handed, its own origin\'s storage included', () => {
    const src = 'https://8050-sandbox.example.com/';
    expect(frameSandbox(src, APP_PREVIEW_SANDBOX)).toBe(APP_PREVIEW_SANDBOX);
  });

  it('is heard from the app\'s origin, which the frame host relays it under', () => {
    expect(messageOrigin('https://8050-sandbox.example.com/')).toBe(window.location.origin);
  });
});
