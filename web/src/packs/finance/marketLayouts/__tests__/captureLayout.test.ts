import { expect, it, vi } from 'vitest';
import { api } from '@/api/client';
import { listenForCapture } from '../captureLayout';

it('finishes processing another tab’s request without sending a capture', async () => {
  const root = document.body.appendChild(document.createElement('div'));
  const added = vi.spyOn(window, 'addEventListener');
  const post = vi.spyOn(api, 'post').mockResolvedValue({ data: null, status: 204, statusText: 'No Content', headers: {} });
  const stop = listenForCapture('here', root);
  try {
    // dispatchEvent returns before an async listener finishes. Await it directly.
    const handler = added.mock.calls.find(([name]) => name === 'finance.layout_capture')![1] as EventListener;
    await handler(new CustomEvent('finance.layout_capture', {
      detail: { view_id: 'elsewhere', request_id: 'capture-id' },
    }));
    expect(post).not.toHaveBeenCalled();
  } finally {
    stop();
    root.remove();
    post.mockRestore();
    added.mockRestore();
  }
});
