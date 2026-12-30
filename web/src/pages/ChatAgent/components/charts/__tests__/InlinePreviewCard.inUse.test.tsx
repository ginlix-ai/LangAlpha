/** A preview card's check keeps the computer up only while someone is in the app. */
import { afterEach, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';

const checkPreviewHealth = vi.hoisted(() => vi.fn(async () => ({ reachable: true, checked_at: 0 })));
vi.mock('../../../utils/api', async (original) => ({ ...(await original<object>()), checkPreviewHealth }));

import { WorkspaceProvider } from '../../../contexts/WorkspaceContext';
import { InlinePreviewCard } from '../InlinePreviewCard';

afterEach(() => {
  document.body.replaceChildren();
  vi.restoreAllMocks();
  checkPreviewHealth.mockClear();
});

it.each([
  ['a chat only left open', false, false],
  ['someone working in the preview', true, true],
])('%s: in use is %s', async (_, inFrame, inUse) => {
  vi.spyOn(document, 'hasFocus').mockReturnValue(true);
  if (inFrame) {
    const frame = document.body.appendChild(document.createElement('iframe'));
    vi.spyOn(document, 'activeElement', 'get').mockReturnValue(frame);
  }
  renderWithProviders(
    <WorkspaceProvider workspaceId="ws-1" downloadFile={null}>
      <InlinePreviewCard artifact={{ port: 5173, title: 'App' }} />
    </WorkspaceProvider>,
  );
  await vi.waitFor(() => expect(checkPreviewHealth).toHaveBeenCalledWith('ws-1', 5173, inUse));
});
