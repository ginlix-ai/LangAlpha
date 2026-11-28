import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';
import { BrowserMoreMenu } from '../BrowserMoreMenu';

vi.mock('../../browserQuality', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../../browserQuality')>()),
  useBrowserQuality: () => ({
    value: 'auto', label: (choice: string) => choice, retinaHeld: false, autoIs: 'standard', set: vi.fn(),
  }),
}));

const MAC = { computer_id: 'c-1', kind: 'ssh', ssh: { cores: 8 } } as unknown as Computer;

function openQuality(native: boolean) {
  renderWithProviders(
    <BrowserMoreMenu computer={MAC} native={native} pageUrl="https://example.com/" onReconnect={() => {}} reconnecting={false} onClose={null} />,
  );
  const trigger = screen.getByRole('button', { name: 'More' });
  fireEvent.pointerDown(trigger, { button: 0, pointerType: 'mouse' });
  fireEvent.keyDown(screen.getByRole('menuitem', { name: /Live view quality/ }), { key: 'ArrowRight' });
}

describe('the browser menu', () => {
  it("says the quality is the stream's alone where the page is drawn natively", async () => {
    openQuality(true);
    expect(await screen.findByText(/This Mac shows the page natively/)).toBeInTheDocument();
    expect(screen.queryByText('Applies the next time the browser opens.')).toBeNull();
  });

  it('says only when a quality applies on a streamed view', async () => {
    openQuality(false);
    expect(await screen.findByText('Applies the next time the browser opens.')).toBeInTheDocument();
    expect(screen.queryByText(/natively/)).toBeNull();
  });
});
