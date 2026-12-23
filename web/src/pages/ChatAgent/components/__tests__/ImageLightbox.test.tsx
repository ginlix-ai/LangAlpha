import { useState } from 'react';
import { describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';
import { renderWithProviders } from '@/test/utils';
import { Dialog, DialogContent, DialogTitle } from '@/components/ui/dialog';
import ImageLightbox from '../ImageLightbox';

/** The market chat's tool detail: a dialog with an image in it. */
function DialogWithImage() {
  const [dialog, setDialog] = useState(true);
  const [lightbox, setLightbox] = useState(false);
  return (
    <Dialog open={dialog} onOpenChange={setDialog}>
      <DialogContent>
        <DialogTitle>Read</DialogTitle>
        <button type="button" onClick={() => setLightbox(true)}>Enlarge</button>
        <ImageLightbox src="blob:a" fileName="chart.png" open={lightbox} onClose={() => setLightbox(false)} />
      </DialogContent>
    </Dialog>
  );
}

describe('ImageLightbox', () => {
  it('opens over the dialog that holds it, and each Escape closes one of them', () => {
    renderWithProviders(<DialogWithImage />);
    fireEvent.click(screen.getByRole('button', { name: 'Enlarge' }));
    const lightbox = screen.getByRole('dialog', { name: 'chart.png' });
    // Same layer as a dialog's, so the one mounted later is on top.
    expect(lightbox).toHaveClass('z-1030');
    expect(lightbox).toContainElement(document.activeElement as HTMLElement);
    // The covered dialog is hidden from the tree the lightbox now owns.
    expect(screen.queryByRole('dialog', { name: 'Read' })).toBeNull();

    fireEvent.keyDown(document.activeElement!, { key: 'Escape' });
    expect(screen.queryByRole('dialog', { name: 'chart.png' })).toBeNull();
    const dialog = screen.getByRole('dialog', { name: 'Read' });

    fireEvent.keyDown(dialog, { key: 'Escape' });
    expect(screen.queryByRole('dialog')).toBeNull();
  });

  // The file panel leaves select mode on an Escape that reaches it.
  it('keeps its keys from the panel that rendered it', () => {
    const onKeyDown = vi.fn();
    const onClose = vi.fn();
    renderWithProviders(
      <div onKeyDown={onKeyDown}>
        <ImageLightbox src="blob:a" fileName="chart.png" open onClose={onClose} />
      </div>,
    );
    fireEvent.keyDown(screen.getByRole('button', { name: 'Close' }), { key: 'Escape' });
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(onKeyDown).not.toHaveBeenCalled();
  });

  it('closes from its ground and its button, not from the image', () => {
    const onClose = vi.fn();
    renderWithProviders(<ImageLightbox src="blob:a" fileName="chart.png" open onClose={onClose} />);
    fireEvent.click(screen.getByRole('img', { name: 'chart.png' }));
    expect(onClose).not.toHaveBeenCalled();
    const ground = screen.getByRole('dialog');
    fireEvent.mouseDown(ground);
    fireEvent.mouseUp(ground);
    fireEvent.click(ground);
    expect(onClose).toHaveBeenCalledTimes(1);
    fireEvent.click(screen.getByRole('button', { name: 'Close' }));
    expect(onClose).toHaveBeenCalledTimes(2);
  });
});
