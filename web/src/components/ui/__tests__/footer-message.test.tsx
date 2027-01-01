import { useState } from 'react';
import { act, fireEvent, screen } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { Dialog, DialogContent, DialogFooter, DialogTitle } from '@/components/ui/dialog';
import { ModalShell } from '@/components/ui/ModalShell';
import { renderWithProviders } from '@/test/utils';

/** Both shells take what stopped the last press at their buttons (DESIGN.md § Dialogs). */

function Shell() {
  const [refused, setRefused] = useState(false);
  return (
    <ModalShell labelId="t" title="Rename" onClose={() => {}} message={refused && 'That name is taken.'}
      footer={<button type="button" onClick={() => setRefused(true)}>Save</button>}>
      <input aria-label="Name" />
    </ModalShell>
  );
}

function Radix() {
  const [refused, setRefused] = useState(false);
  return (
    <Dialog open>
      <DialogContent>
        <DialogTitle>Rename</DialogTitle>
        <DialogFooter message={refused && 'That name is taken.'}>
          <button type="button" onClick={() => setRefused(true)}>Save</button>
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}

describe.each([['ModalShell', Shell], ['DialogFooter', Radix]])('the message of %s', (_, Probe) => {
  it('is announced beside the buttons, and the pressed one keeps focus', () => {
    renderWithProviders(<Probe />);
    const save = screen.getByRole('button', { name: 'Save' });
    expect(screen.queryByRole('alert')).toBeNull();
    act(() => save.focus());
    fireEvent.click(save);
    expect(screen.getByRole('alert')).toHaveTextContent('That name is taken.');
    expect(screen.getByRole('button', { name: 'Save' })).toBe(save);
    expect(save).toHaveFocus();
  });
});
