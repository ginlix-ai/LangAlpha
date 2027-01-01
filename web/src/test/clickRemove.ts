import { fireEvent, screen, within } from '@testing-library/react';

/** Remove is a Claude Code line's button where it is the only action, and the
 *  item of its More actions menu beside any other. */
export function clickRemove(row: HTMLElement) {
  const more = within(row).queryByRole('button', { name: 'More actions' });
  if (!more) return fireEvent.click(within(row).getByRole('button', { name: 'Remove' }));
  fireEvent.keyDown(more, { key: 'Enter' });
  fireEvent.click(screen.getByRole('menuitem', { name: 'Remove' }));
}
