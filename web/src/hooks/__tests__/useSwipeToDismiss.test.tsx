/** A sheet is swiped away only from the top of whatever the finger is scrolling. */
import { expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import '@testing-library/jest-dom';
import { useSwipeToDismiss } from '../useSwipeToDismiss';

function Sheet({ onDismiss }: { onDismiss: () => void }) {
  const { contentRef } = useSwipeToDismiss({ onDismiss });
  return <div ref={contentRef}><div data-testid="document"><p>page</p></div></div>;
}

const swipeDown = (on: HTMLElement) => {
  fireEvent.touchStart(on, { touches: [{ clientY: 100 }] });
  for (const clientY of [120, 200, 300]) fireEvent.touchMove(on, { touches: [{ clientY }] });
  fireEvent.touchEnd(on);
};

it.each([[0, 1], [400, 0]])('with the document inside it scrolled to %i, dismisses %i times', (scrollTop, times) => {
  const onDismiss = vi.fn();
  render(<Sheet onDismiss={onDismiss} />);
  screen.getByTestId('document').scrollTop = scrollTop;
  swipeDown(screen.getByText('page'));
  expect(onDismiss).toHaveBeenCalledTimes(times);
});
