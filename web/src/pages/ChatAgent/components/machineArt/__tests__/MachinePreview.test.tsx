/** A server from before sizes had numbers names them alone: the drawing still follows the pick. */
import { expect, it } from 'vitest';

import { renderWithProviders } from '@/test/utils';

import { MachinePreview } from '../MachinePreview';

const box = (tier: 'standard' | 'xlarge') => {
  const { container, unmount } = renderWithProviders(
    <MachinePreview machine={{ art: 'cloud', name: 'E2B', detail: '', brand: 'E2B', tier, spec: null }} />,
  );
  // Its shape alone: the ids inside differ on every render.
  const drawn = [...container.querySelectorAll('svg path, svg rect')].map((el) => el.getAttribute('d') ?? el.getAttribute('width')).join();
  unmount();
  return drawn;
};

it('draws a larger named size larger with no numbers to go by', () => {
  expect(box('xlarge')).not.toBe(box('standard'));
});
