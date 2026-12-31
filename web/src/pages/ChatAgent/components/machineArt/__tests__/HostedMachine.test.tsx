/** The drawing's proportions are its size: a mesh each for processors and memory, the width for disk. */
import { render, waitFor } from '@testing-library/react';
import { expect, it } from 'vitest';

import type { ComputerSize } from '@/types/api';

import { HostedMachine } from '../HostedMachine';

const machine = (spec: ComputerSize) => <HostedMachine spec={spec} state="on" brand="X" label="x" />;

/** `[upper mesh, lower mesh, width]` in drawing units, read off the meshes' outlines. */
function read(container: HTMLElement): number[] {
  const boxes = [...container.querySelectorAll('.hm-mesh .ma-s1')].map((path) => {
    const [, x, y, right] = /^M([\d.-]+) ([\d.-]+)H([\d.-]+)/.exec(path.getAttribute('d')!)!.map(Number);
    const bottom = Math.max(...[...path.getAttribute('d')!.matchAll(/V([\d.-]+)/g)].map((m) => Number(m[1])));
    return { x, y, right, bottom };
  });
  expect(boxes).toHaveLength(2);
  return [boxes[0].bottom - boxes[0].y, boxes[1].bottom - boxes[1].y, boxes[0].right - boxes[0].x];
}

const draw = (cpu: number, memory_gib: number, disk_gib: number) => read(render(machine({ cpu, memory_gib, disk_gib })).container);

it.each([
  ['processors', 0, [1, 2, 4, 6, 8, 12, 16].map((cpu) => [cpu, 8, 20])],
  ['memory', 1, [2, 4, 6, 8, 12, 16, 24, 32].map((memory) => [4, memory, 20])],
  ['disk', 2, [5, 10, 20, 30, 50, 100, 200].map((disk) => [4, 8, disk])],
] as const)('grows one measure with the %s at every step, and leaves the others', (_, own, specs) => {
  const drawn = specs.map(([cpu, memory, disk]) => draw(cpu, memory, disk));
  drawn.slice(1).forEach((now, i) => now.forEach((size, measure) => {
    if (measure === own) expect(size).toBeGreaterThan(drawn[i][measure]);
    // The panels' corners scale with their height, so the straight top edge the width is read from may move a little.
    else expect(Math.abs(size - drawn[i][measure])).toBeLessThan(measure === 2 ? 4 : 0.01);
  }));
});

it('draws a size past the largest as the largest', () => {
  expect(draw(64, 256, 2000)).toEqual(draw(16, 32, 200));
});

it('grows into a new size', async () => {
  const largest = draw(16, 32, 200);
  const { container, rerender } = render(machine({ cpu: 1, memory_gib: 2, disk_gib: 5 }));
  rerender(machine({ cpu: 16, memory_gib: 32, disk_gib: 200 }));
  await waitFor(() => expect(read(container)).toEqual(largest));
});
