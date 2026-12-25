import { describe, expect, it } from 'vitest';
import { screen } from '@testing-library/react';

import { renderWithProviders } from '@/test/utils';

import { RuntimeUpdateNote } from '../RuntimeUpdateNote';

const at = '2026-12-20T08:30:00Z';

describe('a Python update on hold', () => {
  it('names the packages, why, and that the computer still works', () => {
    renderWithProviders(<RuntimeUpdateNote note={{
      kind: 'packages', packages: ['torch', 'numba'], reason: 'torch needs nccl 2.32.3', at,
    }} />);
    const note = screen.getByTestId('computer-runtime-note');
    expect(note).toHaveTextContent("couldn't bring along torch and numba.");
    expect(note).toHaveTextContent('This computer keeps running on the environment it had.');
    expect(note).toHaveTextContent('torch needs nccl 2.32.3');
  });

  it('reads a kind it does not know as an update that did not finish', () => {
    renderWithProviders(<RuntimeUpdateNote note={{ kind: 'new', packages: [], reason: '', at }} />);
    expect(screen.getByTestId('computer-runtime-note')).toHaveTextContent("A Python update didn't finish.");
  });
});
