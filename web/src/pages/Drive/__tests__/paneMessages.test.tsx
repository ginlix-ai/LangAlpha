import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { render, screen } from '@testing-library/react';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';

vi.mock('../driveContext', () => ({ useDriveContext: () => ({ pageAction: null }) }));
vi.mock('../components/PaneFrame', () => ({ ClosePane: () => null }));

import { EmptyFilePane } from '../components/EmptyFilePane';
import { PaneProblem } from '../components/PaneProblem';

const sheet = document.createElement('style');
beforeEach(() => {
  sheet.textContent = readFileSync(resolve(import.meta.dirname, '../Drive.css'), 'utf8');
  document.head.append(sheet);
});
afterEach(() => sheet.remove());

it('sets the empty pane and a view that cannot show each in its own rule', () => {
  render(<><EmptyFilePane /><PaneProblem line="Gone" /></>);
  const empty = getComputedStyle(document.querySelector('.is-empty p')!);
  expect([empty.fontSize, empty.padding, empty.margin]).toEqual(['13px', '0px 24px 70px', 'auto']);
  const problem = getComputedStyle(screen.getByText('Gone').parentElement!);
  expect([problem.display, problem.fontSize, problem.padding]).toEqual(['flex', '14px', '48px 16px']);
  expect(problem.margin).not.toBe('auto');
});
