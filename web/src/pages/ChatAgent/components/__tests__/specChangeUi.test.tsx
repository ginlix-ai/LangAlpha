import { describe, it, expect, beforeAll } from 'vitest';
import { render, screen } from '@testing-library/react';

import i18n from '@/i18n';
import type { ComputerProviderOption, ComputerSizeId, ComputerSpecChange } from '@/types/api';

import { SpecChangeProgress, effectiveSize, effectiveSizeLabel, smallerThan } from '../specChangeUi';

const upgrading: ComputerSpecChange = {
  target_tier: 'performance',
  from_tier: 'standard',
  state: 'in_progress',
  started_at: '2026-09-25T18:00:00Z',
  error: null,
};

beforeAll(async () => {
  await i18n.changeLanguage('en-US');
});

describe('SpecChangeProgress', () => {
  it('announces the change once, without the loader glyph', () => {
    render(<SpecChangeProgress change={upgrading} />);
    const [status, ...rest] = screen.getAllByRole('status');
    expect(rest).toHaveLength(0);
    expect(status).toHaveTextContent('Upgrading to Medium…');
  });

  it('stays silent as a label, loader included', () => {
    render(<SpecChangeProgress change={upgrading} asLabel />);
    expect(screen.queryByRole('status')).toBeNull();
    expect(screen.getByText('Upgrading to Medium…')).toBeInTheDocument();
  });

  it.each([
    ['max', 'xlarge', 'Upgrading to Extra Large…'],
    ['xlarge', 'max', 'Changing spec to Large…'],
    ['standard', 'c4-m6-d30', 'Changing spec to 4 vCPU · 6 GB · 30 GB…'],
  ] as const)('reads %s to %s on the full ladder', (from_tier, target_tier, label) => {
    render(<SpecChangeProgress change={{ ...upgrading, from_tier, target_tier }} />);
    expect(screen.getByRole('status')).toHaveTextContent(label);
  });
});

describe('smallerThan', () => {
  const provider = {
    kind: 'e2b', is_default: true, allowed: true,
    tiers: [{ tier: 'performance', cpu: 2, memory_gib: 4, disk_gib: 10 }],
  } satisfies ComputerProviderOption;
  const at = (resource_tier: ComputerSizeId) => ({ resource_tier, spec_change: null });

  it("measures a size of the user's own by its CPU and memory, not its disk", () => {
    expect(smallerThan(at('c2-m4-d5'), 'performance', provider)).toBe(false);
    expect(smallerThan(at('c1-m8-d50'), 'performance', provider)).toBe(true);
    // Not called too small on a guess.
    expect(smallerThan(at('c1-m2-d5'), 'performance', undefined)).toBe(false);
  });
});

describe('the size to show', () => {
  const specs = [{ tier: 'standard' as const, cpu: 1, memory_gib: 2, disk_gib: 5 }];
  const medium = { cpu: 2, memory_gib: 4, disk_gib: 10 };
  const row = { resource_tier: 'performance' as const, spec: medium, spec_change: null };
  const interrupted = { ...row, spec_change: { ...upgrading, state: 'failed' as const, error: { code: 'interrupted' as const, message: '', files: [] } } };

  it("is the row's own numbers, and after an interrupted change those of the size it left", () => {
    expect(effectiveSize(row, specs)).toEqual(medium);
    expect(effectiveSize(interrupted, specs)).toEqual({ cpu: 1, memory_gib: 2, disk_gib: 5 });
    expect(effectiveSize(interrupted)).toBeNull();
    expect(effectiveSizeLabel(i18n.getFixedT('en-US'), row)).toBe('2 vCPU · 4 GB · 10 GB');
    expect(effectiveSizeLabel(i18n.getFixedT('en-US'), interrupted)).toBe('Small');
  });
});
