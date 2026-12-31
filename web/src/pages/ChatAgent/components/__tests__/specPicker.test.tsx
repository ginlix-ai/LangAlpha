import { useState } from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import type { ComputerCreditRate, ComputerRunningCost, ComputerSize, ComputerSizeRange, WorkspaceQuota } from '@/types/api';

import { CreditsPerHour, creditsPerHour, planTier, SpecPicker, specInRange, tierOfSpec } from '../specPicker';
import type { TierOffer } from '../tierUi';

vi.mock('@/config/hostMode', () => ({ isPlatformMode: true }));

const offer: TierOffer = {
  tiers: ['standard', 'performance', 'max'],
  specs: [
    { tier: 'standard', cpu: 1, memory_gib: 2, disk_gib: 5 },
    { tier: 'performance', cpu: 2, memory_gib: 4, disk_gib: 10 },
    { tier: 'max', cpu: 2, memory_gib: 8, disk_gib: 10 },
  ],
};
const sizes: ComputerSizeRange = { cpu: [1, 2, 4], memory_gib: [2, 3, 4, 8], disk_gib: [5, 10, 20] };
const medium: ComputerSize = { cpu: 2, memory_gib: 4, disk_gib: 10 };
const onChange = vi.fn<(spec: ComputerSize) => void>();

type Props = Partial<Parameters<typeof SpecPicker>[0]>;
function Host({ start = medium, ...props }: Props & { start?: ComputerSize }) {
  const [value, setValue] = useState(start);
  return (
    <SpecPicker offer={offer} sizes={sizes} value={value} onPart={() => undefined} {...props}
      onChange={(next) => { onChange(next); setValue(next); }} />
  );
}
const slide = (name: RegExp, notch: number) => fireEvent.change(screen.getByRole('slider', { name }), { target: { value: String(notch) } });
const picked = (name: string) => screen.getByRole('button', { name }).getAttribute('aria-pressed');

beforeEach(() => onChange.mockClear());

describe('choosing a size', () => {
  it('presses the named size the numbers are, and none once a slider leaves it', () => {
    render(<Host />);
    expect(picked('Medium')).toBe('true');
    slide(/CPU/, 2);
    expect(onChange).toHaveBeenLastCalledWith({ cpu: 4, memory_gib: 4, disk_gib: 10 });
    expect(picked('Medium')).toBe('false');
  });

  it('moves every slider to a named size at once', () => {
    render(<Host />);
    fireEvent.click(screen.getByRole('button', { name: 'Large' }));
    expect(screen.getByRole('slider', { name: /Memory/ })).toHaveAttribute('aria-valuetext', '8 GB');
  });

  it('stops the disk at what is in use, and closes the named sizes under it', () => {
    render(<Host usedGib={7.4} />);
    slide(/Disk/, 0);
    expect(onChange).toHaveBeenLastCalledWith(medium);
    expect(screen.getByRole('button', { name: 'Small' })).toBeDisabled();
    expect(screen.getByRole('slider', { name: /Disk/ })).toHaveAccessibleDescription('7.4 GB in use');
  });

  it('goes up from a number no longer on offer, and never under a disk larger than any', () => {
    render(<Host start={{ cpu: 3, memory_gib: 4, disk_gib: 50 }} usedGib={21} />);
    const cpu = screen.getByRole('slider', { name: /CPU/ });
    expect(cpu).toHaveValue('1');
    slide(/CPU/, 2);
    expect(onChange).toHaveBeenLastCalledWith({ cpu: 4, memory_gib: 4, disk_gib: 50 });
    slide(/Disk/, 0);
    expect(onChange).toHaveBeenLastCalledWith({ cpu: 4, memory_gib: 4, disk_gib: 20 });
  });

  it('offers the plan its size, and takes it back when a slider moves', () => {
    const onSelect = vi.fn();
    render(<Host automatic={{ checked: true, onSelect }} />);
    expect(picked('Automatic')).toBe('true');
    // The plan's size is a named one, which is not the selection here.
    expect(picked('Medium')).toBe('false');
    fireEvent.click(screen.getByRole('button', { name: 'Automatic' }));
    expect(onSelect).toHaveBeenCalledOnce();
    expect(onChange).not.toHaveBeenCalled();
  });
});

describe('credits per running hour', () => {
  const e2b = { per_vcpu: 50.4, per_memory_gib: 16.2, per_disk_gib: 0, free_disk_gib: 0 };
  const daytona = { ...e2b, per_disk_gib: 2, free_disk_gib: 5 };
  const cost = (rate: ComputerCreditRate, more: Partial<ComputerRunningCost> = {}): ComputerRunningCost => ({ rates: { e2b: rate }, charged: true, ...more });

  it("counts what a size has at the provider's own prices", () => {
    expect(creditsPerHour(e2b, medium)).toBeCloseTo(165.6);
    expect(creditsPerHour(e2b, { ...medium, disk_gib: 50 })).toBeCloseTo(165.6);
    // Five of its ten GB are free.
    expect(creditsPerHour(daytona, medium)).toBeCloseTo(175.6);
    expect(creditsPerHour(daytona, { ...medium, disk_gib: 5 })).toBeCloseTo(165.6);
    expect(creditsPerHour(undefined, medium)).toBeNull();
  });

  it('shows whole credits, beside what the size now uses, over the prices they come from', () => {
    render(<CreditsPerHour cost={cost(e2b)} kind="e2b" spec={{ ...medium, cpu: 4 }} now={medium} />);
    expect(screen.getByTestId('credits-per-hour')).toHaveTextContent(
      'Was 166, 266 credits an hour50.4/vCPU, 16.2/GB memory, disk free');
  });

  it('says what disk costs, and how much of it is free', () => {
    const { rerender } = render(<CreditsPerHour cost={cost(daytona)} kind="e2b" spec={medium} />);
    expect(screen.getByTestId('credits-per-hour')).toHaveTextContent(', 2/GB disk over 5 GB');
    rerender(<CreditsPerHour cost={cost({ ...daytona, free_disk_gib: 0 })} kind="e2b" spec={medium} />);
    expect(screen.getByTestId('credits-per-hour')).toHaveTextContent(/, 2\/GB disk$/);
  });

  it('gives a range where a computer goes by use, and a month from what it usually is', () => {
    const line = () => screen.getByTestId('credits-per-hour');
    const byUse = { ...e2b, idle_per_hour: 24 };
    const month = { monthly_hours: 10, hours_basis: 'own' } as const;
    const { rerender } = render(<CreditsPerHour cost={cost(byUse, month)} kind="e2b" spec={{ ...medium, cpu: 4 }} now={medium} />);
    // Nothing billed to go by yet: a month left idle, at least.
    expect(line()).toHaveTextContent('24 to 266 credits an hourAbout 240+ a month at your usual 10 hBy what it uses, from idle to fully busy');
    rerender(<CreditsPerHour cost={cost({ ...byUse, usual_per_hour: 60 }, month)} kind="e2b" spec={medium} />);
    expect(line()).toHaveTextContent('About 600 a month at your usual 10 h');
    rerender(<CreditsPerHour cost={cost(byUse, { ...month, charged: false })} kind="e2b" spec={medium} />);
    expect(line()).toHaveTextContent(/^24 to 166 credits an hourAbout .*By what it uses, not charged yet$/);
    // No more than the size can use.
    rerender(<CreditsPerHour cost={cost({ ...byUse, usual_per_hour: 900 }, month)} kind="e2b" spec={medium} />);
    expect(line()).toHaveTextContent('About 1,700 a month');
  });

  it('says nothing where the server gave no rate', () => {
    const { rerender } = render(<CreditsPerHour cost={undefined} kind="e2b" spec={medium} />);
    expect(screen.queryByTestId('credits-per-hour')).toBeNull();
    rerender(<CreditsPerHour cost={cost(e2b)} kind="newcloud" spec={medium} />);
    expect(screen.queryByTestId('credits-per-hour')).toBeNull();
  });

  it('says roughly what a month comes to, and whose hours that assumes', () => {
    const line = () => screen.getByTestId('credits-per-hour');
    const { rerender } = render(<CreditsPerHour cost={cost(e2b, { monthly_hours: 24.2, hours_basis: 'own', charged: false })} kind="e2b" spec={medium} />);
    expect(line()).toHaveTextContent('166 credits an hour, not charged yetAbout 4,000 a month at your usual 24 h');
    // Under an hour still reads as one.
    rerender(<CreditsPerHour cost={cost(e2b, { monthly_hours: 0.3, hours_basis: 'others' })} kind="e2b" spec={medium} />);
    expect(line()).toHaveTextContent('166 credits an hourAbout 170 a month at a typical 1 h');
    rerender(<CreditsPerHour cost={cost(e2b, { monthly_hours: null })} kind="e2b" spec={medium} />);
    expect(line()).not.toHaveTextContent('a month');
  });
});

describe('the numbers behind the names', () => {
  it('names only an exact match', () => {
    expect(tierOfSpec(offer, medium)).toBe('performance');
    expect(tierOfSpec(offer, { ...medium, disk_gib: 20 })).toBeNull();
  });

  it('refuses a size one number of which the provider does not run', () => {
    expect(specInRange(sizes, medium)).toBe(true);
    expect(specInRange(sizes, { ...medium, memory_gib: 5 })).toBe(false);
  });

  it('reads the plan as its largest open size', () => {
    const quota = { performance: { used: 0, limit: 1 }, max: { used: 0, limit: 0 } } as unknown as WorkspaceQuota;
    expect(planTier(offer, quota)).toBe('performance');
    expect(planTier(offer, null)).toBe('max');
  });
});
