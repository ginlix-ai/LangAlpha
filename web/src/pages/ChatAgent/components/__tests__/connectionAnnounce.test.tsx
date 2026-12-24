/**
 * A machine whose status is its connection connects and disconnects with
 * nobody acting, so a polite region stays mounted for it, one per surface.
 */
import { describe, expect, it } from 'vitest';
import { screen } from '@testing-library/react';

import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';

import { ComputerStatusIndicator, ConnectionAnnouncements } from '../computerStatusUi';
import { ConnectionNotes } from '../connectionNote';

function machine(over: Partial<Computer> = {}): Computer {
  return {
    computer_id: 'c1', user_id: 'u1', kind: 'ssh', name: 'ml-server', status: 'running', resource_tier: 'standard',
    is_always_on: false, is_primary: false, workspace_count: 1, root_dir: '/home/dev/langalpha', provider_ref: 'box',
    ssh: { host: 'ml', port: 22, username: 'dev', fingerprint: null, tunnel: true, tunnel_connected: true, helper: false },
    ...over,
  };
}

describe('announcing a connection', () => {
  it.each(['running', 'stopped'] as const)('keeps a region on an own machine %s', (status) => {
    renderWithProviders(<ComputerStatusIndicator computer={machine({ status })} />);
    expect(screen.getByRole('status')).toHaveAttribute('aria-live', 'polite');
  });

  it('leaves a settled hosted machine without one', () => {
    renderWithProviders(<ComputerStatusIndicator computer={machine({ kind: 'daytona', ssh: null })} />);
    expect(screen.queryByRole('status')).toBeNull();
  });

  it('announces once where the connection line sits beside the status', () => {
    const computer = machine({ status: 'stopped', stopped_at: '2026-12-08T09:00:00Z' });
    renderWithProviders(
      <>
        <ComputerStatusIndicator computer={computer} connectionSpokenElsewhere />
        <ConnectionNotes computer={computer} />
      </>,
    );
    const region = screen.getByRole('status');
    expect(region).toHaveAttribute('data-testid', 'computer-connection');
    expect(region).toHaveAttribute('aria-live', 'polite');
    // The unseen copies that size the line are never read.
    for (const copy of region.querySelectorAll('.invisible')) expect(copy).toHaveAttribute('aria-hidden', 'true');
  });

  it('names each own machine where several share a gallery, and no hosted one', () => {
    renderWithProviders(
      <ConnectionAnnouncements
        computers={[
          machine({ status: 'stopped' }),
          machine({ computer_id: 'c2', name: 'laptop' }),
          machine({ computer_id: 'c3', name: 'cloud', kind: 'daytona', ssh: null }),
        ]}
      />,
    );
    const regions = screen.getAllByRole('status');
    expect(regions.map((r) => r.textContent)).toEqual(['ml-server, Disconnected', 'laptop, Connected']);
    for (const region of regions) expect(region).toHaveAttribute('aria-live', 'polite');
  });
});
