/**
 * A machine whose SSH server cannot hold our key to the addresses the service
 * asks for says so in its details, in the server's own words.
 */
import { describe, expect, it } from 'vitest';
import { screen } from '@testing-library/react';

import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';

import { ComputerNotes } from '../computerParts';

const NOTE = "This machine's SSH server is Dropbear, which cannot limit the addresses a key logs in from.";

function machine(note: string | null): Computer {
  return {
    computer_id: 'c1', user_id: 'u1', kind: 'ssh', name: 'router', status: 'running', resource_tier: 'standard',
    is_always_on: false, is_primary: false, workspace_count: 1, root_dir: '/home/dev/langalpha', provider_ref: 'box',
    ssh: {
      host: 'router', port: 22, username: 'dev', fingerprint: null, tunnel: false, tunnel_connected: null, helper: false,
      key_line_note: note,
    },
  };
}

describe('the key line note', () => {
  it('shows in the details', () => {
    renderWithProviders(<ComputerNotes computer={machine(NOTE)} thisMac={null} variant="details" />);
    expect(screen.getByTestId('computer-key-line-note')).toHaveTextContent(NOTE);
  });

  it('is absent when the server has nothing to say', () => {
    renderWithProviders(<ComputerNotes computer={machine(null)} thisMac={null} variant="details" />);
    expect(screen.queryByTestId('computer-key-line-note')).toBeNull();
  });
});
