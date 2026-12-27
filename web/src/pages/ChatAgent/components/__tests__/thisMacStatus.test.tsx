/**
 * This Mac's status reads the same wherever it shows, by its shell: the
 * server only sees that it went away, and would have the reader wake a Mac
 * they are sitting at.
 */
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { fireEvent, screen } from '@testing-library/react';

import type { RemoteControlStatus } from '@/lib/desktop';
import { renderWithProviders } from '@/test/utils';
import type { Computer } from '@/types/api';

const bridge = vi.hoisted(() => {
  const b: Record<string, unknown> = { version: '0.4.0', platform: 'darwin' };
  (window as unknown as { langalphaDesktop: unknown }).langalphaDesktop = b;
  return b;
});

import { ComposerStatusBar } from '../chatView/ComposerStatusBar';
import { ConnectionAnnouncements } from '../computerStatusUi';

const STOPPED: RemoteControlStatus = {
  supported: true, service: 'on', helper: null, paired: true, fingerprint: 'SHA256:thisMac', account: 'alex', recovery: null, attempts: 0,
};
const mac = (name: string, fingerprint: string): Computer => ({
  computer_id: name, user_id: 'u1', kind: 'ssh', name, status: 'stopped', resource_tier: 'standard',
  is_always_on: false, is_primary: false, root_dir: '/Users/alex/langalpha', provider_ref: 'box',
  ssh: { host: 'h', port: 22, username: 'alex', fingerprint, tunnel: true, tunnel_connected: false, helper: true, os: 'Darwin' },
} as Computer);
const THIS = mac('this-mac', 'SHA256:thisMac');
const OTHER = mac('other-mac', 'SHA256:other');

beforeEach(() => {
  bridge.getRemoteControl = vi.fn(async () => STOPPED);
  bridge.enableRemoteControl = vi.fn();
  bridge.disableRemoteControl = vi.fn();
  bridge.restartRemoteControl = vi.fn(async () => STOPPED);
});

const bar = (computer: Computer) =>
  <ComposerStatusBar computer={computer} starting={false} threadId={null} tokenUsage={null} running={false} />;

describe("this Mac's status", () => {
  it('is what a screen reader hears in the gallery', async () => {
    renderWithProviders(<ConnectionAnnouncements computers={[THIS, OTHER]} />);
    expect(await screen.findByText('this-mac, Connection stopped')).toBeInTheDocument();
    expect(screen.getByText('other-mac, Disconnected')).toBeInTheDocument();
  });

  it('comes with its fix under the composer', async () => {
    renderWithProviders(bar(THIS));
    await screen.findByText('Connection stopped');
    fireEvent.click(screen.getByRole('button', { name: /this-mac/ }));
    expect(await screen.findByRole('button', { name: 'Restart connection' })).toBeInTheDocument();
    expect(screen.queryByText(/Wake your Mac/)).not.toBeInTheDocument();
  });

  it("leaves another Mac to the server's word there", async () => {
    renderWithProviders(bar(OTHER));
    fireEvent.click(screen.getByRole('button', { name: /other-mac/ }));
    expect(await screen.findAllByText(/Wake your Mac/)).not.toHaveLength(0);
    expect(screen.queryByRole('button', { name: 'Restart connection' })).not.toBeInTheDocument();
  });
});
