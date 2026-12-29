/**
 * A disconnected own machine whose helper said why: the badge names the
 * reason, the connection line leads with it and says what brings it back, and
 * neither says Disconnected beside it. A helper that keeps restarting, or is
 * out of date, gets a note of its own beside the line.
 */
import { describe, expect, it, vi } from 'vitest';
import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';

import { renderWithProviders } from '@/test/utils';
import type { Computer, ComputerSshHealth } from '@/types/api';

import { ComputerStatusIndicator } from '../computerStatusUi';
import { computerStatusUi } from '../../utils/computerStatus';
import { ConnectionNotes } from '../connectionNote';

function health(reason: string, over: Partial<ComputerSshHealth> = {}): ComputerSshHealth {
  return { reason, since: '2026-12-08T09:00:00Z', detail: {}, helper_version: '0.2.0', crashes_24h: 0, reported_at: null, ...over };
}

function machine(status: string, h: ComputerSshHealth | null, os = 'Darwin'): Computer {
  return {
    computer_id: 'c1', user_id: 'u1', kind: 'ssh', name: 'alex-mac', status, resource_tier: 'standard',
    is_always_on: false, is_primary: false, workspace_count: 1, root_dir: '/Users/alex/langalpha', provider_ref: 'box',
    stopped_at: '2026-12-08T09:01:00Z',
    ssh: { host: 'mac', port: 22, username: 'alex', fingerprint: null, tunnel: true, tunnel_connected: false, helper: true, os, health: h },
  };
}

/** The line as it reads, without the unseen copies that size it. */
function shownLine(): string {
  const line = screen.getByTestId('computer-connection');
  return line.querySelector('.computer-card-failure-text > :not(.invisible)')?.textContent ?? '';
}

describe('a reason from the helper', () => {
  it('names it on the badge of a disconnected own machine', () => {
    renderWithProviders(<ComputerStatusIndicator computer={machine('stopped', health('asleep'))} />);
    expect(screen.getByText('Asleep')).toBeInTheDocument();
    expect(screen.queryByText('Disconnected')).toBeNull();
  });

  it('leads the connection line, with what brings it back', () => {
    renderWithProviders(<ConnectionNotes computer={machine('stopped', health('blocked'))} />);
    const line = screen.getByTestId('computer-connection');
    expect(line).toHaveAttribute('data-reason', 'blocked');
    expect(shownLine()).toBe(
      "Blocked. It can't reach the connection server, which the network may block. See its checks in the computer's details.",
    );
    expect(shownLine()).not.toMatch(/Disconnected/);
  });

  it('says to reconnect a Linux machine, whose helper may be gone', () => {
    renderWithProviders(<ConnectionNotes computer={machine('stopped', health('silent'), 'Linux')} />);
    expect(shownLine()).toMatch(/If it's on, reconnect it\.$/);
  });

  it('says since when, from what the helper said', () => {
    renderWithProviders(<ConnectionNotes computer={machine('stopped', health('asleep'))} />);
    expect(shownLine()).toMatch(/^Asleep since .+\. It reconnects when it wakes\.$/);
  });

  it('keeps the plain line where the helper said nothing more', () => {
    renderWithProviders(<ConnectionNotes computer={machine('stopped', health('connected'))} />);
    expect(screen.getByTestId('computer-connection')).not.toHaveAttribute('data-reason');
    expect(shownLine()).toMatch(/^Disconnected since /);
  });

  it('sizes the line by every wording it can take, read by none', () => {
    renderWithProviders(<ConnectionNotes computer={machine('running', health('connected'))} />);
    const line = screen.getByTestId('computer-connection');
    const copies = [...line.querySelectorAll('.invisible')];
    expect(copies.some((c) => c.textContent?.startsWith('Blocked.'))).toBe(true);
    expect(copies.some((c) => c.textContent?.startsWith('Disconnected since'))).toBe(true);
    for (const copy of copies) expect(copy).toHaveAttribute('aria-hidden', 'true');
  });
});

describe('an asleep Mac', () => {
  const asleep = (keepAwake: boolean | null = null) => {
    const computer = machine('stopped', health('asleep'));
    return { ...computer, ssh: { ...computer.ssh!, os: 'Darwin', keep_awake: keepAwake } };
  };

  it('offers the setting that keeps it awake', async () => {
    const onKeepAwake = vi.fn();
    renderWithProviders(<ConnectionNotes computer={asleep()} onKeepAwake={onKeepAwake} />);
    await userEvent.setup().click(screen.getByRole('button', { name: 'Keep it awake' }));
    expect(onKeepAwake).toHaveBeenCalledOnce();
  });

  it('offers nothing once it is kept awake, or with nowhere to go', () => {
    const { rerender } = renderWithProviders(<ConnectionNotes computer={asleep(true)} onKeepAwake={vi.fn()} />);
    expect(screen.queryByRole('button', { name: 'Keep it awake' })).toBeNull();
    rerender(<ConnectionNotes computer={asleep()} />);
    expect(screen.queryByRole('button', { name: 'Keep it awake' })).toBeNull();
  });
});

describe('a helper that keeps restarting', () => {
  it('says so while connected', () => {
    renderWithProviders(<ConnectionNotes computer={machine('running', health('connected', { crashes_24h: 5 }))} />);
    expect(screen.getByTestId('computer-helper-crashes')).toHaveTextContent(
      'Its helper stopped unexpectedly 5 times in the last day and restarted.',
    );
  });

  // The server counts no further than ten, so ten may be more.
  it('says ten as ten or more', () => {
    renderWithProviders(<ConnectionNotes computer={machine('running', health('connected', { crashes_24h: 10 }))} />);
    expect(screen.getByTestId('computer-helper-crashes')).toHaveTextContent(
      'Its helper stopped unexpectedly 10 or more times in the last day and restarted.',
    );
  });

  it('says nothing once disconnected, or below the bar', () => {
    const { rerender } = renderWithProviders(
      <ConnectionNotes computer={machine('stopped', health('connected', { crashes_24h: 5 }))} />,
    );
    expect(screen.queryByTestId('computer-helper-crashes')).toBeNull();
    rerender(<ConnectionNotes computer={machine('running', health('connected', { crashes_24h: 2 }))} />);
    expect(screen.queryByTestId('computer-helper-crashes')).toBeNull();
  });
});

describe('a poor network', () => {
  const said = (over: object, status = 'running') => {
    const { unmount } = renderWithProviders(<ConnectionNotes computer={machine(status, health('connected', over))} />);
    const text = screen.queryByTestId('computer-network')?.textContent ?? null;
    unmount();
    return text;
  };

  it('says how often it dropped, once that is more than any laptop does', () => {
    expect(said({ drops_24h: 4 })).toBeNull();
    expect(said({ drops_24h: 29 })).toMatch('lost its connection 29 times in the last day');
    expect(said({ drops_24h: 50 })).toMatch('50 or more times');
  });

  it('says a slow connection first, as that is what is felt now', () => {
    expect(said({ drops_24h: 29, slow: true })).toMatch('answering slowly right now');
  });

  it('is the status, and in a brief panel the only line, so connected is not said beside it', () => {
    const poor = machine('running', health('connected', { drops_24h: 29 }));
    expect(computerStatusUi(poor).fallback).toBe('Unstable connection');
    const { rerender } = renderWithProviders(<ConnectionNotes computer={poor} brief />);
    expect(screen.queryByTestId('computer-connection')).toBeNull();
    rerender(<ConnectionNotes computer={machine('running', health('connected'))} brief />);
    expect(screen.getByTestId('computer-connection')).not.toHaveTextContent('Connected.');
  });

  it('says nothing while disconnected, where the line says why, or from a server that does not count', () => {
    expect(said({ drops_24h: 29, slow: true }, 'stopped')).toBeNull();
    expect(said({})).toBeNull();
  });
});

describe('a helper too old to speak to the server', () => {
  const outdated = (os: string, flag = true): Computer => {
    const computer = machine('running', null, os);
    return { ...computer, ssh: { ...computer.ssh!, helper_outdated: flag } };
  };

  it('asks a Mac to update the app, and another machine its helper', () => {
    const { rerender } = renderWithProviders(<ConnectionNotes computer={outdated('Darwin')} />);
    expect(screen.getByTestId('computer-helper-outdated')).toHaveTextContent(
      "This Mac's LangAlpha app is out of date, so it can't say why it disconnects, stay awake or run diagnostics. Update LangAlpha on this Mac.",
    );
    rerender(<ConnectionNotes computer={outdated('Linux')} />);
    expect(screen.getByTestId('computer-helper-outdated')).toHaveTextContent('Update the helper on that machine.');
  });

  it('says nothing of a helper that is current', () => {
    renderWithProviders(<ConnectionNotes computer={outdated('Darwin', false)} />);
    expect(screen.queryByTestId('computer-helper-outdated')).toBeNull();
  });
});
