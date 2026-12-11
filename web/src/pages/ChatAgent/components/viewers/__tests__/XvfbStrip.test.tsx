import { describe, expect, it, vi } from 'vitest';
import { act, fireEvent, render, screen } from '@testing-library/react';
import '@/i18n';
import type { XvfbInstaller } from '../../../utils/api/sandbox';
import { xvfbInstallCommand } from '../xvfbInstall';
import { XvfbStrip } from '../XvfbStrip';

const COMMANDS: [XvfbInstaller, string][] = [
  ['apt', 'sudo apt install xvfb'],
  ['dnf', 'sudo dnf install xorg-x11-server-Xvfb'],
  ['yum', 'sudo yum install xorg-x11-server-Xvfb'],
  ['zypper', 'sudo zypper install xorg-x11-server-Xvfb'],
  ['pacman', 'sudo pacman -S xorg-server-xvfb'],
  ['apk', 'sudo apk add xvfb'],
];

describe('xvfbInstallCommand', () => {
  it.each(COMMANDS)('names the command for %s', (installer, command) => {
    expect(xvfbInstallCommand(installer)).toBe(command);
  });
  it('has none for a package manager it does not know', () => {
    expect(xvfbInstallCommand('other')).toBeNull();
  });
});

describe('XvfbStrip', () => {
  it.each(COMMANDS)('shows the %s command beside its note', (installer, command) => {
    render(<XvfbStrip installer={installer} onDismiss={() => {}} />);
    expect(screen.getByText(command).tagName).toBe('CODE');
    const note = screen.getByText('Install Xvfb for Google sign-in and smooth video:');
    expect(note).toHaveAttribute('title', "This machine's browser runs headless without it, and moves onto Xvfb at its next start.");
  });

  it('says only to install it for an unknown package manager', () => {
    const { container } = render(<XvfbStrip installer="other" onDismiss={() => {}} />);
    expect(screen.getByText('Install Xvfb on this machine for Google sign-in and smooth video.')).toBeInTheDocument();
    expect(container.querySelector('code')).toBeNull();
    expect(screen.queryByRole('button', { name: 'Copy' })).toBeNull();
  });

  it('copies the command and briefly reads Copied', async () => {
    vi.useFakeTimers();
    const writeText = vi.fn(async () => {});
    vi.stubGlobal('navigator', { ...navigator, clipboard: { writeText } });
    render(<XvfbStrip installer="apt" onDismiss={() => {}} />);
    await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Copy' })); });
    expect(writeText).toHaveBeenCalledWith('sudo apt install xvfb');
    expect(screen.getByRole('button', { name: 'Copied' })).toBeInTheDocument();
    act(() => { vi.advanceTimersByTime(2000); });
    expect(screen.getByRole('button', { name: 'Copy' })).toBeInTheDocument();
    vi.useRealTimers();
    vi.unstubAllGlobals();
  });

  it('asks to be dismissed', () => {
    const onDismiss = vi.fn();
    render(<XvfbStrip installer="apt" onDismiss={onDismiss} />);
    fireEvent.click(screen.getByRole('button', { name: 'Dismiss' }));
    expect(onDismiss).toHaveBeenCalledOnce();
  });
});
