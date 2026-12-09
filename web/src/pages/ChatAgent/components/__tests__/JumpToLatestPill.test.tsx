import { describe, it, expect, vi } from 'vitest';
import { render, screen, fireEvent } from '@testing-library/react';
import JumpToLatestPill from '../JumpToLatestPill';

// Compact icon-circle affordance: no visible label — the accessible name lives
// in aria-label; the only visible text is the new-message count.
describe('JumpToLatestPill', () => {
  // Kept mounted so it can leave with an exit; closed, nothing can reach it.
  it('stays mounted but closed and unreachable when not visible', () => {
    const { container } = render(<JumpToLatestPill visible={false} hasNew onJump={() => {}} newCount={2} />);
    const pill = container.querySelector('button')!;
    expect(pill).toHaveAttribute('data-state', 'closed');
    expect(pill).toHaveAttribute('inert');
    expect(screen.queryByRole('button')).toBeNull();
    expect(pill.textContent).toBe('');
  });

  it('opens in place when it becomes visible', () => {
    const { container, rerender } = render(<JumpToLatestPill visible={false} hasNew={false} onJump={() => {}} />);
    const pill = container.querySelector('button')!;
    rerender(<JumpToLatestPill visible hasNew={false} onJump={() => {}} />);
    expect(container.querySelector('button')).toBe(pill);
    expect(pill).toHaveAttribute('data-state', 'open');
    expect(pill).not.toHaveAttribute('inert');
    expect(screen.getByRole('button')).toBe(pill);
  });

  it('renders icon-only (no visible text) when visible without new messages', () => {
    render(<JumpToLatestPill visible hasNew={false} onJump={() => {}} />);
    expect(screen.getByRole('button').textContent).toBe('');
  });

  it('shows the new-message count when hasNew', () => {
    render(<JumpToLatestPill visible hasNew newCount={3} onJump={() => {}} />);
    expect(screen.getByRole('button')).toHaveTextContent('3');
  });

  it('stays icon-only when hasNew but count is 0', () => {
    render(<JumpToLatestPill visible hasNew newCount={0} onJump={() => {}} />);
    expect(screen.getByRole('button').textContent).toBe('');
  });

  // A view left above a reply still arriving must not read as a finished one.
  it("carries the agent's mark, and says so, while a turn runs out of sight", () => {
    const { container, rerender } = render(<JumpToLatestPill visible hasNew={false} live onJump={() => {}} />);
    expect(container.querySelector('.breathing-dot')).not.toBeNull();
    expect(screen.getByRole('button')).toHaveAccessibleName(/still arriving/);
    rerender(<JumpToLatestPill visible hasNew={false} onJump={() => {}} />);
    expect(container.querySelector('.breathing-dot')).toBeNull();
    expect(screen.getByRole('button')).toHaveAccessibleName('Scroll to latest message');
  });

  it('shows no mark while closed', () => {
    const { container } = render(<JumpToLatestPill visible={false} hasNew={false} live onJump={() => {}} />);
    expect(container.querySelector('.breathing-dot')).toBeNull();
  });

  it('calls onJump when clicked', () => {
    const onJump = vi.fn();
    render(<JumpToLatestPill visible hasNew={false} onJump={onJump} />);
    fireEvent.click(screen.getByRole('button'));
    expect(onJump).toHaveBeenCalledTimes(1);
  });

  it('exposes an accessible label', () => {
    render(<JumpToLatestPill visible hasNew={false} onJump={() => {}} />);
    expect(screen.getByRole('button')).toHaveAttribute('aria-label');
  });
});
