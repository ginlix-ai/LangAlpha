/**
 * The People dialog's team row: the team's name and how many people it
 * brings, a plain line when its people cannot be read, and team search
 * only for someone who may manage the workspace.
 */
import { describe, expect, it, vi } from 'vitest';
import { fireEvent, render, screen } from '@testing-library/react';
import type { AccountTeam } from '@/types/api';
import type { AudienceTeam } from '@/hooks/useSharedWorkspaces';
import { TeamSection } from '../TeamSection';

const MINE: AccountTeam[] = [{ id: 't1', name: 'Semis desk', role: 'admin' }, { id: 't2', name: 'Macro pod', role: 'member' }];
const SEMIS: AudienceTeam = {
  id: 't1',
  name: 'Semis desk',
  people: ['a', 'b', 'c'].map((id) => ({ user_id: id, name: id, email: null, avatar_url: null, role: 'member', active: true, listed: false })),
  loading: false,
  failed: false,
};

function row(props: Partial<Parameters<typeof TeamSection>[0]> = {}) {
  const onChange = vi.fn();
  render(
    <TeamSection
      teams={[SEMIS]} canManage myTeams={MINE} busy={false}
      onChange={onChange} {...props}
    />,
  );
  return onChange;
}

describe('TeamSection', () => {
  it('names the team and how many people it brings', () => {
    row();
    const team = screen.getByTestId('shared-team-row');
    expect(team.textContent).toContain('Semis desk');
    expect(team.textContent).toContain('3 people');
  });

  it("says when the team's people cannot be read, and still names it", () => {
    row({ teams: [{ ...SEMIS, people: undefined, failed: true }] });
    const team = screen.getByTestId('shared-team-row');
    expect(team.textContent).toContain('Semis desk');
    expect(team.textContent).toContain("can't be loaded");
  });

  it('offers no change to someone who may not manage the workspace', () => {
    row({ canManage: false });
    expect(screen.queryByRole('button')).toBeNull();
    expect(screen.queryByRole('combobox')).toBeNull();
  });

  it('adds a team alongside the existing one and can remove either independently', () => {
    const onChange = row();
    const search = screen.getByRole('combobox', { name: 'Teams' });
    fireEvent.change(search, { target: { value: 'macro' } });
    fireEvent.click(screen.getByText('Macro pod'));
    expect(onChange).toHaveBeenLastCalledWith(['t1', 't2']);
    fireEvent.click(screen.getByRole('button', { name: 'Remove Semis desk' }));
    expect(onChange).toHaveBeenLastCalledWith([]);
  });

  it('hides search when all available teams are selected or the limit is reached', () => {
    row({ myTeams: [MINE[0]] });
    row({ teams: Array.from({ length: 32 }, (_, i) => ({ ...SEMIS, id: String(i) })) });
    expect(screen.queryByRole('combobox')).toBeNull();
  });

  it('offers a manager with no team named a choice of theirs', () => {
    row({ teams: [] });
    expect(screen.getByRole('combobox', { name: 'Teams' })).toBeVisible();
  });
});
