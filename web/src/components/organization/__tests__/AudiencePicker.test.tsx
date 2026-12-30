import { screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import { AudiencePicker } from '../AudiencePicker';

const teams = [{ id: 't1', name: 'Research' }, { id: 't2', name: 'Macro' }];
const base = { publicAllowed: true, onChange: vi.fn(), onTeam: vi.fn() };
const labels = () => screen.getAllByRole('radio').map((r) => r.closest('label')?.textContent);

describe('AudiencePicker', () => {
  it('offers anyone, the organization and each team, and tells the two kinds of choice apart', async () => {
    const onChange = vi.fn();
    const onTeam = vi.fn();
    renderWithProviders(<AudiencePicker value="public" publicAllowed teams={teams} onChange={onChange} onTeam={onTeam} />);
    expect(labels()).toEqual(['Anyone with the link', 'Members of your organization', 'Members of Research', 'Members of Macro']);
    await userEvent.click(screen.getByLabelText('Members of Macro'));
    expect(onTeam).toHaveBeenCalledWith('t2');
    await userEvent.click(screen.getByLabelText('Members of your organization'));
    expect(onChange).toHaveBeenCalledWith('organization');
  });

  it('shows a team the reader is not in as what the link is, not as a choice', () => {
    renderWithProviders(<AudiencePicker {...base} value="team" publicOffered={false} team={{ id: 't9', name: null }} teams={teams} />);
    expect(labels()).toEqual(['Members of your organization', 'Members of Research', 'Members of Macro', "A team you're not in"]);
    const other = screen.getByLabelText("A team you're not in");
    expect(other).toBeChecked();
    expect(other).toBeDisabled();
  });

  it('says the one audience there is with no control', () => {
    renderWithProviders(<AudiencePicker {...base} value="organization" publicOffered={false} />);
    expect(screen.getByText('Members of your organization')).toBeInTheDocument();
    expect(screen.queryByRole('radio')).toBeNull();
  });
});
