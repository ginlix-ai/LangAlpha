import { describe, expect, it, vi } from 'vitest';
import { render, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { ChipGroup } from '../chip-group';

const OPTIONS = [
  { value: 'a', label: 'Apples' },
  { value: 'b', label: 'Pears' },
] as const;

describe('ChipGroup', () => {
  it('picks any number, in the order picked', async () => {
    const onChange = vi.fn();
    render(<><span id="q">Fruit</span><ChipGroup labelledBy="q" values={['b']} onChange={onChange} options={OPTIONS} /></>);
    const group = screen.getByRole('group', { name: 'Fruit' });
    expect(within(group).getByRole('checkbox', { name: 'Pears' })).toBeChecked();
    await userEvent.click(within(group).getByRole('checkbox', { name: 'Apples' }));
    expect(onChange).toHaveBeenLastCalledWith(['b', 'a']);
  });

  it('picks one in single mode, a drawn chip named by its label', async () => {
    const onChange = vi.fn();
    render(
      <>
        <span id="q">Fruit</span>
        <ChipGroup
          mode="single"
          name="fruit"
          labelledBy="q"
          value="a"
          onChange={onChange}
          options={[...OPTIONS, { value: 'c', label: 'Plums', content: <svg data-testid="plum" /> }]}
        />
      </>,
    );
    const group = screen.getByRole('radiogroup', { name: 'Fruit' });
    expect(within(group).getByRole('radio', { name: 'Apples' })).toBeChecked();
    const plum = within(group).getByRole('radio', { name: 'Plums' });
    expect(plum.closest('label')).toHaveAttribute('title', 'Plums');
    expect(screen.getByTestId('plum').parentElement).toHaveAttribute('aria-hidden', 'true');
    await userEvent.click(plum);
    expect(onChange).toHaveBeenLastCalledWith('c');
  });
});
