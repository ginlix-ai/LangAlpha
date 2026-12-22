import { useState } from 'react';
import { expect, it, vi } from 'vitest';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { Link, MemoryRouter } from 'react-router';
import { BrokeragesSection } from '../components/BrokeragesSection';

/** A tab whose state costs something to load again stays mounted behind the others. */

const mounts = vi.hoisted(() => ({ kept: 0, plain: 0 }));
vi.mock('@/components/nav/useNavItems', () => ({ useShellGates: () => ({}) }));
vi.mock('../components/Brokerages', () => ({ Brokerages: () => <p>the cards</p> }));
vi.mock('../packParts', () => {
  const body = (name: 'kept' | 'plain') => function Body() {
    const [mount] = useState(() => ++mounts[name]);
    return <p>{`${name} ${mount}`}</p>;
  };
  const brokerageTabs = [
    { id: 'kept', labelKey: 'Kept', pack: 'p', Body: body('kept'), keepMounted: true },
    { id: 'plain', labelKey: 'Plain', pack: 'p', Body: body('plain') },
  ];
  return { pluginPartsFor: () => ({ brokerageTabs }) };
});

it('mounts a kept tab once, when it is first opened, and hides it behind the others', async () => {
  render(
    <MemoryRouter initialEntries={['/plugins?tab=brokerages&view=plain']}>
      <Link to="/plugins?tab=brokerages">Rail</Link>
      <BrokeragesSection />
    </MemoryRouter>,
  );
  const go = (name: string) => userEvent.click(screen.getByRole('button', { name }));
  expect(screen.getByText('plain 1')).toBeVisible();
  expect(mounts.kept).toBe(0);

  await go('Kept');
  expect(screen.getByText('kept 1')).toBeVisible();
  expect(screen.queryByText(/^plain/)).toBeNull();

  await go('Connections');
  expect(screen.getByText('the cards')).toBeVisible();
  expect(screen.getByText('kept 1')).not.toBeVisible();

  await go('Plain');
  expect(screen.getByText('plain 2')).toBeVisible();

  await go('Kept');
  expect(screen.getByText('kept 1')).toBeVisible();

  // The rail's link names no tab, so the section picks one again.
  await userEvent.click(screen.getByRole('link', { name: 'Rail' }));
  expect(screen.getByText('the cards')).toBeVisible();
  await go('Kept');
  expect(screen.getByText('kept 1')).toBeVisible();
  expect(mounts.kept).toBe(1);
});
