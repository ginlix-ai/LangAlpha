import { beforeEach, describe, expect, it, vi } from 'vitest';
import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { MemoryRouter, useLocation } from 'react-router';
import { BrokeragesSection } from '../components/BrokeragesSection';

/** Which tab the section shows. What each one draws is its own test's. */

let gates: Record<string, Record<string, boolean | undefined>>;
vi.mock('@/components/nav/useNavItems', () => ({ useShellGates: () => gates }));
vi.mock('../components/Brokerages', () => ({ Brokerages: () => <p>the cards</p> }));
vi.mock('@/pages/Orders/Orders', () => ({ default: () => <p>the orders</p> }));

function At() {
  return <output>{useLocation().search}</output>;
}
const open = (search: string) =>
  render(
    <MemoryRouter initialEntries={[`/plugins${search}`]}>
      <BrokeragesSection />
      <At />
    </MemoryRouter>,
  );

beforeEach(() => {
  gates = { finance: { orders: true, orderHistory: true } };
});

describe('the Brokerages section', () => {
  it('is the cards alone, with no tabs, for someone with no broker and no orders', () => {
    gates = { finance: { orders: false, orderHistory: false } };
    open('?tab=brokerages');
    expect(screen.getByText('the cards')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Orders' })).toBeNull();
  });

  it('opens on the orders for someone who has any, at an address that opens there again', async () => {
    open('?tab=brokerages');
    expect(await screen.findByText('the orders')).toBeInTheDocument();
    expect(screen.getByRole('status')).toHaveTextContent('?tab=brokerages&view=orders');
  });

  it('opens on the cards for a broker that has placed nothing, with orders on offer', () => {
    gates = { finance: { orders: true, orderHistory: false } };
    open('?tab=brokerages');
    expect(screen.getByText('the cards')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Orders' })).toBeInTheDocument();
  });

  it('waits for the answer before it picks a tab', async () => {
    gates = { finance: { orders: true, orderHistory: undefined } };
    const page = () => (
      <MemoryRouter initialEntries={['/plugins?tab=brokerages']}>
        <BrokeragesSection />
        <At />
      </MemoryRouter>
    );
    const { rerender } = render(page());
    expect(screen.queryByText('the cards')).toBeNull();
    expect(screen.getByText('?tab=brokerages')).toBeInTheDocument();
    gates = { finance: { orders: true, orderHistory: true } };
    rerender(page());
    expect(await screen.findByText('the orders')).toBeInTheDocument();
    expect(screen.getByText('?tab=brokerages&view=orders')).toBeInTheDocument();
  });

  it('opens on the cards when the answer never comes', () => {
    vi.useFakeTimers();
    gates = { finance: { orders: true, orderHistory: undefined } };
    open('?tab=brokerages');
    expect(screen.queryByText('the cards')).toBeNull();
    act(() => vi.advanceTimersByTime(3_000));
    vi.useRealTimers();
    expect(screen.getByText('the cards')).toBeInTheDocument();
    expect(screen.getByText('?tab=brokerages&view=connections')).toBeInTheDocument();
  });

  it('keeps a reader on the connections they asked for', () => {
    open('?tab=brokerages&view=connections');
    expect(screen.getByText('the cards')).toBeInTheDocument();
  });

  it('opens a linked order whatever the gate says', async () => {
    gates = { finance: {} };
    open('?tab=brokerages&view=orders&detail=order:a-1');
    expect(await screen.findByText('the orders')).toBeInTheDocument();
  });

  it('gives a broker\'s own page the column, without the tabs', () => {
    open('?tab=brokerages&view=orders&detail=brokerage:moomoo');
    expect(screen.getByText('the cards')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Orders' })).toBeNull();
  });

  it('leaves one tab\'s filters behind on the way to another', async () => {
    open('?tab=brokerages&view=orders&vendor=moomoo&detail=order:a-1');
    await userEvent.click(screen.getByRole('button', { name: 'Connections' }));
    expect(screen.getByText('the cards')).toBeInTheDocument();
    expect(screen.getByRole('status')).toHaveTextContent('?tab=brokerages&view=connections');
    expect(screen.getByRole('button', { name: 'Connections' })).toHaveAttribute('aria-pressed', 'true');
  });
});
