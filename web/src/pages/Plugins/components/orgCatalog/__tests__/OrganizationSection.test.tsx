import { beforeEach, describe, expect, it, vi } from 'vitest';
import { screen, within } from '@testing-library/react';
import '@testing-library/jest-dom';
import { renderWithProviders } from '@/test/utils';
import type { CatalogList } from '@/types/orgCatalog';
import { OrganizationSection } from '../OrganizationSection';
import { list, summary } from './fixtures';

const state = vi.hoisted(() => ({
  enabled: true,
  list: undefined as CatalogList | undefined,
  error: null as Error | null,
  asked: [] as boolean[],
}));

vi.mock('@/hooks/useOrgCatalog', () => ({
  useOrgCatalogEnabled: () => state.enabled,
  useOrgCatalog: (enabled: boolean) => {
    state.asked.push(enabled);
    return { data: enabled ? state.list : undefined, error: enabled ? state.error : null, refetch: vi.fn() };
  },
}));

// Four days after the fixture's live version, so its note still counts as recent.
vi.mock('@/hooks/useNow', () => ({ useNow: () => Date.parse('2026-12-14T00:00:00Z') }));

const waitingItem = summary({
  item_id: 'i-new',
  name: 'comps-screen',
  description: 'Screens comparable companies',
  live_version: 1,
  last_version: 1,
  audience: { org: false, teams: [] },
  reaches_me: false,
  waiting: true,
  live_note: null,
});

beforeEach(() => {
  state.enabled = true;
  state.asked = [];
  state.error = null;
  state.list = list({ items: [summary(), waitingItem] });
});

describe('OrganizationSection', () => {
  it('shows a deployer what waits on them first, with Deploy, and the rest below', () => {
    state.list = list({ items: [summary(), waitingItem], deployer: { org: true, teams: [] } });
    renderWithProviders(<OrganizationSection />);
    const waiting = screen.getByRole('heading', { name: 'Waiting for you' }).closest('section')!;
    expect(within(waiting).getByText('comps-screen')).toBeInTheDocument();
    expect(within(waiting).getByRole('button', { name: 'Deploy' })).toBeInTheDocument();
    // "No audience yet" is why it waits.
    expect(within(waiting).getByText('No audience yet')).toBeInTheDocument();
    const rest = screen.getByRole('heading', { name: 'From your organization' }).closest('section')!;
    expect(within(rest).getByText('dcf-model')).toBeInTheDocument();
    expect(within(rest).queryByText('comps-screen')).not.toBeInTheDocument();
  });

  it('shows a member who deploys nothing no waiting strip, and every item in one section', () => {
    renderWithProviders(<OrganizationSection />);
    expect(screen.queryByText('Waiting for you')).not.toBeInTheDocument();
    expect(screen.queryByRole('button', { name: 'Deploy' })).not.toBeInTheDocument();
    expect(screen.getByText('dcf-model')).toBeInTheDocument();
    expect(screen.getByText('comps-screen')).toBeInTheDocument();
  });

  it('a team admin is a deployer too', () => {
    state.list = list({ items: [waitingItem], deployer: { org: false, teams: [{ id: 't-1', name: 'Research' }] } });
    renderWithProviders(<OrganizationSection />);
    expect(screen.getByText('Waiting for you')).toBeInTheDocument();
  });

  it('says on a card whom it reaches, and the note of a version made live lately', () => {
    renderWithProviders(<OrganizationSection />);
    const card = screen.getByTestId('org-item-i-1');
    expect(within(card).getByText('Live v3')).toBeInTheDocument();
    expect(within(card).getByText('Whole organization')).toBeInTheDocument();
    expect(within(card).getAllByText('Reaches you').length).toBeGreaterThan(0);
    expect(within(card).getByText(/Uses the new WACC sheet/)).toBeInTheDocument();
  });

  it('says the catalog failed to load rather than showing it as empty', () => {
    state.list = undefined;
    state.error = new Error('Network Error');
    renderWithProviders(<OrganizationSection />);
    expect(screen.getByText(/Couldn't load your organization's skills/)).toBeInTheDocument();
  });

  it('renders nothing and asks nothing while the catalog is off for the account', () => {
    state.enabled = false;
    const { container } = renderWithProviders(<OrganizationSection />);
    expect(container).toBeEmptyDOMElement();
    expect(state.asked.every((asked) => asked === false)).toBe(true);
  });

  it('answers the page search, by name or by what a skill does', () => {
    const { rerender } = renderWithProviders(<OrganizationSection query="comps" />);
    expect(screen.getByText('comps-screen')).toBeInTheDocument();
    expect(screen.queryByText('dcf-model')).not.toBeInTheDocument();
    rerender(<OrganizationSection query="cash flow" />);
    expect(screen.getByText('dcf-model')).toBeInTheDocument();
    rerender(<OrganizationSection query="nothing here" />);
    expect(screen.queryByRole('heading')).not.toBeInTheDocument();
  });
});
