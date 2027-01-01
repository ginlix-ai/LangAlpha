import { beforeEach, describe, expect, it, vi } from 'vitest';
import { renderWithProviders } from '@/test/utils';
import { DiscoverSummary } from '../DiscoverSummary';

const state = { org: [] as unknown[], entries: [] as unknown[] };
vi.mock('@/hooks/useAccount', () => ({ useAccount: () => ({ organizationName: 'Northfield' }) }));
vi.mock('@/hooks/useOrgCatalog', () => ({
  useOrgCatalogEnabled: () => true,
  useOrgCatalog: (on: boolean) => ({ data: on ? { items: state.org } : undefined }),
}));
vi.mock('@/hooks/usePlugins', () => ({ useMarketplace: () => ({ data: { configured: true, entries: state.entries } }) }));

const line = () => renderWithProviders(<DiscoverSummary scope="skills" />).container.textContent;
const collection = { name: 'dcf', category: 'research', auth: null, installed: false };

describe('DiscoverSummary on Skills', () => {
  beforeEach(() => {
    state.org = [];
    state.entries = [];
  });

  it("counts the organization's skills, and no zero beside them", () => {
    state.org = [{}, {}, {}, {}];
    expect(line()).toBe('4 skills from Northfield');
  });

  it('counts both where there are both, and says zero where there is nothing', () => {
    expect(line()).toBe('0 skill collections');
    state.org = [{}];
    state.entries = [collection];
    expect(line()).toBe('1 skill collection·1 skill from Northfield');
  });
});
