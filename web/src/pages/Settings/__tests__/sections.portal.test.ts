/** Where the account portal's pages join the Account group, whichever packs the server runs. */
import { describe, expect, it } from 'vitest';
import { offeredPacks } from '@/packs/offered';
import { GROUPS, portalIndex, sectionOffered } from '../sections';

const account = GROUPS.find((group) => group.id === 'account')!;

function shown(packs: string[], portalListed: boolean) {
  return account.sections.filter((section) => sectionOffered(section, portalListed, offeredPacks(packs)));
}

describe("the portal's place in the Account group", () => {
  it("goes after finance's section while the server runs finance", () => {
    expect(account.portalAfter).toBe('preferences');
    const sections = shown(['finance'], true);
    expect(portalIndex(account, sections)).toBe(sections.indexOf('preferences') + 1);
  });

  it("goes after base's own section, not to the group's end, where finance's is not drawn", () => {
    expect(account.basePortalAfter).toBe('account');
    expect(portalIndex(account, shown([], true))).toBe(1);
    // A section base draws after its anchor stays after the portal's pages.
    expect(portalIndex(account, ['account', 'plan'])).toBe(1);
  });

  it('goes last where neither anchor is drawn', () => {
    expect(portalIndex(account, ['plan'])).toBe(1);
    expect(portalIndex({ ...account, portalAfter: undefined, basePortalAfter: undefined }, ['account', 'plan'])).toBe(2);
  });
});
