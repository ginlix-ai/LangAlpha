import { afterEach, describe, expect, it, vi } from 'vitest';
import { Briefcase } from 'lucide-react';
import { BUILD_PACKS, type OfferedPacks } from '../offered';

/**
 * A made-up second pack, `crm`, whose entries sit next to finance's, built
 * with finance into every table an entry point offers per server. Whichever
 * of the two the server runs, each `*For` builder gives the build's table
 * less the packs not offered, in the build's order, and never throws: an
 * anchor on finance's entry must not fail where finance is not offered.
 */

const SUBSETS: readonly (readonly string[])[] = [[], ['finance'], ['crm'], ['finance', 'crm']];
const OFFERED = new Map(SUBSETS.map((names) => [names, { has: (pack: string) => names.includes(pack) } satisfies OfferedPacks]));

/** `part` beside finance's own in a slot, as a build carrying both lists them. */
function withCrm(slot: string, part: object, exports: Record<string, unknown> = {}) {
  vi.doMock(`virtual:packs/${slot}`, async (importOriginal) => {
    const real = await importOriginal<{ default: { pack: string; part: object }[] }>();
    return { ...real, ...exports, default: [...real.default, { pack: 'crm', part }] };
  });
}

/**
 * Each subset's table against the build's: the same keys in the same order,
 * less those of a pack not offered. `crm` names crm's keys; a key neither
 * base's (what no pack offered leaves) nor crm's is finance's.
 */
function expectFiltered<T>(build: (offered: OfferedPacks) => readonly T[], keyOf: (entry: T) => string, crm: readonly string[]) {
  const all = build(BUILD_PACKS).map(keyOf);
  for (const key of crm) expect(all).toContain(key);
  const base = build(OFFERED.get(SUBSETS[0])!).map(keyOf);
  for (const names of SUBSETS) {
    const expected = all.filter((key) => base.includes(key) || (crm.includes(key) ? names.includes('crm') : names.includes('finance')));
    expect(build(OFFERED.get(names)!).map(keyOf), names.join('+') || 'none').toEqual(expected);
  }
  return all;
}

/** `key` sits right after `anchor` in the build's table. */
function expectAfter(all: readonly string[], key: string, anchor: string) {
  expect(all.indexOf(key)).toBe(all.indexOf(anchor) + 1);
}

afterEach(() => {
  vi.resetModules();
  vi.doUnmock('virtual:packs/onboarding');
  vi.doUnmock('virtual:packs/chatStatus');
  vi.doUnmock('virtual:packs/filePanel');
  vi.doUnmock('virtual:packs/automationTriggers');
  vi.doUnmock('virtual:packs/automationForms');
  vi.doUnmock('virtual:packs/settings');
  vi.doUnmock('virtual:packs/chat');
  vi.doUnmock('virtual:packs/shell');
});

describe('a second pack placed next to finance, for every set of the two a server runs', () => {
  it('page intros, their steps, the checklist and the announcements', async () => {
    vi.resetModules();
    withCrm('onboarding', {
      intros: [{ id: 'crm', matchRoute: () => false, steps: [{ id: 'crmIntro', visual: 'crm' }], place: { after: 'market' } }],
      introSteps: [
        { intro: 'thread', place: { after: 'chart' }, step: { id: 'crmThread', visual: 'crm' } },
        { intro: 'dashboard', place: { after: 'overview' }, step: { id: 'crmDashboard', visual: 'crm' } },
      ],
      tasks: [{ id: 'crmTask', titleKey: 'x', descKey: 'y', to: '/crm', place: { after: 'market' } }],
      announcements: [{ key: 'crmNews', releaseVersion: '2099.01.01', titleKey: 'x', bodyKey: 'y' }],
    });
    const { introsFor, deployedIntrosFor, tasksFor, deployedTasksFor, announcementsFor } = await import('@/pages/Onboarding/registry');
    for (const intros of [introsFor, deployedIntrosFor]) {
      expectAfter(expectFiltered(intros, (intro) => intro.id, ['crm']), 'crm', 'market');
      // Each intro a subset offers, with the steps of the packs it offers.
      for (const names of SUBSETS) {
        const steps = (id: string) => intros(OFFERED.get(names)!).find((intro) => intro.id === id)?.steps.map((step) => step.id);
        const thread = steps('thread')!;
        expect(thread.includes('chart')).toBe(names.includes('finance'));
        expect(thread.includes('crmThread')).toBe(names.includes('crm'));
        if (names.includes('crm')) expect(thread.indexOf('crmThread')).toBe(thread.indexOf(names.includes('finance') ? 'chart' : 'filePanel') + 1);
        // crm's step in finance's intro goes wherever that intro goes.
        expect(steps('dashboard')).toEqual(
          names.includes('finance') ? ['overview', ...(names.includes('crm') ? ['crmDashboard'] : []), 'customize', 'attach'] : undefined,
        );
      }
    }
    for (const tasks of [tasksFor, deployedTasksFor]) {
      expectAfter(expectFiltered(tasks, (task) => task.id, ['crmTask']), 'crmTask', 'market');
    }
    expectFiltered(announcementsFor, (announcement) => announcement.key, ['crmNews']);
  });

  it('the Status panel sections', async () => {
    vi.resetModules();
    withCrm('chatStatus', { sections: [{ id: 'crmSection', place: { after: 'watch' }, Section: () => null }] });
    const { statusSectionsFor } = await import('@/pages/ChatAgent/components/statusSections');
    // Base's own, as the panel lists them.
    const Section = () => null;
    const sectionsFor = statusSectionsFor(['needs', 'plan', 'working', 'wakeups', 'done'].map((id) => ({ id, Section })));
    expectAfter(expectFiltered(sectionsFor, (section) => section.id, ['crmSection']), 'crmSection', 'watch');
  });

  it('the file panel launchers and page actions', async () => {
    vi.resetModules();
    withCrm('filePanel', {
      tabs: { deal: {} },
      bodies: { deal: () => null },
      launchers: [{ key: 'deals', kind: 'deal', place: { after: 'chart' }, labelKey: 'x', icon: Briefcase, ask: () => ({}) }],
      pageActions: [{ key: 'crmAction', Action: () => null }],
    });
    const { liveViewsFor } = await import('@/pages/ChatAgent/components/filePanel/tabKinds');
    const { pageActionsFor } = await import('@/pages/ChatAgent/components/filePanel/packActions');
    const viewKey = (view: ReturnType<typeof liveViewsFor>[number]) => ('base' in view ? view.base : view.pack.key);
    expectAfter(expectFiltered(liveViewsFor, viewKey, ['deals']), 'deals', 'chart');
    expectFiltered(pageActionsFor, (action) => action.key, ['crmAction']);
  });

  it('the automation trigger picker and templates', async () => {
    vi.resetModules();
    withCrm('automationTriggers', { kinds: { deal: { place: { after: 'price' }, labelKey: 'x', line: () => '', sentence: () => '' } } });
    const { triggerChoicesFor } = await import('@/pages/Automations/utils/triggerKinds');
    expectAfter(expectFiltered(triggerChoicesFor, (choice) => choice.id, ['deal']), 'deal', 'price');

    vi.resetModules();
    vi.doUnmock('virtual:packs/automationTriggers');
    withCrm('automationForms', {
      templates: [{
        id: 'crm_followup', nameKey: 'x', descriptionKey: 'y', icon: Briefcase, runsIn: 'all', defaults: {},
        place: { menu: { after: 'price_alert' }, starters: { after: 'price_alert' } }, recurring: true,
      }],
    });
    const { templatesFor } = await import('@/pages/Automations/utils/templates');
    expectAfter(expectFiltered((offered) => templatesFor(offered).all, (tpl) => tpl.id, ['crm_followup']), 'crm_followup', 'price_alert');
    expectAfter(expectFiltered((offered) => templatesFor(offered).starterOrder, (id) => id, ['crm_followup']), 'crm_followup', 'price_alert');
    expectFiltered((offered) => templatesFor(offered).recurring, (tpl) => tpl.id, ['crm_followup']);
  });

  it('the Desktop settings rows', async () => {
    vi.resetModules();
    withCrm('settings', { desktopRows: [{ id: 'crmRow', group: 'menubar', place: { after: 'items' }, Row: () => null }] });
    const { desktopRowsFor } = await import('@/pages/Settings/panels/desktopRows');
    expectAfter(expectFiltered((offered) => desktopRowsFor(offered).menubar, (row) => row.id, ['crmRow']), 'crmRow', 'items');
    expectFiltered((offered) => desktopRowsFor(offered).panel, (row) => row.id, []);
  });

  it('the thumbs-down reasons', async () => {
    vi.resetModules();
    withCrm('chat', { issueCategories: [{ value: 'Wrong account', key: 'wrongAccount', place: { after: 'wrongTicker' } }] });
    const { issueCategoriesFor } = await import('@/pages/ChatAgent/components/thumbDownCategories');
    expectAfter(expectFiltered(issueCategoriesFor, (category) => category.key, ['wrongAccount']), 'wrongAccount', 'wrongTicker');
  });

  it('the warm order', async () => {
    vi.resetModules();
    withCrm(
      'shell',
      { routes: [{ section: 'crm', paths: ['/crm'], load: () => Promise.resolve({ default: () => null }), warm: { after: 'market' } }] },
      { usePackGates: () => ({}) },
    );
    const { warmOrderFor } = await import('@/lib/appRoutes');
    expectAfter(expectFiltered(warmOrderFor, (section) => section, ['crm']), 'crm', 'market');
  });
});
