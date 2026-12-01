import packParts from 'virtual:packs/onboarding';
import { mergeSlot, type Placed } from '@/packs/merge';
import { offeredParts, perOffered, type OfferedPacks } from '@/packs/offered';
import { PackClash } from '@/packs/types';
import type { BaseIntroVisualId, PageIntroDef, PageIntroStepDef } from './types';

type BaseIntroId = 'chat' | 'thread' | 'automations';
type BaseStep = PageIntroStepDef & { visual: BaseIntroVisualId };

/**
 * Base's intros, one per page area, shown the first time the user lands there
 * (not all at once). Order matters only when several match one route: the
 * first unseen match wins.
 */
const BASE_INTROS = [
  {
    id: 'chat',
    // Workspace gallery + a workspace's thread gallery.
    matchRoute: (p) => p === '/chat' || /^\/chat\/(?!t\/)[^/]+$/.test(p),
    steps: [
      { id: 'modes', visual: 'twoModes' },
      {
        id: 'chiefOfStaff',
        visual: 'chiefOfStaffAnswer',
        // It answers from iMessage, and chat apps link through the hosted platform.
        platformOnly: true,
      },
      { id: 'ptc', visual: 'ptcSandbox' },
      { id: 'workspace', visual: 'workspaceGrid' },
      { id: 'create', visual: 'createWorkspace' },
    ],
  },
  {
    id: 'thread',
    // Any real thread; the personalization chat (__default__) keeps its own flow.
    matchRoute: (p) => /^\/chat\/t\/(?!__default__)/.test(p),
    steps: [
      { id: 'filePanel', visual: 'filePanel' },
      { id: 'memory', visual: 'memory' },
      { id: 'memo', visual: 'memo' },
      { id: 'share', visual: 'shareThread' },
    ],
  },
  {
    id: 'automations',
    matchRoute: (p) => p === '/automations',
    steps: [
      { id: 'trigger', visual: 'automationTrigger' },
      { id: 'ask', visual: 'automationAsk' },
      { id: 'feed', visual: 'automationFeed' },
      {
        id: 'delivery',
        visual: 'automationDelivery',
        // Chat apps link through the hosted platform.
        platformOnly: true,
      },
    ],
  },
] satisfies (PageIntroDef & { id: BaseIntroId; steps: [BaseStep & { platformOnly?: false }, ...BaseStep[]] })[];

function shownEverywhere(step: PageIntroStepDef): step is PageIntroStepDef & { platformOnly?: false } {
  return !step.platformOnly;
}

function withSteps(intro: PageIntroDef, placed: readonly Placed<PageIntroStepDef>[]): PageIntroDef {
  if (!placed.length) return intro;
  const [first, ...rest] = mergeSlot(`steps of the ${intro.id} intro`, intro.steps, placed, (step) => step.id);
  if (!shownEverywhere(first)) {
    throw new PackClash(`the ${intro.id} intro opens on "${first.id}", which only the hosted platform shows`);
  }
  return { ...intro, steps: [first, ...rest] };
}

function pageIntros(offered: OfferedPacks): PageIntroDef[] {
  const parts = offeredParts(packParts, offered);
  const intros = mergeSlot<PageIntroDef>(
    'page intros',
    BASE_INTROS,
    parts.flatMap(({ pack, part }) => (part.intros ?? []).map(({ place, ...entry }) => ({ pack, place, entry }))),
    (intro) => intro.id,
  );
  const steps = new Map<string, Placed<PageIntroStepDef>[]>();
  for (const { pack, part } of parts) {
    for (const { intro, place, step } of part.introSteps ?? []) {
      if (!intros.some((held) => held.id === intro)) {
        throw new PackClash(`page intros: ${pack} adds "${step.id}" to the ${intro} intro, which nothing holds`);
      }
      steps.set(intro, [...(steps.get(intro) ?? []), { pack, place, entry: step }]);
    }
  }
  return intros.map((intro) => withSteps(intro, steps.get(intro.id) ?? []));
}

/** Base's intros and those of the packs offered, with each step such a pack adds in its intro. */
export const introsFor = perOffered(pageIntros);

/** Base's intros and the build's packs', with each step a pack adds in its intro. */
export const PAGE_INTROS: PageIntroDef[] = introsFor();
