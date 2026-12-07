import packParts from 'virtual:packs/onboarding';
import { mergeSlot, type Placed } from '@/packs/merge';
import { offeredEntries, perOffered, type OfferedPacks } from '@/packs/offered';
import { BASE_OWNER, PackClash } from '@/packs/types';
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
      { id: 'analyst', visual: 'analystThread' },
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

interface OwnedIntro {
  intro: PageIntroDef;
  owner: string;
  /** Who adds each step: the intro's owner, or the pack that placed it. */
  stepOwners: ReadonlyMap<string, string>;
}

/**
 * An intro opens on a step every deployment shows. Filtering out a pack not
 * offered can bring any step before the owner's first one to the front, so
 * each of those is held to the rule, not only the first.
 */
function checkOpening({ intro, owner, stepOwners }: OwnedIntro): void {
  for (const step of intro.steps) {
    if (!shownEverywhere(step)) {
      throw new PackClash(`the ${intro.id} intro can open on "${step.id}", which only the hosted platform shows`);
    }
    if (stepOwners.get(step.id) === owner) return;
  }
}

function withSteps(owned: OwnedIntro, placed: readonly Placed<PageIntroStepDef>[]): OwnedIntro {
  const stepOwners = new Map(owned.intro.steps.map((step) => [step.id, owned.owner]));
  if (!placed.length) return { ...owned, stepOwners };
  for (const { pack, entry } of placed) stepOwners.set(entry.id, pack);
  const steps = mergeSlot<PageIntroStepDef>(`steps of the ${owned.intro.id} intro`, owned.intro.steps, placed, (step) => step.id);
  // `checkOpening` is what makes the first step one every deployment shows.
  const merged = { ...owned, intro: { ...owned.intro, steps: steps as PageIntroDef['steps'] }, stepOwners };
  checkOpening(merged);
  return merged;
}

/** Every intro of base and the build's packs, each step a pack adds in its intro, and who owns what. */
function ownedIntros(): OwnedIntro[] {
  const owners = new Map<string, string>();
  const intros = mergeSlot<PageIntroDef>(
    'page intros',
    BASE_INTROS,
    packParts.flatMap(({ pack, part }) => (part.intros ?? []).map(({ place, ...entry }) => {
      owners.set(entry.id, pack);
      return { pack, place, entry };
    })),
    (intro) => intro.id,
  );
  const steps = new Map<string, Placed<PageIntroStepDef>[]>();
  for (const { pack, part } of packParts) {
    for (const { intro, place, step } of part.introSteps ?? []) {
      if (!intros.some((held) => held.id === intro)) {
        throw new PackClash(`page intros: ${pack} adds "${step.id}" to the ${intro} intro, which nothing holds`);
      }
      steps.set(intro, [...(steps.get(intro) ?? []), { pack, place, entry: step }]);
    }
  }
  return intros.map((intro) => withSteps(
    { intro, owner: owners.get(intro.id) ?? BASE_OWNER, stepOwners: new Map() },
    steps.get(intro.id) ?? [],
  ));
}

const OWNED_INTROS = ownedIntros();

function pageIntros(offered: OfferedPacks): PageIntroDef[] {
  return offeredEntries(OWNED_INTROS, ({ owner }) => owner, offered).map(({ intro, stepOwners }) => {
    const steps = offeredEntries<PageIntroStepDef>(intro.steps, (step) => stepOwners.get(step.id), offered);
    // `checkOpening` held every step that can come first to the rule.
    return steps === intro.steps ? intro : { ...intro, steps: steps as PageIntroDef['steps'] };
  });
}

/** Base's intros and those of the packs offered, with each step such a pack adds in its intro. */
export const introsFor = perOffered(pageIntros);

/** Base's intros and the build's packs', with each step a pack adds in its intro. */
export const PAGE_INTROS: PageIntroDef[] = introsFor();
