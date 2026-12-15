// Checked by `pnpm typecheck`, never run. Every pack's slot file, held to the
// part type its slot declares in `src/packs/slots/<slot>.virtual.d.ts`. The
// plugin imports a slot file through a module typed only by that declaration,
// so without this row a default of the wrong shape would type-check. The
// default must be the part type itself, not a shape that happens to fit it,
// which is what makes each slot file annotate its default export.
// `slotFiles.test.ts` fails when a slot file on disk has no row here.
import type { PackEntry } from '../types';

type Same<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
type PartOf<Parts> = Parts extends readonly PackEntry<infer Part>[] ? Part : never;
type Fills<File extends { default: unknown }, Slot extends { default: unknown }> = Same<File['default'], PartOf<Slot['default']>>;
type Holds<T extends true> = T;

export type SlotParts = [
  Holds<Fills<typeof import('../finance/slots/automationCards'), typeof import('virtual:packs/automationCards')>>,
  Holds<Fills<typeof import('../finance/slots/automationForms'), typeof import('virtual:packs/automationForms')>>,
  Holds<Fills<typeof import('../finance/slots/automationTriggers'), typeof import('virtual:packs/automationTriggers')>>,
  Holds<Fills<typeof import('../finance/slots/automations'), typeof import('virtual:packs/automations')>>,
  Holds<Fills<typeof import('../finance/slots/bridge'), typeof import('virtual:packs/bridge')>>,
  Holds<Fills<typeof import('../finance/slots/bridgeProtocol'), typeof import('virtual:packs/bridgeProtocol')>>,
  Holds<Fills<typeof import('../finance/slots/brokerages'), typeof import('virtual:packs/brokerages')>>,
  Holds<Fills<typeof import('../finance/slots/chat'), typeof import('virtual:packs/chat')>>,
  Holds<Fills<typeof import('../finance/slots/chatPanels'), typeof import('virtual:packs/chatPanels')>>,
  Holds<Fills<typeof import('../finance/slots/chatStatus'), typeof import('virtual:packs/chatStatus')>>,
  Holds<Fills<typeof import('../finance/slots/chatStream'), typeof import('virtual:packs/chatStream')>>,
  Holds<Fills<typeof import('../finance/slots/chatTools'), typeof import('virtual:packs/chatTools')>>,
  Holds<Fills<typeof import('../finance/slots/chatView'), typeof import('virtual:packs/chatView')>>,
  Holds<Fills<typeof import('../finance/slots/commandReports'), typeof import('virtual:packs/commandReports')>>,
  Holds<Fills<typeof import('../finance/slots/commentAnchors'), typeof import('virtual:packs/commentAnchors')>>,
  Holds<Fills<typeof import('../finance/slots/desktopSettings'), typeof import('virtual:packs/desktopSettings')>>,
  Holds<Fills<typeof import('../finance/slots/filePanel'), typeof import('virtual:packs/filePanel')>>,
  Holds<Fills<typeof import('../finance/slots/introMarks'), typeof import('virtual:packs/introMarks')>>,
  Holds<Fills<typeof import('../finance/slots/introScenes'), typeof import('virtual:packs/introScenes')>>,
  Holds<Fills<typeof import('../finance/slots/menubar'), typeof import('virtual:packs/menubar')>>,
  Holds<Fills<typeof import('../finance/slots/onboarding'), typeof import('virtual:packs/onboarding')>>,
  Holds<Fills<typeof import('../finance/slots/palette'), typeof import('virtual:packs/palette')>>,
  Holds<Fills<typeof import('../finance/slots/paletteKinds'), typeof import('virtual:packs/paletteKinds')>>,
  Holds<Fills<typeof import('../finance/slots/plugins'), typeof import('virtual:packs/plugins')>>,
  Holds<Fills<typeof import('../finance/slots/settings'), typeof import('virtual:packs/settings')>>,
  Holds<Fills<typeof import('../finance/slots/settingsMeta'), typeof import('virtual:packs/settingsMeta')>>,
  Holds<Fills<typeof import('../finance/slots/shell'), typeof import('virtual:packs/shell')>>,
  Holds<Fills<typeof import('../finance/slots/wakeups'), typeof import('virtual:packs/wakeups')>>,
  Holds<Fills<typeof import('../finance/slots/welcomeOffer'), typeof import('virtual:packs/welcomeOffer')>>,
  Holds<Fills<typeof import('../../../examples/packs/example/slots/shell'), typeof import('virtual:packs/shell')>>,
  Holds<Fills<typeof import('../../../examples/packs/example/slots/refusals'), typeof import('virtual:packs/refusals')>>,
  Holds<Fills<typeof import('../../../packs/calls/slots/shell'), typeof import('virtual:packs/shell')>>,
  Holds<Fills<typeof import('../../../packs/calls/slots/refusals'), typeof import('virtual:packs/refusals')>>,
  Holds<Fills<typeof import('../../../packs/desk/slots/shell'), typeof import('virtual:packs/shell')>>,
  Holds<Fills<typeof import('../../../packs/desk/slots/chat'), typeof import('virtual:packs/chat')>>,
  Holds<Fills<typeof import('../../../packs/desk/slots/chatTools'), typeof import('virtual:packs/chatTools')>>,
  Holds<Fills<typeof import('../../../packs/desk/slots/refusals'), typeof import('virtual:packs/refusals')>>,
  Holds<Fills<typeof import('../../../packs/usage/slots/shell'), typeof import('virtual:packs/shell')>>,
  Holds<Fills<typeof import('../../../packs/usage/slots/settingsMeta'), typeof import('virtual:packs/settingsMeta')>>,
  Holds<Fills<typeof import('../../../packs/usage/slots/settings'), typeof import('virtual:packs/settings')>>,
];
