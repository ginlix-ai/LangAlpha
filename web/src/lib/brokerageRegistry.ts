import registries from 'virtual:packs/brokerages';
import { KeyOwners } from '@/packs/merge';
import type { OfferedPacks } from '@/packs/offered';
import type { BrokeragesPart } from '@/packs/slots/brokerages';

const owners = new KeyOwners('brokerage registry');
for (const { pack } of registries) owners.claim('registry', pack);

const keeper = registries[0];

/**
 * The build's brokerage registry. A vendor's switch and mark are drawn only for
 * a vendor this registry listed, so they reach it without asking which packs
 * the server runs.
 */
export const BROKERAGE_REGISTRY: BrokeragesPart | undefined = keeper?.part;

/** The registry to ask for the list: none where the server does not run the pack that keeps it. */
export function offeredBrokerageRegistry(offered: OfferedPacks): BrokeragesPart | undefined {
  return keeper && offered.has(keeper.pack) ? keeper.part : undefined;
}
