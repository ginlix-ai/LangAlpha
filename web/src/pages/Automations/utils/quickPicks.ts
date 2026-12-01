import { KeyOwners } from '@/packs/merge';
import { BASE_OWNER } from '@/packs/types';
import { dayIn, instantAt, nextSlot } from './moments';
import { MORNING } from './timeOfDay';
import { PACK_MOMENTS } from './triggerForms';

export interface QuickPick {
  id: string;
  labelKey: string;
  at: Date;
}

/** The base moments, by the clock alone. */
const BASE_MOMENTS = [
  { id: 'inAnHour', labelKey: 'automation:quickInAnHour', at: (now: Date) => nextSlot(now, 60) },
  {
    id: 'tomorrowMorning',
    labelKey: 'automation:quickTomorrowMorning',
    at: (now: Date, tz: string) => instantAt(dayIn(now, tz).add({ days: 1 }), MORNING, tz),
  },
] as const;

const MOMENTS = (() => {
  const owners = new KeyOwners('automation moments');
  for (const { id } of BASE_MOMENTS) owners.claim(id, BASE_OWNER);
  for (const { id, pack } of PACK_MOMENTS) owners.claim(id, pack);
  return [...BASE_MOMENTS, ...PACK_MOMENTS];
})();

/** The one-click moments a one-time run is most often set for: the base
 *  ones, then the packs'. A pick that lands on the same instant as a later
 *  one (a reader in New York asking for tomorrow at nine, beside a market's
 *  nine) gives way to it. */
export function quickPicks(now: Date, tz: string): QuickPick[] {
  const picks = MOMENTS.map(({ id, labelKey, at }) => ({ id, labelKey, at: at(now, tz) }));
  return picks.filter((p, i) => !picks.some((q, j) => j > i && q.at.getTime() === p.at.getTime()));
}
