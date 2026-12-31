import type { useTranslation } from 'react-i18next';

import { formatBytes } from '@/lib/format';
import type { Computer, ComputerMove } from '@/types/api';

import { providerLabel } from './providerUi';

/** Where a move goes, by name: the computer it goes to, or the provider its own computer is put on. */
export function computerMoveTargetName(
  move: ComputerMove,
  computers: readonly Pick<Computer, 'computer_id' | 'name'>[] | undefined,
  t: ReturnType<typeof useTranslation>['t'],
): string {
  if (!move.target_computer_id) return move.target_kind ? providerLabel(move.target_kind, t) : '';
  return computers?.find((c) => c.computer_id === move.target_computer_id)?.name ?? move.target_name ?? '';
}

const GIB = 2 ** 30;

/** To the last digit `formatBytes` shows of so many gigabytes. */
function toShown(bytes: number, round: (n: number) => number): number {
  const digits = bytes >= 10 * GIB ? 1 : 10;
  return bytes < GIB ? bytes : (round((bytes / GIB) * digits) / digits) * GIB;
}

/** Rounded up, and the room there is down, so what does not fit never reads as the room there is. */
export function neededBytes(bytes: number, locale: string): string {
  return formatBytes(toShown(bytes, Math.ceil), locale);
}

export function freeBytes(bytes: number, locale: string): string {
  return formatBytes(toShown(bytes, Math.floor), locale);
}
