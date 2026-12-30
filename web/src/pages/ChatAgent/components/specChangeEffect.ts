import type { useTranslation } from 'react-i18next';

import type { ComputerProviderOption } from '@/types/api';

type Translate = ReturnType<typeof useTranslation>['t'];

/** What a size change does to the computer and what it keeps, said before the
 *  user asks for it. A provider that isn't known is taken to keep only files. */
export function specChangeEffect(
  t: Translate,
  isRunning: boolean,
  provider: Pick<ComputerProviderOption, 'keeps_disk_on_resize'> | null | undefined,
): string {
  if (provider?.keeps_disk_on_resize) {
    return isRunning
      ? t('computers:computer.spec.keptRunning', 'Your files and installed programs move to the new spec, and the computer restarts. Running apps close, and temporary files and data stored in Docker are cleared. Workspaces on it are unavailable for a minute or two.')
      : t('computers:computer.spec.keptStopped', 'Your files and installed programs move to the new spec. Temporary files and data stored in Docker are cleared. The computer cannot start for a minute or two while they move.');
  }
  const what = isRunning
    ? t('computers:computer.spec.descRunning', 'Every workspace on this computer is backed up first. The computer is then recreated at the new spec and your files are restored. Workspaces on it are unavailable for a few minutes.')
    : t('computers:computer.spec.descStopped', 'Every workspace on this computer is backed up first. The new spec applies the next time the computer starts, and your files are restored then.');
  return `${what} ${t('computers:computer.spec.notKept', "Installed packages, caches and running apps aren't kept. The Agent reinstalls what it needs.")}`;
}
