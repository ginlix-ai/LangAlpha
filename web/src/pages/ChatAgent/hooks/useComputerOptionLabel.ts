import { useTranslation } from 'react-i18next';

import type { Computer } from '@/types/api';

import { isComputerPreparing } from '../utils/computerStatus';
import { useComputerSource } from './useComputerSource';

/** How a dropdown of `computers` names each: what it runs on where that tells it apart, and whether it is the primary or still preparing. */
export function useComputerOptionLabel(
  computers: readonly Computer[],
  options: { enabled: boolean },
): (computer: Computer) => string {
  const { t } = useTranslation();
  const sourceOf = useComputerSource(computers, options);
  return (computer) => {
    const source = sourceOf(computer);
    const name = source ? t('computer.nameWithSource', '{{name}} · {{source}}', { name: computer.name, source }) : computer.name;
    const preparing = isComputerPreparing(computer);
    if (computer.is_primary) {
      return preparing
        ? t('computers:computer.primaryPreparingOption', '{{name}} (Primary, Preparing)', { name })
        : t('computer.primaryOption', '{{name}} (Primary)', { name });
    }
    return preparing ? t('computers:computer.preparingOption', '{{name}} (Preparing)', { name }) : name;
  };
}
