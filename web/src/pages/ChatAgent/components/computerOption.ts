import type { useTranslation } from 'react-i18next';

import type { Computer } from '@/types/api';

import { computerStatusUi, takesWorkspaces } from '../utils/computerStatus';
import { providerManagesSpec } from './providerUi';
import type { RadioCardOption } from './radioCardGroup';
import { effectiveTier } from './specChangeUi';
import { tierLabel } from './tierUi';

type Translate = ReturnType<typeof useTranslation>['t'];

/**
 * A picker card for one computer, described as the Computers dialog describes
 * it: `source` where that tells it apart, a tier only where the app sizes it.
 * Disabled while it cannot take a workspace.
 */
export function computerOption(t: Translate, computer: Computer, source: string | null): RadioCardOption<string> {
  const status = computerStatusUi(computer);
  return {
    value: computer.computer_id,
    title: computer.name,
    facts: [
      t(status.labelKey, status.fallback),
      ...(source ? [source] : []),
      ...(providerManagesSpec(computer.kind) ? [tierLabel(t, effectiveTier(computer))] : []),
      ...(typeof computer.workspace_count === 'number'
        ? [t('computer.workspaceCount', { count: computer.workspace_count })]
        : []),
    ],
    note: computer.is_primary ? t('computer.primaryBadge', 'Primary') : null,
    disabled: !takesWorkspaces(computer),
  };
}
