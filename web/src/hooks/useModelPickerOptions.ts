import { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { useNavigate } from 'react-router';
import { useOpenConsolePage } from '@/components/AccountPortal/PortalHost';
import type { ModelRowStatus } from '@/components/ui/chat-input.modelPicker';
import { modelRefusedBy, modelRuleRowKey } from '@/lib/accountRules';
import { claudeCodeHold, isClaudeCodeModel } from '@/lib/claudeCode';
import { creditsRefused, pickerPlanHold, planOutOf } from '@/lib/claudeCodePlan';
import { followErrorLink } from '@/lib/desktop';
import { catalogBrandOf, modelGroups } from '@/lib/modelGroups';
import { useMediumHold } from '@/pages/ChatAgent/hooks/useMediumAction';
import { useAccount } from './useAccount';
import { usePlanReader } from './useClaudeCodePlan';
import { useStepsHold } from './useClaudeCodeSteps';
import { useFavoriteModels } from './useFavoriteModels';
import { useLapsedSignIn } from './useLapsedSignIn';
import { usePreferences } from './usePreferences';
import { useProviderCatalog } from './useProviderCatalog';
import { useTurnModels } from './useTurnModels';

/** The composer and hand-off picker evaluate a row on the computer and plan
 *  that would run the turn. The picker supplies its clock as holds expire. */
export function useModelPickerOptions(
  { surface, workspaceId: selectedWorkspaceId, claudeCodeAllowed }: {
    surface: 'home' | 'workspace' | 'handoff';
    workspaceId: string | null;
    claudeCodeAllowed: boolean;
  },
) {
  const chiefOfStaff = surface === 'home';
  const { t } = useTranslation();
  const navigate = useNavigate();
  const openConsole = useOpenConsolePage();
  const { preferences } = usePreferences();
  const turn = useTurnModels(chiefOfStaff, selectedWorkspaceId);
  const { models, payers, metadata, taskCostBaseline, keylessModels, validModelNames, isLoading } = turn.catalog;
  const { entryFor } = useProviderCatalog();
  const groups = useMemo(() => modelGroups({
    models,
    payers,
    brandOf: catalogBrandOf(entryFor, models),
  }), [models, payers, entryFor]);

  const favorites = useFavoriteModels();
  const account = useAccount();
  const lapsedSignIn = useLapsedSignIn();
  const { claudeCode } = turn;
  const mediumHold = useMediumHold(claudeCode.state === 'needs_bigger_computer' ? claudeCode.smallComputerId : null);
  const stepsHold = useStepsHold(claudeCode, chiefOfStaff, selectedWorkspaceId, claudeCodeAllowed);
  const planReader = usePlanReader();
  const rowStatus = (m: string, now: number): ModelRowStatus => {
    // A favorite or a thread's model a rule keeps a turn off stays listed and
    // says which rule; nothing the user does here frees it.
    const refusedBy = modelRefusedBy(account.policy, metadata, m);
    if (refusedBy) {
      const who = account.setterName(refusedBy);
      return { unavailable: t(modelRuleRowKey(refusedBy, metadata[m]), { who: who.start, whoMid: who.mid }) };
    }
    if (isClaudeCodeModel(metadata[m])) {
      if (!claudeCodeAllowed) return { unavailable: t('workspaces:sharedWorkspace.unavailable') };
      if (stepsHold) return stepsHold;
      if (mediumHold) return mediumHold;
      const hold = claudeCodeHold(claudeCode.state, turn.workspaceId, {
        home: chiefOfStaff, cliComputerName: claudeCode.cliComputerName,
      });
      if (hold) {
        const { link } = hold;
        return {
          unavailable: t(hold.messageKey, hold.messageValues),
          fix: link ? () => followErrorLink(link, navigate, openConsole) : undefined,
        };
      }
      const planOut = planOutOf(preferences?.other_preference);
      const planHold = pickerPlanHold(t, claudeCode.plan, planOut, m, { ...planReader, now });
      const credential = claudeCode.meter?.credential;
      if (planHold && credential && creditsRefused(claudeCode.plan, planOut, m, now)) {
        return { unavailable: planHold, check: { credential, checkAfter: claudeCode.meter?.checkAfter ?? null } };
      }
      if (planHold) return { unavailable: planHold };
    }
    const signIn = lapsedSignIn(m)?.reason;
    const tag = signIn === 'expired' ? t('models:modelAccess.status.needsReauth')
      : signIn === 'missing' ? t('models:modelAccess.status.notConnected')
      : undefined;
    // Only a composer can hold a selection while the user reconnects.
    if (surface === 'handoff' && (tag || keylessModels.has(m))) {
      return { unavailable: tag ?? t('models:modelAccess.status.notConnected') };
    }
    return { tag };
  };

  return {
    defaultModel: turn.defaultModel,
    validModelNames,
    isLoading,
    list: {
      metadata, payers, groups, taskCostBaseline, rowStatus,
      planMeter: claudeCode.meter,
      favorites: favorites.models,
      onToggleFavorite: (m: string, on: boolean) => on ? favorites.add(m) : favorites.remove(m),
    },
  };
}
