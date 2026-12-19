import { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { subscriptionKey } from '@/api/oauth';
import { CheckNowFor } from '@/components/modelAccess/PlanCheck';
import { NoticeAction, NoticeBody, type ComposerNotice, type ComposerNotices } from '@/components/ui/chat-input.notices';
import { getModelDisplayName } from '@/components/ui/chat-input.helpers';
import { useAllModels, type UseAllModelsResult } from '@/hooks/useAllModels';
import { hidePlanNearing, useNearingHidden, usePlanClock, usePlanOut } from '@/hooks/useClaudeCodePlan';
import { useClaudeCodeSteps } from '@/hooks/useClaudeCodeSteps';
import { usePayerLabel } from '@/hooks/usePayerLabel';
import { useProviderCatalog } from '@/hooks/useProviderCatalog';
import { useTurnClaudeCode } from '@/hooks/useWorkspaceClaudeCode';
import { isClaudeCodeModel } from '@/lib/claudeCode';
import {
  composerPlanLine, creditsRefused, pickerPlanHold, planNearing,
} from '@/lib/claudeCodePlan';
import type { DueSummary } from '../../hooks/useNextSummaryHint';
import type { useThreadModel } from '../../hooks/useThreadModel';
import type { useThreadSubagents } from '../../hooks/useThreadSubagents';
import type { FallbackSuggestion } from '../../session/types';
import {
  DefaultModelOfferNotice, HeldDefaultNotice, LapsedSignInNotice, SubagentsOfferNotice,
} from './modelNotices';

type NoticeCatalog = Pick<UseAllModelsResult, 'metadata' | 'payers' | 'isLoading' | 'unread'>;

export function useNoticeLabels({ metadata, payers, isLoading, unread }: NoticeCatalog) {
  const payerLabel = usePayerLabel();
  const { entryFor } = useProviderCatalog();
  return useMemo(() => ({
    name: (id: string) => getModelDisplayName(id, metadata),
    provider: (id: string) => {
      const provider = metadata[id]?.provider;
      return provider && (entryFor(provider)?.display_name ?? provider);
    },
    // A past reply may predate a change of plan, key or sign-in. Only the
    // current picker's payer tells us who would pay for the next send.
    payer: (id: string) => !isLoading && !unread && payers[id] ? payerLabel(payers[id]) : undefined,
  }), [metadata, payers, isLoading, unread, payerLabel, entryFor]);
}

type Labels = ReturnType<typeof useNoticeLabels>;

type ThreadModel = Pick<
  ReturnType<typeof useThreadModel>,
  'model' | 'lapsed' | 'heldDefault' | 'offer' | 'dismissOffer' | 'expireOffer' | 'pickModel'
>;
type ThreadSubagents = Pick<ReturnType<typeof useThreadSubagents>, 'offer' | 'closeOffer' | 'expireOffer'>;

interface ChatFallback {
  fallbackSuggestion: FallbackSuggestion | null;
  clearFallbackSuggestion: () => void;
  isLoading: boolean;
}

interface UseComposerNoticesOptions {
  /** The view's thread, which an offer or a fallback belongs to. */
  threadId: string | null | undefined;
  threadModel: ThreadModel;
  subagents: ThreadSubagents;
  /** The chat's last fallback, for a host that runs turns. */
  chat?: ChatFallback | null;
  /** The summary the next send writes first (`useNextSummary`). */
  summary?: DueSummary | null;
  /** Where the thread's turns run, whose Claude plan a Claude Code model uses. */
  workspaceId: string | null | undefined;
  chiefOfStaff?: boolean;
}

/**
 * What a thread host says on its composer's controls about the next send,
 * for `ChatInput`'s `notices`. Every host builds them here, so the chat view
 * and the market panels say the same things in the same places.
 *
 * The model pill takes one notice at a time, the most urgent first: a lapsed
 * sign-in or a Claude plan at its limit, which would refuse or bill the send,
 * then a held Default, a fallback that answered, and last the offer to make
 * the thread's pick the default. Each is keyed by what it is about, so a
 * notice for another model or thread opens anew. The host re-renders with
 * every streamed token, so each notice is memoized over the words and ids it
 * says, never over the objects they come from, which are rebuilt with reads.
 */
export function useComposerNotices({
  threadId,
  threadModel,
  subagents,
  chat = null,
  summary = null,
  workspaceId,
  chiefOfStaff = false,
}: UseComposerNoticesOptions): ComposerNotices {
  const { model } = threadModel;
  const catalog = useAllModels();
  const labels = useNoticeLabels(catalog);
  const lapsed = useLapsedNotice(threadModel.lapsed, labels.name);
  const plan = usePlanNotice(model, chiefOfStaff, workspaceId, catalog.metadata);
  const held = useHeldDefaultNotice(threadModel.heldDefault, labels.name);
  const fallback = useFallbackNotice({ threadId, model, chat, pickModel: threadModel.pickModel, labels });
  const offer = useDefaultOfferNotice(threadId, threadModel, labels);
  const modelNotice = lapsed ?? plan ?? held ?? fallback ?? offer;
  const subagentsNotice = useSubagentsOfferNotice(threadId, subagents);

  return useMemo(
    () => ({ model: modelNotice, subagents: subagentsNotice, summary }),
    [modelNotice, subagentsNotice, summary],
  );
}

function useLapsedNotice(lapsed: ThreadModel['lapsed'], label: Labels['name']): ComposerNotice | null {
  const { t } = useTranslation();
  const reason = lapsed?.reason ?? null;
  const text = lapsed
    ? t(reason === 'missing' ? 'chatView:chat.threadModel.notConnected' : 'chatView:chat.threadModel.lapsed', {
      account: t(`models:modelAccess.${subscriptionKey(lapsed.provider)}.name`),
      model: label(lapsed.model),
    })
    : null;
  // The reason is in the key, so a sign-in that goes from expired to removed
  // is a new notice and opens again.
  const key = lapsed ? `lapsed:${lapsed.model}:${lapsed.provider}:${lapsed.reason}` : null;
  return useMemo<ComposerNotice | null>(
    () => (text && key && reason
      ? { key, tone: 'warning', text, content: <LapsedSignInNotice reason={reason} /> }
      : null),
    [text, key, reason],
  );
}

/* A Claude Code thread whose Claude plan, the one behind the token the
   workspace's turns run on (the Chief of Staff's in Home), is at or near its
   limit. The picker is where another model is picked, so the notice acts only
   where the user chose usage credits and the account has them off: Check now
   then costs nothing, and reads them once they are on. Short of the limit the
   user can hide it until that window resets: turns still run, and the picker's
   meter keeps the share in view. */
function usePlanNotice(
  model: string | null, chiefOfStaff: boolean, workspaceId: string | null | undefined,
  metadata: NoticeCatalog['metadata'],
): ComposerNotice | null {
  const { t } = useTranslation();
  const clock = usePlanClock();
  const { plan, meter } = useTurnClaudeCode(chiefOfStaff, workspaceId);
  const { planOut } = usePlanOut();
  const claudeCode = model && isClaudeCodeModel(metadata[model]) ? model : null;
  const hidden = useNearingHidden();
  const near = claudeCode ? planNearing(plan, claudeCode, clock.now, hidden) : null;
  const text = claudeCode ? composerPlanLine(t, plan, planOut, claudeCode, clock, hidden) : null;
  const hideLabel = t('models:claudeCodePlan.hideNearing');
  // The notice is memoized over what it says, never over the plan's objects.
  const nearWindow = near?.window ?? null;
  const nearReset = near?.resetsAt ?? null;
  // Opens again once the limit holds the model, after a nearing that was seen.
  const held = !!text && !!claudeCode && !!pickerPlanHold(t, plan, planOut, claudeCode, clock);
  const credential = meter?.credential ?? null;
  const checkAfter = meter?.checkAfter ?? null;
  const checkable = !!text && !!claudeCode && !!credential && creditsRefused(plan, planOut, claudeCode, clock.now);
  // The meter is rebuilt with every read, so the credential goes into the
  // notice by what it names rather than by the object.
  const checkKind = checkable ? credential?.kind ?? null : null;
  const checkComputer = credential?.kind === 'computer' ? credential.computerId : null;
  return useMemo<ComposerNotice | null>(() => {
    if (!text || !claudeCode) return null;
    const check = checkKind === 'saved'
      ? { credential: { kind: 'saved' as const }, checkAfter }
      : checkKind === 'computer' && checkComputer
        ? { credential: { kind: 'computer' as const, computerId: checkComputer }, checkAfter }
        : null;
    return {
      key: `plan:${claudeCode}:${held ? 'held' : 'near'}`,
      tone: 'warning',
      text,
      hide: nearWindow && nearReset
        ? { label: hideLabel, run: () => hidePlanNearing(nearWindow, nearReset) }
        : undefined,
      content: <NoticeBody>{check && <CheckNowFor target={check} />}</NoticeBody>,
    };
  }, [text, claudeCode, held, checkKind, checkComputer, checkAfter, nearWindow, nearReset, hideLabel]);
}

function useHeldDefaultNotice(heldDefault: ThreadModel['heldDefault'], label: Labels['name']): ComposerNotice | null {
  const { t } = useTranslation();
  const steps = useClaudeCodeSteps();
  // Only a Default the cloud steps would let run is one to set up here; held
  // for another reason (an own computer offline), the composer's model says it.
  const text = heldDefault && steps.status === 'pending'
    ? t('models:modelAccess.claudeCode.steps.composerHeld', { model: label(heldDefault.model), fallback: label(heldDefault.fallback) })
    : null;
  const heldModel = heldDefault?.model ?? null;
  return useMemo<ComposerNotice | null>(
    () => (text && heldModel ? { key: `held:${heldModel}`, tone: 'warning', text, content: <HeldDefaultNotice /> } : null),
    [text, heldModel],
  );
}

/* The model the user sent with had trouble and a fallback answered the last
   turn: the offer to keep the working one for this thread. Switching is a
   pick, so it shuts the picker when made from there. */
export function useFallbackNotice({ threadId, model, chat, pickModel, labels }: {
  threadId: UseComposerNoticesOptions['threadId'];
  model: string | null;
  chat: ChatFallback | null;
  pickModel: ThreadModel['pickModel'];
  labels: Labels;
}): ComposerNotice | null {
  const { t } = useTranslation();
  const suggestion = chat?.fallbackSuggestion;
  const from = suggestion?.fromModel;
  const to = suggestion?.toModel;
  const ready = !chat?.isLoading && from === model;
  const clear = chat?.clearFallbackSuggestion;
  return useMemo<ComposerNotice | null>(() => {
    if (!ready || !from || !to) return null;
    const onSwitch = () => {
      void pickModel(to).then((saved) => {
        if (saved) clear?.();
      });
    };
    // The provider distinguishes past routes without attributing the
    // reply to a key the user may only have added since.
    const label = distinctLabel(labels.name, labels.provider, from, to);
    const answer = t('chatView:chat.modelFallbackAnswer', { to: label(to) });
    const payer = labels.payer(to);
    return {
      key: `fallback:${threadId}:${from}:${to}`,
      tone: 'warning',
      fitContent: true,
      title: t('chatView:chat.modelTroubleTitle', { from: label(from) }),
      text: payer ? `${answer}\n${t('chatView:chat.switchModelPayer', { payer })}` : answer,
      content: (
        <NoticeBody>
          <NoticeAction onClick={onSwitch} closes>{t('chatView:chat.switchModel')}</NoticeAction>
        </NoticeBody>
      ),
    };
  }, [t, ready, from, to, labels, threadId, pickModel, clear]);
}

// Only qualify a name when the two routes would otherwise read alike.
function distinctLabel(
  name: Labels['name'], qualifier: (id: string) => string | undefined, first: string, second: string,
): Labels['name'] {
  if (name(first) !== name(second)) return name;
  const a = qualifier(first);
  const b = qualifier(second);
  if (!a || !b || a === b) return (id) => `${name(id)} · ${id}`;
  return (id) => `${name(id)} · ${qualifier(id)}`;
}

export function useDefaultOfferNotice(
  threadId: UseComposerNoticesOptions['threadId'],
  { offer, dismissOffer, expireOffer }: Pick<ThreadModel, 'offer' | 'dismissOffer' | 'expireOffer'>,
  labels: Labels,
): ComposerNotice | null {
  const { t } = useTranslation();
  const model = offer?.model;
  const previous = offer?.defaultModel;
  return useMemo<ComposerNotice | null>(() => {
    if (!model || !previous) return null;
    const label = distinctLabel(labels.name, labels.payer, model, previous);
    return {
      key: `offer:${threadId}:${model}`,
      tone: 'offer',
      title: t('chatView:chat.threadModel.offer', { model: label(model) }),
      text: t('chatView:chat.threadModel.currentDefault', { defaultModel: label(previous) }),
      // Drop a pending scope question when either side of the change moves.
      content: <DefaultModelOfferNotice key={JSON.stringify([threadId, model, previous])} model={model} label={label} />,
      onDismiss: dismissOffer,
      onExpire: expireOffer,
    };
  }, [t, labels, model, previous, threadId, dismissOffer, expireOffer]);
}

function useSubagentsOfferNotice(
  threadId: string | null | undefined,
  { offer, closeOffer, expireOffer }: ThreadSubagents,
): ComposerNotice | null {
  const { t } = useTranslation();
  const text = offer === null ? null : t(offer ? 'chatView:chat.threadSubagents.offerOn' : 'chatView:chat.threadSubagents.offerOff');
  return useMemo<ComposerNotice | null>(() => (offer === null || !text ? null : {
    // Keyed by the value, so an offer for the other side opens anew.
    key: `subagents:${threadId}:${offer}`,
    tone: 'offer',
    text,
    content: <SubagentsOfferNotice allowed={offer} />,
    onDismiss: closeOffer,
    onExpire: expireOffer,
  }), [offer, text, threadId, closeOffer, expireOffer]);
}
