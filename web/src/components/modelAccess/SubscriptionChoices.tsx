import { useTranslation } from 'react-i18next';
import { SIGN_IN_PLANS, subscriptionKey, type SubscriptionProvider } from '@/api/oauth';
import { CLAUDE_CODE, CLAUDE_CODE_CONNECTION, type ClaudeCodeChoice } from '@/lib/claudeCode';
import { ProviderRow } from './KeyProviderPicker';
import { ProviderChoice } from './ProviderChoices';
import type { ProviderGroup } from './providerOptions';

/**
 * Every subscription the account can connect: the plans it signs in to, then
 * the coding plans it adds with a key. Settings and the setup wizard list them
 * the same way, Claude Code (`claudeCode`) among them, with where it stands,
 * whenever the server offers it. A list a rule keeps the user's own sign-ins
 * off (`signIns` false) lists none of the sign-ins.
 */
export function SubscriptionChoices({
  planGroups,
  configured,
  onPickSignIn,
  onPickPlan,
  claudeCode,
  signIns = true,
}: {
  planGroups: readonly ProviderGroup[];
  configured: ReadonlySet<string>;
  onPickSignIn: (provider: SubscriptionProvider) => void;
  onPickPlan: (group: ProviderGroup) => void;
  claudeCode?: ClaudeCodeChoice;
  signIns?: boolean;
}) {
  const { t } = useTranslation();
  return (
    <div className="flex flex-col gap-3">
      {signIns && (
      <section className="flex flex-col gap-1">
        <h4 className="px-3 text-xs font-medium" style={{ color: 'var(--color-text-tertiary)' }}>
          {t('models:modelAccess.signInPlans')}
        </h4>
        <ul className="flex flex-col gap-1">
          {SIGN_IN_PLANS.map((plan) => (plan === CLAUDE_CODE ? claudeCode && (
            <ProviderChoice
              key={plan}
              markProvider={plan}
              name={CLAUDE_CODE_CONNECTION.display_name}
              note={t(claudeCode.note)}
              connected={claudeCode.status === 'connected'}
              status={claudeCode.status === 'connected' ? undefined : claudeCode.status}
              onPick={claudeCode.onPick}
            />
          ) : (
            <ProviderChoice
              key={plan}
              markProvider={plan}
              name={t(`models:modelAccess.${subscriptionKey(plan)}.name`)}
              note={t(`models:modelAccess.${subscriptionKey(plan)}.pickNote`)}
              connected={configured.has(plan)}
              onPick={() => onPickSignIn(plan)}
            />
          )))}
        </ul>
      </section>
      )}
      {planGroups.length > 0 && (
        <section className="flex flex-col gap-1">
          <h4 className="px-3 text-xs font-medium" style={{ color: 'var(--color-text-tertiary)' }}>
            {t('models:modelAccess.codingPlans')}
          </h4>
          <ul className="flex flex-col gap-1">
            {planGroups.map((g) => <ProviderRow key={g.group} g={g} configured={configured} onPick={onPickPlan} layout="list" />)}
          </ul>
        </section>
      )}
    </div>
  );
}
