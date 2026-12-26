import { useId } from 'react';
import { Link } from 'react-router';
import { ExternalLink, Info, X } from 'lucide-react';
import { useTranslation } from 'react-i18next';
import { Button } from '@/components/ui/button';
import { buttonClass } from '@/components/ui/button-class';
import { useRule } from '@/hooks/useAccount';
import { useClaudeCodeSetup } from '@/hooks/useClaudeCode';
import { usePreferences } from '@/hooks/usePreferences';
import { useUpdatePreferences } from '@/hooks/useUpdatePreferences';
import { RULE } from '@/lib/accountRules';
import { CLAUDE_CODE_CHOICE_URL, CLAUDE_CODE_DOCS, MODEL_ACCESS_URL, claudeCodeTokenAdded } from '@/lib/claudeCode';
import { claudeSignInRetiredSeenPatch, readClaudeSignInRetired } from '@/lib/claudeSignInRetired';

/**
 * App-wide notice, shown once to a user whose Claude sign-in was removed: the
 * choices made on it follow the default model now, and Claude Code is how
 * their Claude plan is used. Its action sets Claude Code up, or, where they
 * already added a token for it, the server does not offer it or a rule keeps
 * their own subscriptions off, opens the model settings to pick again.
 * Dismissed per user, so it follows them across devices.
 *
 * Mounted beside `NetworkBanner`, in flow for the same reason: the route
 * below shrinks by its height.
 */
export default function ClaudeSignInRetired() {
  const { t } = useTranslation();
  const titleId = useId();
  const { preferences, isLoaded } = usePreferences();
  const updatePreferences = useUpdatePreferences();
  const due = isLoaded && readClaudeSignInRetired(preferences);
  const { allowed } = useRule(RULE.ownSubscriptions);
  const { setup, isLoading, unread } = useClaudeCodeSetup({ enabled: due });
  if (!due || isLoading) return null;
  const toSetUp = allowed && (unread || (!!setup && !claudeCodeTokenAdded(setup)));

  return (
    <section
      aria-labelledby={titleId}
      className="flex shrink-0 items-start gap-3 border-b py-3 pl-4 pr-2"
      style={{ backgroundColor: 'hsl(var(--card))', borderColor: 'hsl(var(--border))' }}
    >
      <Info aria-hidden="true" className="mt-0.5 h-4 w-4 shrink-0" style={{ color: 'var(--color-accent-primary)' }} />
      <div className="flex min-w-0 flex-1 flex-wrap items-center gap-x-6 gap-y-2.5">
        <div className="flex min-w-0 flex-[1_1_22rem] flex-col gap-0.5">
          <h2 id={titleId} className="text-sm font-medium" style={{ color: 'var(--color-text-primary)' }}>
            {t('claudeSignInRetired.title')}
          </h2>
          <p className="text-xs text-pretty" style={{ color: 'var(--color-text-secondary)' }}>
            {t(toSetUp ? 'claudeSignInRetired.bodyKeepPlan' : 'claudeSignInRetired.body')}
          </p>
        </div>
        <div className="flex shrink-0 items-center gap-2">
          <Link to={toSetUp ? CLAUDE_CODE_CHOICE_URL : MODEL_ACCESS_URL} className={buttonClass({ size: 'sm', className: 'tap-target' })}>
            {t(toSetUp ? 'claudeSignInRetired.setUp' : 'claudeSignInRetired.pickModel')}
          </Link>
          {toSetUp && CLAUDE_CODE_DOCS && (
            <a
              href={CLAUDE_CODE_DOCS.setUp}
              target="_blank"
              rel="noopener noreferrer"
              className={buttonClass({ variant: 'ghost', size: 'sm', className: 'tap-target gap-1.5' })}
              style={{ color: 'var(--color-text-secondary)' }}
            >
              {t('claudeSignInRetired.learnMore')}
              <ExternalLink aria-hidden="true" className="h-3.5 w-3.5" />
            </a>
          )}
        </div>
      </div>
      <Button
        type="button"
        variant="ghost"
        size="icon"
        className="tap-target h-8 w-8 shrink-0"
        aria-label={t('claudeSignInRetired.dismiss')}
        onClick={() => updatePreferences.mutate(claudeSignInRetiredSeenPatch())}
      >
        <X aria-hidden="true" className="h-4 w-4" style={{ color: 'var(--color-text-tertiary)' }} />
      </Button>
    </section>
  );
}
