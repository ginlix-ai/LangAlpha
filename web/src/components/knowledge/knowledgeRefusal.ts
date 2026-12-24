import type { TFunction } from 'i18next';
import { driveErrorType } from '@/api/drive';
import { apiErrorDetailMessage, apiErrorObject, apiErrorStatus } from '@/api/errors';

/** The rule a shared workspace's managers set on taking its work out, as a person reads it. */
export function sharedRuleWords(t: TFunction, rule: 'none' | 'managers'): string {
  return t(rule === 'none' ? 'knowledge:publish.keptIn' : 'knowledge:publish.managersOnly');
}

/**
 * Why a publish was refused, in words a person reads. The Drive's own
 * refusals (a name taken, too large, full) come through `driveErrorType`;
 * the rest are a publish's own.
 */
export function knowledgeRefusal(err: unknown, t: TFunction, update: boolean): string {
  switch (driveErrorType(err)) {
    case 'forbidden': return update ? t('knowledge:publish.forbiddenUpdate') : t('knowledge:publish.forbidden');
    case 'exists': return t('knowledge:publish.exists');
    case 'too_large': return t('knowledge:publish.tooLarge');
    case 'over_quota':
    case 'too_many_entries': return t('knowledge:publish.full');
    case 'invalid':
    case 'invalid_path': return t('knowledge:publish.invalidName');
  }
  const detail = apiErrorObject(err);
  switch (detail?.type) {
    // A conversation is published as its finished turns; one still on its first has none yet.
    case 'not_ready': return t('knowledge:publish.notReady');
    case 'share_out_none': return sharedRuleWords(t, 'none');
    case 'share_out_managers_only': return sharedRuleWords(t, 'managers');
    case 'policy_denied':
      return detail.set_by === 'organization' ? t('knowledge:publish.policyOrganization') : t('knowledge:publish.policyDeployment');
    case 'source_moved': {
      // The server names where the source is now, so the update can be published from there.
      const now = typeof detail.current_path === 'string' ? detail.current_path.trim() : '';
      return now ? t('knowledge:publish.sourceMovedTo', { path: now }) : t('knowledge:publish.sourceMoved');
    }
  }
  const status = apiErrorStatus(err);
  if (status === 403) return t('knowledge:publish.forbidden');
  if (status === 404) return t('knowledge:publish.gone');
  return apiErrorDetailMessage(err, t) ?? t('knowledge:publish.retry');
}
