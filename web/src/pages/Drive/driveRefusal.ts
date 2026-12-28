import type { TFunction } from 'i18next';
import { driveBlockedBy, driveErrorMessage, driveErrorType, driveNameRule } from '@/api/drive';
import { apiErrorStatus, edgeBlockOf } from '@/api/errors';
import { formatBytes } from '@/lib/format';
import type { DriveUsage } from '@/types/drive';
import { allowance, allowanceContext, sharesAllowance } from './driveUsage';

export interface Refusal {
  /** Why a name was refused, for the field it was typed in. */
  field?: string;
  /** What a toast says, or an upload row's line (`description` when there is one). */
  toast: { title: string; description?: string };
}

export interface RefusalContext {
  /** The entry acted on, by name. */
  subject: string;
  /** The title when nothing more particular fits ("Could not move it"). */
  failed: string;
  locale: string;
  /** The space as the refusal was judged against: its limits and the room left. */
  usage: DriveUsage | null;
  /** The bytes the act needed, where it carried a file. */
  size?: number | null;
}

/** The largest file one upload may carry; a server older than uploads in parts names only what one request carries. */
export function uploadLimit(usage: DriveUsage): number {
  return usage.max_upload_bytes ?? usage.max_file_bytes;
}

/** What a name breaks, by the server's name for it. */
const NAME_RULES: Readonly<Record<string, string | undefined>> = {
  name_too_long: 'drive:errors.name.tooLong',
  path_too_long: 'drive:errors.name.pathTooLong',
  too_deep: 'drive:errors.name.tooDeep',
  dot_name: 'drive:errors.name.dot',
  edge_space: 'drive:errors.name.edgeSpace',
  control_character: 'drive:errors.name.controlCharacter',
};

/**
 * Every refusal the page shows, turned into words in one place, whether the
 * server sent it or the page found it first: a file too large or a space
 * without room reads the same either way, with the numbers. A name refused
 * or in the way is a sentence the caller shows by the field when there is one;
 * a path refused for a rule no name breaks keeps the server's own.
 */
export function driveRefusal(err: unknown, t: TFunction, ctx: RefusalContext): Refusal {
  const type = driveErrorType(err);
  const name = ctx.subject;
  const named = (field: string): Refusal => ({ field, toast: { title: ctx.failed, description: field } });
  switch (type) {
    case 'exists':
      return named(t('drive:errors.taken', { name }));
    case 'is_folder':
      return named(t('drive:errors.isFolder', { name }));
    case 'not_folder': {
      const blocker = driveBlockedBy(err);
      return named(blocker ? t('drive:errors.blockedBy', { name, blocker }) : t('drive:errors.notFolder', { name }));
    }
    case 'invalid_path': {
      const rule = NAME_RULES[driveNameRule(err) ?? ''];
      return named(rule ? t(rule) : driveErrorMessage(err) ?? t('drive:errors.badName', { name }));
    }
    case 'not_found':
      return { toast: { title: t('drive:errors.gone') } };
    case 'over_quota': {
      const { usage, size } = ctx;
      // A team or organization space is refused for the allowance its organization shares.
      const context = allowanceContext(!!usage && sharesAllowance(usage));
      const room = usage && allowance(usage);
      if (!room) return { toast: { title: t('drive:upload.full', { context }) } };
      const left = formatBytes(room.left, ctx.locale);
      const max = formatBytes(room.max, ctx.locale);
      return {
        toast: {
          title: size
            ? t('drive:errors.noRoomFile', { name, size: formatBytes(size, ctx.locale), left, max, context })
            : t('drive:errors.noRoom', { name, left, max, context }),
        },
      };
    }
    case 'too_many_entries':
      return { toast: { title: t('drive:upload.tooMany') } };
    case 'unavailable':
      return { toast: { title: t('drive:errors.busy', { name }) } };
    case 'too_many_uploads':
      return { toast: { title: t('drive:upload.tooManyUploads') } };
    case 'mismatch':
      return { toast: { title: t('drive:upload.mismatch') } };
    case 'changed':
      return { toast: { title: ctx.failed, description: t('drive:errors.changed', { name }) } };
    case 'read_only':
      return { toast: { title: ctx.failed, description: t('drive:errors.readOnly') } };
    case 'not_memo':
      return { toast: { title: ctx.failed, description: t('drive:errors.notMemo', { name }) } };
    case 'invalid':
    case 'not_text': {
      const said = driveErrorMessage(err);
      return { toast: said ? { title: ctx.failed, description: said } : { title: ctx.failed } };
    }
    default:
      break;
  }
  const edge = edgeBlockOf(err);
  if (edge) {
    return { toast: { title: ctx.failed, description: t(edge === 'content' ? 'drive:errors.blocked' : 'edgeBlock.challenge') } };
  }
  // A page that offered what the caller may not do (the space's manager was
  // changed meanwhile): the server's own sentence says why.
  if (apiErrorStatus(err) === 403) {
    const said = driveErrorMessage(err);
    return { toast: said ? { title: ctx.failed, description: said } : { title: ctx.failed } };
  }
  // A 413 with no Drive body came from something in front of the server,
  // whose limit is its own: the Drive's would name the wrong one.
  if (type === 'too_large' || apiErrorStatus(err) === 413) {
    return {
      toast: {
        title: ctx.usage && type === 'too_large'
          ? t('drive:upload.tooLarge', { limit: formatBytes(uploadLimit(ctx.usage), ctx.locale) })
          : t('drive:upload.tooLargeNoLimit'),
      },
    };
  }
  return { toast: { title: ctx.failed } };
}

/** A refusal as one line, for a place with room for only one (an upload row). */
export function refusalLine(refusal: Refusal): string {
  return refusal.field ?? refusal.toast.description ?? refusal.toast.title;
}

/**
 * A read that failed, in words: only a request that never got an answer
 * points at the connection; one the server answered says it could not load.
 */
export function loadFailedLine(err: unknown, t: TFunction): string {
  return apiErrorStatus(err) === null ? t('drive:errors.loadFailed') : t('drive:errors.notLoaded');
}

/** What a read's own refusals say, where the view has words for them. */
export interface ReadCopy {
  notText?: string;
  notMemo?: string;
  /** The server still at work (`unavailable`), after the read's own waits. */
  busy: string;
}

/**
 * A failed read of a memo view, in words and whether asking again can help:
 * a refusal the view names, the server still at work, or a load failure.
 */
export function readProblem(err: unknown, t: TFunction, copy: ReadCopy): { line: string; retry: boolean } {
  const type = driveErrorType(err);
  if (type === 'not_text' && copy.notText) return { line: copy.notText, retry: false };
  if (type === 'not_memo' && copy.notMemo) return { line: copy.notMemo, retry: false };
  if (type === 'unavailable') return { line: copy.busy, retry: true };
  return { line: loadFailedLine(err, t), retry: true };
}
