/**
 * What a waiting request says, in the user's terms: the question, who asked
 * and where, and what goes with it. Shared by the dialog and the desktop
 * notification, so both word a request the same way.
 */
import type { TFunction } from 'i18next';
import {
  BellRing,
  BookDashed,
  BookCheck,
  BookMinus,
  BookUp,
  BookX,
  CalendarClock,
  CalendarCog,
  CalendarPlus,
  CalendarX,
  FileKey,
  FolderPlus,
  FolderX,
  Library,
  LibraryBig,
  KeyRound,
  MessageSquarePlus,
  MessageSquareX,
  MonitorX,
  Play,
  RotateCcw,
  Send,
  ShieldQuestion,
  Undo2,
  UserMinus,
  UserPlus,
  UsersRound,
  type LucideIcon,
} from 'lucide-react';
import type {
  CatalogAudience,
  CatalogChange,
  CatalogChangeOf,
  CatalogKind,
  CliApproval,
  CliApprovalPlace,
} from '@/api/cliApprovals';
import { formatClock } from '@/lib/elapsed';
import type { CatalogFileChange } from '@/types/orgCatalog';

/**
 * One per way a request reads: its action, split where the kind of send or
 * automation change, or a new thread's place in Home, changes the words. Each
 * names its keys under `cliApproval.title.*` and `cliApproval.ask.*`.
 */
export type ApprovalVariant =
  | 'threadDelete'
  | 'workspaceDelete'
  | 'workspaceCreate'
  | 'automationDelete'
  | 'computerRemove'
  | 'threadSend'
  | 'threadRetry'
  | 'threadCreate'
  | 'threadCreateHome'
  | 'automationCreate'
  | 'automationEdit'
  | 'automationTrigger'
  | 'automationResume'
  /** A value for the vault: a new secret, or a new value for one it holds. */
  | 'secretRequest'
  | 'secretReplace'
  | 'secretDelete'
  /** Keys from a `.env` file on the computer, some of which may replace saved ones. */
  | 'secretImport'
  /** A publish to a knowledge base, as a new entry or an update of one, and taking an entry out. */
  | 'knowledgePublish'
  | 'knowledgePublishUpdate'
  | 'knowledgeUnpublish'
  /** A change to the organization's skill catalog, one per kind; making live splits into promote and rollback. */
  | 'catalogPublish'
  | 'catalogLive'
  | 'catalogRollback'
  | 'catalogUnpublish'
  | 'catalogDiscard'
  | 'catalogMaintainerAdd'
  | 'catalogMaintainerRemove'
  | 'catalogAsk'
  | 'catalogAudience'
  | 'catalogDismiss'
  /**
   * An action a newer server asks about that this build has no words for: put
   * as a plain question, so it can still be answered rather than breaking the
   * app while it waits.
   */
  | 'unknown';

interface VariantConfig {
  icon: LucideIcon;
  approveKey: string;
  /** Takes something away for good: the destructive button, and a note that it can't be undone. */
  destructive: boolean;
  /** Its target is a thread, which may have no title yet, so its title has an unnamed form. */
  mayBeUntitled?: true;
}

export const VARIANT: Record<ApprovalVariant, VariantConfig> = {
  threadDelete: { icon: MessageSquareX, approveKey: 'common.delete', destructive: true, mayBeUntitled: true },
  workspaceDelete: { icon: FolderX, approveKey: 'common.delete', destructive: true },
  workspaceCreate: { icon: FolderPlus, approveKey: 'common.create', destructive: false },
  automationDelete: { icon: CalendarX, approveKey: 'common.delete', destructive: true },
  computerRemove: { icon: MonitorX, approveKey: 'cliApproval.remove', destructive: true },
  threadSend: { icon: Send, approveKey: 'cliApproval.send', destructive: false, mayBeUntitled: true },
  threadRetry: { icon: RotateCcw, approveKey: 'common.retry', destructive: false, mayBeUntitled: true },
  threadCreate: { icon: MessageSquarePlus, approveKey: 'cliApproval.start', destructive: false },
  threadCreateHome: { icon: MessageSquarePlus, approveKey: 'cliApproval.start', destructive: false },
  automationCreate: { icon: CalendarPlus, approveKey: 'common.create', destructive: false },
  automationEdit: { icon: CalendarCog, approveKey: 'common.save', destructive: false },
  automationTrigger: { icon: Play, approveKey: 'cliApproval.run', destructive: false },
  automationResume: { icon: CalendarClock, approveKey: 'cliApproval.resume', destructive: false },
  secretRequest: { icon: KeyRound, approveKey: 'common.save', destructive: false },
  secretReplace: { icon: KeyRound, approveKey: 'common.save', destructive: false },
  secretDelete: { icon: KeyRound, approveKey: 'common.delete', destructive: true },
  secretImport: { icon: FileKey, approveKey: 'cliApproval.import', destructive: false },
  knowledgePublish: { icon: LibraryBig, approveKey: 'cliApproval.publish', destructive: false },
  knowledgePublishUpdate: { icon: LibraryBig, approveKey: 'cliApproval.publish', destructive: false },
  knowledgeUnpublish: { icon: Library, approveKey: 'cliApproval.unpublish', destructive: false },
  catalogPublish: { icon: BookUp, approveKey: 'cliApproval.publish', destructive: false },
  catalogLive: { icon: BookCheck, approveKey: 'cliApproval.makeLive', destructive: false },
  catalogRollback: { icon: Undo2, approveKey: 'cliApproval.rollBack', destructive: false },
  catalogUnpublish: { icon: BookMinus, approveKey: 'cliApproval.unpublish', destructive: false },
  catalogDiscard: { icon: BookX, approveKey: 'cliApproval.discard', destructive: false },
  catalogMaintainerAdd: { icon: UserPlus, approveKey: 'cliApproval.add', destructive: false },
  catalogMaintainerRemove: { icon: UserMinus, approveKey: 'cliApproval.remove', destructive: false },
  catalogAsk: { icon: BellRing, approveKey: 'cliApproval.askAdmins', destructive: false },
  catalogAudience: { icon: UsersRound, approveKey: 'common.save', destructive: false },
  catalogDismiss: { icon: BookDashed, approveKey: 'cliApproval.dismiss', destructive: false },
  unknown: { icon: ShieldQuestion, approveKey: 'cliApproval.allow', destructive: false, mayBeUntitled: true },
};

const AUTOMATION_VARIANT = {
  create: 'automationCreate',
  edit: 'automationEdit',
  trigger: 'automationTrigger',
  resume: 'automationResume',
} as const;

/** The one place a request's action, kind and place decide how it reads. */
export function variant(a: CliApproval): ApprovalVariant {
  switch (a.action) {
    case 'thread_delete':
      return 'threadDelete';
    case 'workspace_delete':
      return 'workspaceDelete';
    case 'workspace_create':
      return 'workspaceCreate';
    case 'automation_delete':
      return 'automationDelete';
    case 'computer_remove':
      return 'computerRemove';
    case 'thread_send':
      return a.details.kind === 'retry' ? 'threadRetry' : 'threadSend';
    case 'thread_create':
      return a.details.in_home ? 'threadCreateHome' : 'threadCreate';
    case 'automation_change':
      return AUTOMATION_VARIANT[a.details.kind] ?? 'unknown';
    case 'secret_request':
      return a.target.exists ? 'secretReplace' : 'secretRequest';
    case 'secret_delete':
      return 'secretDelete';
    case 'secret_import':
      return 'secretImport';
    case 'knowledge_publish':
      return a.details.update_of ? 'knowledgePublishUpdate' : 'knowledgePublish';
    case 'knowledge_unpublish':
      return 'knowledgeUnpublish';
    case 'catalog_change': {
      const copy = catalogCopy(a.details);
      if (!copy) return 'unknown';
      return typeof copy.variant === 'function' ? copy.variant(a.details) : copy.variant;
    }
    default:
      return 'unknown';
  }
}

const clean = (value: string | null | undefined): string => value?.trim() ?? '';

/** The last part of a path on the computer: `.env` of `/home/workspace/proj/.env`. */
function fileName(path: string | null | undefined): string {
  return clean(path).split(/[\\/]/).filter(Boolean).at(-1) ?? '';
}

/** The dialog's question: "Delete workspace “Research”?". */
export function approvalTitle(t: TFunction, a: CliApproval): string {
  if (a.action === 'secret_import') {
    const count = a.target.secrets.length;
    const file = fileName(a.details.source);
    return file ? t('cliApproval.title.secretImport', { count, file }) : t('cliApproval.title.secretImportUnnamed', { count });
  }
  if (a.action === 'knowledge_publish') {
    // The target is the base; what is published is the title, else where it comes from.
    const base = clean(a.target.name);
    const title = a.details.update_of ? clean(a.details.update_title) : clean(a.details.title) || clean(a.details.source);
    return title ? t(`cliApproval.title.${variant(a)}`, { title, base }) : t('cliApproval.title.knowledgePublishUnnamed', { base });
  }
  if (a.action === 'knowledge_unpublish') {
    return t('cliApproval.title.knowledgeUnpublish', { name: clean(a.target.name), base: clean(a.details.name) });
  }
  const v = variant(a);
  const name = clean(a.target.name);
  if (a.action === 'catalog_change' && v !== 'unknown') {
    const version = 'version' in a.details ? a.details.version : undefined;
    return t(`cliApproval.title.${v}${catalogSuffix(a.details)}`, { name, version });
  }
  return name || !VARIANT[v].mayBeUntitled ? t(`cliApproval.title.${v}`, { name }) : t(`cliApproval.title.${v}Unnamed`);
}

/** Where an automation runs, as a fragment the ask sentence carries, or none when nothing names it. */
function automationWhere(t: TFunction, place: CliApprovalPlace): string {
  const computer = clean(place.computer_name);
  const workspace = clean(place.workspace_name);
  if (place.in_home) {
    return computer ? t('cliApproval.where.homeOn', { computer }) : t('cliApproval.where.home');
  }
  if (workspace) {
    return computer ? t('cliApproval.where.workspaceOn', { workspace, computer }) : t('cliApproval.where.workspace', { workspace });
  }
  return computer ? t('cliApproval.where.on', { computer }) : '';
}

/** What was asked, as the end of "… asked to {{ask}}". */
function approvalAsk(t: TFunction, a: CliApproval): string {
  const v = variant(a);
  const key = `cliApproval.ask.${v}`;
  // An action this build has no words for has no forms either.
  if (v === 'unknown') return t(key);
  switch (a.action) {
    case 'workspace_delete':
      return t(a.details.delete_files ? `${key}Files` : key);
    case 'computer_remove':
      return t(a.details.delete_workspaces.length ? `${key}Workspaces` : key);
    case 'workspace_create':
    case 'thread_send':
    case 'thread_create': {
      const computer = clean(a.details.computer_name);
      return computer ? t(`${key}On`, { computer }) : t(key);
    }
    case 'knowledge_publish':
      return t(key, { base: clean(a.target.name), title: clean(a.details.update_title) });
    case 'knowledge_unpublish':
      return t(key, { base: clean(a.details.name) });
    case 'catalog_change':
      return t(`${key}${catalogSuffix(a.details)}`);
    case 'automation_change': {
      const where = automationWhere(t, a.details);
      return where ? t(`${key}Where`, { where }) : t(key);
    }
    default:
      return t(key);
  }
}

export interface RequestSentence {
  /** A key whose thread title, when it has one, sits in a `<thread>` tag. */
  key: string;
  values: Record<string, string>;
}

/** "Your Chief of Staff asked in “Morning brief” to delete this workspace and its files." */
export function requestSentence(t: TFunction, a: CliApproval): RequestSentence {
  const { requester } = a;
  const values: Record<string, string> = { ask: approvalAsk(t, a) };
  let from: string;
  if (requester.kind === 'chief_of_staff') {
    from = 'chiefOfStaff';
  } else if (requester.kind === 'analyst') {
    const workspace = clean(requester.workspace_name);
    from = workspace ? 'analystOf' : 'analyst';
    if (workspace) values.workspace = workspace;
  } else {
    const computer = clean(requester.computer_name);
    from = computer ? 'commandOn' : 'command';
    if (computer) values.computer = computer;
  }
  const thread = clean(requester.thread_title);
  if (thread && requester.thread_id) {
    values.thread = thread;
    from += 'InThread';
  }
  return { key: `cliApproval.from.${from}`, values };
}

/**
 * The sentence as plain text, for a surface that cannot hold the thread link.
 * The `<thread>` tag is markup for `Trans` alone, so dropping it is the whole
 * difference; a second set of keys without it would only drift from the first.
 */
export function requestSentenceText(t: TFunction, a: CliApproval): string {
  const { key, values } = requestSentence(t, a);
  return t(key, values).replace(/<\/?thread>/g, '');
}

/** Who a skill reaches, as a fragment: the whole organization, the teams, or no one. */
function audienceText(t: TFunction, who: CatalogAudience): string {
  if (who.org) return t('cliApproval.note.catalog.wholeOrg');
  const teams = who.teams.map(clean).filter(Boolean);
  return teams.length ? teams.join(', ') : t('cliApproval.note.catalog.noOne');
}

/** A person as the request names them: "Ada (ada@acme.com)", or whichever of the two it has. */
function personText(name: string | null | undefined, email: string | null | undefined): string {
  const n = clean(name);
  const e = clean(email);
  return n && e ? `${n} (${e})` : n || e;
}

/** How one kind of catalog change reads. */
interface CatalogCopy<D> {
  /** Names its `title.*` and `ask.*` keys. */
  variant: ApprovalVariant | ((d: D) => ApprovalVariant);
  /** A form both keys take: a publish's of a new skill, of a draft, or both. */
  suffix?: (d: D) => string;
  /** What else the answer settles; a falsy entry is left out. */
  notes?: (t: TFunction, d: D) => (string | false)[];
  /** The text the request carries. */
  preview?: (d: D) => string;
}

const note = (t: TFunction, key: string, values?: Record<string, unknown>) => t(`cliApproval.note.catalog.${key}`, values);

const personNote = (t: TFunction, d: { email: string | null; person_name: string | null }) => {
  const person = personText(d.person_name, d.email);
  return [Boolean(person) && note(t, 'person', { person })];
};

const CATALOG_COPY: { [K in CatalogKind]: CatalogCopy<CatalogChangeOf<K>> } = {
  publish: {
    variant: 'catalogPublish',
    suffix: (d) => `${d.new ? 'New' : ''}${d.draft ? 'Draft' : ''}`,
    notes: (t, d) => [
      d.new && note(t, 'newReachesNoOne'),
      d.draft && note(t, 'draftOnlyYou'),
      d.replaces_draft != null && note(t, 'replacesDraft', { version: d.replaces_draft }),
      d.audience != null && note(t, 'reaches', { who: audienceText(t, d.audience) }),
    ],
    preview: (d) => d.note,
  },
  live: {
    variant: (d) => (d.rollback ? 'catalogRollback' : 'catalogLive'),
    notes: (t, d) => [
      d.live_now != null && note(t, 'liveNow', { version: d.live_now }),
      note(t, 'reaches', { who: audienceText(t, d.audience) }),
    ],
  },
  unpublish: { variant: 'catalogUnpublish', notes: (t) => [note(t, 'unpublished')] },
  discard: { variant: 'catalogDiscard' },
  maintainer_add: { variant: 'catalogMaintainerAdd', notes: personNote },
  maintainer_remove: { variant: 'catalogMaintainerRemove', notes: personNote },
  ask: {
    variant: 'catalogAsk',
    notes: (t, d) => [(d.org || d.teams.some((n) => clean(n))) && note(t, 'for', { who: audienceText(t, d) })],
    preview: (d) => d.note,
  },
  audience: {
    variant: 'catalogAudience',
    notes: (t, d) => [note(t, 'reachesNow', { who: audienceText(t, d.before) }), note(t, 'willReach', { who: audienceText(t, d.after) })],
  },
  dismiss: {
    variant: 'catalogDismiss',
    notes: (t, d) => [Boolean(clean(d.requested_by)) && note(t, 'requestedBy', { who: clean(d.requested_by) })],
    preview: (d) => d.note,
  },
};

/** How a catalog change's kind reads, or null for a kind a newer server sends. */
function catalogCopy<K extends CatalogKind>(d: CatalogChangeOf<K>): CatalogCopy<CatalogChangeOf<K>> | null {
  return Object.hasOwn(CATALOG_COPY, d.kind) ? CATALOG_COPY[d.kind] : null;
}

function catalogSuffix(d: CatalogChange): string {
  return catalogCopy(d)?.suffix?.(d) ?? '';
}

/**
 * The files a publish or a make-live changes, each with its diff, for the
 * dialog to list; null for any other request.
 */
export function catalogDiff(a: CliApproval): CatalogFileChange[] | null {
  return a.action === 'catalog_change' && 'diff' in a.details ? a.details.diff : null;
}

/** What else the answer settles, beyond the question: one line each. */
export function approvalNotes(t: TFunction, a: CliApproval): string[] {
  const notes: string[] = [];
  if (a.action === 'computer_remove') {
    const names = a.details.delete_workspace_names.map(clean).filter(Boolean);
    if (names.length) notes.push(t('cliApproval.note.computerWorkspaces', { names: names.join(', ') }));
    if (a.details.delete_files) notes.push(t('cliApproval.note.computerFiles'));
    if (a.details.remove_key) notes.push(t('cliApproval.note.computerKey'));
  }
  if (a.action === 'secret_request') {
    if (a.target.exists) notes.push(t('cliApproval.note.secretReplaces'));
    notes.push(t('cliApproval.note.secretReadable'));
  }
  if (a.action === 'secret_import') notes.push(t('cliApproval.note.secretsFromFile'));
  if (a.action === 'knowledge_publish') notes.push(t(`cliApproval.note.readers.${a.details.scope === 'team' ? 'team' : 'org'}`));
  if (a.action === 'knowledge_unpublish') notes.push(t('cliApproval.note.unpublished'));
  if (a.action === 'catalog_change') {
    const lines = catalogCopy(a.details)?.notes?.(t, a.details) ?? [];
    notes.push(...lines.filter((n): n is string => Boolean(n)));
  }
  if (VARIANT[variant(a)].destructive) notes.push(t('cliApproval.note.cannotUndo'));
  return notes;
}

/**
 * The text the request carries: a workspace's description, the start of the
 * message or prompt it sends, or why the agent asks for a secret or an import.
 */
export function approvalPreview(a: CliApproval): string {
  switch (a.action) {
    case 'workspace_create':
      return clean(a.details.description);
    case 'thread_send':
    case 'thread_create':
      return clean(a.details.message_preview);
    case 'automation_change':
      return clean(a.details.prompt_preview);
    case 'secret_request':
    case 'secret_import':
      return clean(a.details.reason);
    case 'catalog_change':
      return clean(catalogCopy(a.details)?.preview?.(a.details));
    default:
      return '';
  }
}

/** Time left as m:ss, or h:mm:ss past the hour; rounded up, so it reads 0:00 only once it is gone. */
export function formatCountdown(ms: number): string {
  return formatClock(Math.max(0, Math.ceil(ms / 1000) * 1000));
}
