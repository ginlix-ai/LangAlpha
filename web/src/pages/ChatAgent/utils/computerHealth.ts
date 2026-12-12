/**
 * Why a machine the user brings can't be reached, in words.
 *
 * The server keeps what the machine's helper last said (asleep, shutting
 * down, a failure report) as `ssh.health`, and writes the machine's status
 * from its connection. This file turns the helper's word into the badge's
 * reason and the connection line's lead and detail, so every surface says the
 * same thing. A reason this build does not know, or no health at all (an
 * older server, a machine whose helper never said anything), adds nothing to
 * the plain connected or disconnected.
 */
import { AlertCircle, CircleSlash } from 'lucide-react';
import type { useTranslation } from 'react-i18next';

import type { ComputerSshHealth, HealthReason, HelperCheck } from '@/types/api';

import type { ComputerStatusUi, OwnMachineWay } from './computerStatus';

type Translate = ReturnType<typeof useTranslation>['t'];

/** The helper's command on the machine. Its name is the program's, not the product's, so it never follows the brand. */
export const HELPER_COMMAND = 'langalpha-helper';

/** Why a machine is away, as the app shows it: every reason but a hello. */
export type AwayReason = Exclude<HealthReason, 'connected'>;

/** What the helper said of being away; `check` and `lastError` only on a failing report. */
export interface ShownAway {
  reason: AwayReason;
  since: string | null;
  check: HelperCheck | null;
  lastError: string | null;
}

/** How one reason reads: its badge, the line's lead and what brings it back. */
interface AwayRow {
  /** Drawn in place of Disconnected. */
  badge: ComputerStatusUi;
  /** The line's lead with no time known. */
  lead: string;
  /** The lead naming since when (`{{time}}`), for a reason with a moment to name. */
  leadAt?: string;
  /** A key read with the helper's command, or the words for a reason whose detail depends on what it reported. */
  detail: string | ((t: Translate, away: ShownAway) => string);
  /** Its detail is the helper's failure report, with the checks it ran. */
  report?: true;
  /** What the line offers to act on it, where the surface has somewhere to go. */
  action?: 'keepAwake';
}

const OFF = 'var(--color-text-tertiary)';
const DANGER = 'var(--color-icon-danger)';

/**
 * Every reason, once. The hollow, live and alert shapes match the hosted
 * status table's, so the glyph still says whether the machine can be used
 * and whether it is coming back by itself.
 */
export const AWAY: Record<AwayReason, AwayRow> = {
  asleep: {
    badge: { labelKey: 'computer.health.label.asleep', fallback: 'Asleep', shape: 'hollow', color: OFF },
    lead: 'computer.health.lead.asleep',
    leadAt: 'computer.health.leadAt.asleep',
    detail: 'computer.health.detail.asleep',
    action: 'keepAwake',
  },
  shut_down: {
    badge: { labelKey: 'computer.health.label.shut_down', fallback: 'Shut down', shape: 'hollow', color: OFF },
    lead: 'computer.health.lead.shut_down',
    leadAt: 'computer.health.leadAt.shut_down',
    detail: 'computer.health.detail.shut_down',
  },
  // Also a Mac that shut down: macOS tells the helper no cause, so its words
  // say only that the helper stopped.
  stopped: {
    badge: { labelKey: 'computer.health.label.stopped', fallback: 'Helper stopped', shape: 'hollow', color: OFF },
    lead: 'computer.health.lead.stopped',
    leadAt: 'computer.health.leadAt.stopped',
    detail: 'computer.health.detail.stopped',
  },
  silent: {
    badge: { labelKey: 'computer.health.label.silent', fallback: 'Offline', shape: 'hollow', color: OFF },
    lead: 'computer.health.lead.silent',
    leadAt: 'computer.health.leadAt.silent',
    detail: 'computer.health.detail.silent',
  },
  updating: {
    badge: { labelKey: 'computer.health.label.updating', fallback: 'Updating', shape: 'live', color: 'var(--color-accent-primary)' },
    lead: 'computer.health.lead.updating',
    detail: 'computer.health.detail.updating',
  },
  removed: {
    badge: { labelKey: 'computer.health.label.removed', fallback: 'Helper removed', shape: 'icon', color: OFF, icon: CircleSlash },
    lead: 'computer.health.lead.removed',
    detail: 'computer.health.detail.removed',
  },
  blocked: {
    badge: { labelKey: 'computer.health.label.blocked', fallback: 'Blocked', shape: 'icon', color: DANGER, icon: AlertCircle },
    lead: 'computer.health.lead.blocked',
    detail: 'computer.health.detail.blocked',
    report: true,
  },
  failing: {
    badge: { labelKey: 'computer.health.label.failing', fallback: "Can't connect", shape: 'icon', color: DANGER, icon: AlertCircle },
    lead: 'computer.health.lead.failing',
    detail: (t, away) => {
      const command = HELPER_COMMAND;
      if (away.check) {
        return t('computer.health.detail.failing', { why: failedCheckPhrase(t, away.check), command });
      }
      if (away.lastError) return t('computer.health.detail.failingError', { error: away.lastError, command });
      return t('computer.health.detail.failingNoWhy', { command });
    },
    report: true,
  },
};

export const AWAY_REASONS = Object.keys(AWAY) as readonly AwayReason[];

function isAwayReason(reason: string): reason is AwayReason {
  return Object.hasOwn(AWAY, reason);
}

/**
 * The checks of the failure report a health stands for, each well formed;
 * null for any other reason, whose detail may still hold an older report's.
 */
export function reportedChecks(health: ComputerSshHealth | null | undefined): HelperCheck[] | null {
  if (!health || !isAwayReason(health.reason) || !AWAY[health.reason].report) return null;
  const checks = health.detail?.checks;
  if (!Array.isArray(checks)) return null;
  return checks.filter(
    (c): c is HelperCheck => !!c && typeof c === 'object' && typeof c.name === 'string' && typeof c.ok === 'boolean',
  );
}

/**
 * What the helper said of being away, or null for a reason that says
 * nothing more than disconnected (`connected`, left over from a drop with no
 * word, or one this build does not know). Whether the machine is away at all
 * is its status's to say (`ownConnection` in `computerStatus.ts`).
 */
export function awayFromHealth(health: ComputerSshHealth | null | undefined): ShownAway | null {
  if (!health || !isAwayReason(health.reason)) return null;
  const failing = health.reason === 'failing';
  const lastError = health.detail?.last_error;
  return {
    reason: health.reason,
    since: health.since ?? null,
    check: failing ? reportedChecks(health)?.find((c) => !c.ok) ?? null : null,
    lastError: failing && typeof lastError === 'string' && lastError ? lastError : null,
  };
}

/** The connection line's lead for a reason; `when` is since when, empty when not known. */
export function awayLead(t: Translate, away: ShownAway, when: string): string {
  const row = AWAY[away.reason];
  return when && row.leadAt ? t(row.leadAt, { time: when }) : t(row.lead);
}

/**
 * A remote-control Mac's helper runs inside the desktop app, whose command is
 * not on the person's PATH, so where every other machine is told to run it
 * these say what to check, or point at the checks its details already show.
 */
const REMOTE_CONTROL_DETAIL: Partial<Record<AwayReason, (t: Translate, away: ShownAway) => string>> = {
  // The helper is a login item: after a restart it runs only once someone logs in.
  stopped: (t) => t('computer.health.detailRemoteControl.stopped'),
  silent: (t) => t('computer.health.detailRemoteControl.silent'),
  blocked: (t) => t('computer.health.detailRemoteControl.blocked'),
  failing: (t, away) => {
    if (away.check) return t('computer.health.detailRemoteControl.failing', { why: failedCheckPhrase(t, away.check) });
    if (away.lastError) return t('computer.health.detailRemoteControl.failingError', { error: away.lastError });
    return t('computer.health.detailRemoteControl.failingNoWhy');
  },
};

/** What the reason means and what brings the machine back, for how the machine is reached. */
export function awayDetail(t: Translate, away: ShownAway, way: OwnMachineWay): string {
  const remote = way === 'remoteControl' ? REMOTE_CONTROL_DETAIL[away.reason] : undefined;
  if (remote) return remote(t, away);
  const { detail } = AWAY[away.reason];
  return typeof detail === 'function' ? detail(t, away) : t(detail, { command: HELPER_COMMAND });
}

/** Checks the helper runs, each named for what it shows a person. */
const CHECKS = new Set(['dns_gateway', 'tcp_gateway', 'https_api', 'gateway_host_key', 'clock', 'service', 'sftp', 'xvfb']);

/** The failure kinds the helper reports, each in plain words; `error` stands in for none given. */
const FAILURES = new Set(['timed_out', 'refused', 'reset', 'dns', 'tls', 'mismatch', 'missing', 'skew', 'error']);

/** `http_403`: the server answered, with a status that isn't success. */
const HTTP_FAILURE = /^http_(\d{3})$/;

/** A check's name as a row reads it; an unknown one shows as the helper named it. */
export function checkLabel(t: Translate, name: string): string {
  return CHECKS.has(name) ? t(`computer.health.check.${name}`) : name.replace(/_/g, ' ');
}

/** What went wrong with a failed check, in a word or two. */
export function failureWords(t: Translate, failure: string | null): string {
  if (!failure) return t('computer.health.failure.error');
  const http = HTTP_FAILURE.exec(failure);
  if (http) return t('computer.health.failure.http', { status: http[1] });
  return FAILURES.has(failure) ? t(`computer.health.failure.${failure}`) : failure.replace(/_/g, ' ');
}

/** The end of "its helper says …", for the first check that failed. */
function failedCheckPhrase(t: Translate, check: HelperCheck): string {
  if (CHECKS.has(check.name)) return t(`computer.health.why.${check.name}`);
  return t('computer.health.why.other', { check: checkLabel(t, check.name), failure: failureWords(t, check.failure) });
}

