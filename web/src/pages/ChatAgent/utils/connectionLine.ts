/**
 * The connection line of a machine the user brings, in words.
 *
 * Its status is the connection (`statusIsConnection`) and nothing in the app
 * starts or stops it, so this line is the one thing the user can act on: the
 * phase, and while disconnected why, as its helper said (asleep, shut down,
 * a failure report), since when, and what brings it back. `ownConnection`
 * reads the machine; this file only words that reading, so every surface
 * says the same thing.
 */
import type { useTranslation } from 'react-i18next';

import type { HelperCheck } from '@/types/api';

import {
  AWAY_REASONS,
  CONNECTION_PHASES,
  type AwayReason,
  type ConnectionPhase,
  type OwnConnection,
  type OwnMachineWay,
  type ShownAway,
} from './computerStatus';

type Translate = ReturnType<typeof useTranslation>['t'];

/** The helper's command on the machine. Its name is the program's, not the product's, so it never follows the brand. */
export const HELPER_COMMAND = 'langalpha-helper';

/**
 * A helper subcommand as the person types it, `sub` with its arguments. Each
 * needs the folder the helper runs with, which only the person knows, so it
 * is a placeholder.
 */
export function helperCommand(t: Translate, sub: string): string {
  return `${HELPER_COMMAND} ${sub} --dir <${t('computer.health.folderPlaceholder', 'folder')}>`;
}

/**
 * What a reason's words need beyond its keys, which are all
 * `computer.health.<part>.<reason>`.
 */
interface AwayRow {
  /** Its lead names since when (`leadAt`) where the time is known. */
  namesTime?: true;
  /** What the line offers to act on it, where the surface has somewhere to go. */
  action?: 'keepAwake';
}

const AWAY: Record<AwayReason, AwayRow> = {
  asleep: { namesTime: true, action: 'keepAwake' },
  shut_down: { namesTime: true },
  stopped: { namesTime: true },
  silent: { namesTime: true },
  updating: {},
  removed: {},
  blocked: {},
  failing: {},
};

/** Where the pairing script's tunnel logs every try, `<id>` being its folder's (`ls ~/.langalpha`). */
const TUNNEL_LOG = '~/.langalpha/tunnel-<id>/tunnel.log';

/**
 * The reasons a way of reaching the machine words its own way, and the part
 * of `computer.health` holding those words; every other reads `detail`, which
 * tells a helper's owner to run it. A remote-control Mac's helper runs inside
 * the desktop app, whose command is not on the person's PATH, so its words say
 * what to check, or point at the checks its details already show; a stopped
 * one is a login item, which after a restart runs only once someone logs in.
 * A pairing script's tunnel has no helper to run and says nothing of itself,
 * so it only goes silent, and that points at its service and its log.
 */
const OWN_DETAIL: Record<OwnMachineWay, { part: string; reasons: ReadonlySet<AwayReason> } | null> = {
  remoteControl: { part: 'detailRemoteControl', reasons: new Set(['stopped', 'silent', 'blocked', 'failing']) },
  script: { part: 'detailScript', reasons: new Set(['silent']) },
  helper: null,
  direct: null,
};

/** The line's lead for a reason; `when` is since when, empty when not known. */
export function awayLead(t: Translate, away: ShownAway, when: string): string {
  return when && AWAY[away.reason].namesTime
    ? t(`computer.health.leadAt.${away.reason}`, { time: when })
    : t(`computer.health.lead.${away.reason}`);
}

/** What the reason means and what brings the machine back, for how the machine is reached. */
export function awayDetail(t: Translate, away: ShownAway, way: OwnMachineWay): string {
  const own = OWN_DETAIL[way];
  const part = own?.reasons.has(away.reason) ? own.part : 'detail';
  const command = helperCommand(t, away.reason === 'silent' ? 'status' : 'doctor');
  if (away.reason !== 'failing') return t(`computer.health.${part}.${away.reason}`, { command, log: TUNNEL_LOG });
  const { why } = away;
  if (why && 'check' in why) return t(`computer.health.${part}.failing`, { why: failedCheckPhrase(t, why.check), command });
  if (why) return t(`computer.health.${part}.failingError`, { error: why.error, command });
  return t(`computer.health.${part}.failingNoWhy`, { command });
}

/** The line's lead for a phase; `when` is since when it is down, empty when not known. */
function connectionLead(t: Translate, phase: ConnectionPhase, when: string): string {
  switch (phase) {
    case 'up':
      return t('computer.connection.connected', 'Connected.');
    case 'connecting':
      return t('computer.connection.connecting', 'Connecting.');
    case 'disconnecting':
      return t('computer.connection.disconnecting', 'Disconnecting.');
    case 'down':
      return when
        ? t('computer.connection.disconnectedSince', 'Disconnected since {{time}}.', { time: when })
        : t('computer.connection.disconnected', 'Disconnected.');
  }
}

/** What keeps it connected, or brings it back, by how it is reached. */
function connectionDetail(t: Translate, phase: ConnectionPhase, way: OwnMachineWay, elsewhere: boolean): string {
  if (elsewhere) {
    return t('computer.connection.pairedElsewhere', 'It is connected to another account now. Reconnect it to use it here.');
  }
  const up = phase === 'up';
  switch (way) {
    case 'remoteControl':
      return up
        ? t('computer.connection.remoteControlUp', 'It stays connected while your Mac is awake and online, even with the app closed.')
        : t('computer.connection.remoteControlDown', 'Wake your Mac and check that it\'s online. It connects by itself, even with the app closed.');
    case 'helper':
    case 'script':
      return up
        ? t('computer.connection.tunnelUp', "It stays connected while it's on and online.")
        : t('computer.connection.tunnelDown', "It connects by itself whenever it's on and online.");
    default:
      return up
        ? t('computer.connection.directUp', 'It is reached over SSH each time it is used.')
        : t('computer.connection.directDown', "It's tried again the next time it's used. Check that it's on and online.");
  }
}

/** One wording of the line, and the label of what it offers to act on. */
export interface LineWords {
  lead: string;
  detail: string;
  /** Present where the line offers to keep an asleep Mac awake. */
  action: string | null;
}

function phaseWords(t: Translate, phase: ConnectionPhase, connection: OwnConnection, when: string): LineWords {
  return {
    lead: connectionLead(t, phase, when),
    detail: connectionDetail(t, phase, connection.way, connection.elsewhere),
    action: null,
  };
}

/** Why it is away, as its helper said; `keepAwake` is whether the line has somewhere to take the person. */
function awayWords(t: Translate, away: ShownAway, connection: OwnConnection, when: string, keepAwake: boolean): LineWords {
  // An asleep Mac not yet kept awake offers the setting that would keep it.
  const offers = AWAY[away.reason].action === 'keepAwake'
    && keepAwake
    && (connection.keepAwake === 'unasked' || connection.keepAwake === 'off');
  return {
    lead: awayLead(t, away, when),
    detail: awayDetail(t, away, connection.way),
    action: offers ? t('computer.health.keepAwakeLink', 'Keep it awake') : null,
  };
}

/**
 * The line as it reads now, or null where no line shows. `when` is since when
 * it is down, empty when not known; `keepAwake` is whether the surface has
 * somewhere to take the person to keep an asleep Mac awake.
 */
export function lineWords(t: Translate, connection: OwnConnection, when: string, keepAwake: boolean): LineWords | null {
  const { phase, away } = connection;
  if (!phase) return null;
  return away ? awayWords(t, away, connection, when, keepAwake) : phaseWords(t, phase, connection, when);
}

/** A reason with nothing more said, standing in for any wording of it: a failing report by its shortest. */
function bare(reason: AwayReason): ShownAway {
  return reason === 'failing' ? { reason, since: null, why: null } : { reason, since: null };
}

/**
 * Every other wording the line can take, to size it: the plain phases, and
 * where its helper can say why it is away, each reason but the one drawn as
 * it will read. `now` (the time now, in the line's words) stands in for the
 * time a later wording would name, and for this one's while unknown. A
 * machine paired elsewhere says only that until it is reconnected, so its
 * line takes no reason meanwhile.
 */
export function lineSizers(
  t: Translate, connection: OwnConnection, when: string, now: string, keepAwake: boolean,
): LineWords[] {
  const { phase, away } = connection;
  if (!phase) return [];
  const phases = CONNECTION_PHASES
    .filter((p) => away || p !== phase || (p === 'down' && !when))
    .map((p) => phaseWords(t, p, connection, now));
  const says = connection.helper && !connection.elsewhere;
  const reasons = (says ? AWAY_REASONS : [])
    .filter((reason) => !(when && reason === away?.reason))
    .map((reason) => awayWords(t, bare(reason), connection, now, keepAwake));
  return [...phases, ...reasons];
}

/** Checks the helper runs, each named for what it shows a person. */
const CHECKS = new Set(['dns_gateway', 'tcp_gateway', 'https_api', 'gateway_host_key', 'clock', 'service', 'sftp', 'xvfb']);

/** The failure kinds the helper reports, each in plain words; `error` stands in for none given. */
const FAILURES = new Set(['timed_out', 'refused', 'reset', 'dns', 'tls', 'mismatch', 'missing', 'skew', 'error']);

/** `http_403`: the server answered, with a status that isn't success. */
const HTTP_FAILURE = /^http_(\d{3})$/;

/** A check's name as a row reads it; an unknown one shows as the helper named it. */
export function checkLabel(t: Translate, name: string): string {
  if (name === 'wss_gateway') return 'WebSocket';
  return CHECKS.has(name) ? t(`computer.health.check.${name}`) : name.replace(/_/g, ' ');
}

/** What went wrong with a failed check, in a word or two. */
export function failureWords(t: Translate, failure: string | null): string {
  if (!failure) return t('computer.health.failure.error');
  const http = HTTP_FAILURE.exec(failure);
  if (http) return t('computer.health.failure.http', { status: http[1] });
  return FAILURES.has(failure) ? t(`computer.health.failure.${failure}`) : failure.replace(/_/g, ' ');
}

/** Checks whose own phrase holds only for one kind of failure. */
const PHRASED_FOR: Record<string, string> = { gateway_host_key: 'mismatch' };

/** The end of "its helper says …", for the first check that failed. */
function failedCheckPhrase(t: Translate, check: HelperCheck): string {
  const only = PHRASED_FOR[check.name];
  // The proxy answered. Show the HTTP status or TLS failure instead of "can't be reached".
  const handshake = check.name === 'tcp_gateway' && (check.failure === 'tls' || HTTP_FAILURE.test(check.failure ?? ''));
  if (!handshake && CHECKS.has(check.name) && (!only || check.failure === only)) {
    return t(`computer.health.why.${check.name}`);
  }
  // A row's label starts a line; mid-sentence it reads lower case, an
  // acronym ("SFTP") kept.
  const name = checkLabel(t, check.name);
  const label = check.name === 'wss_gateway' ? name : name.replace(/^(\p{Lu})(?=\p{Ll})/u, (c) => c.toLowerCase());
  return t('computer.health.why.other', { check: label, failure: failureWords(t, check.failure) });
}
