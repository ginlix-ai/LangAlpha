/**
 * A disconnected own machine whose helper said why reads as that reason, on
 * its badge and in its connection line, in both languages; a connected helper
 * speaks up only once it keeps crashing; and anything this build does not
 * know leaves the plain connected or disconnected.
 */
import { describe, expect, it } from 'vitest';

import i18n from '@/i18n';
import type { Computer, ComputerSshHealth } from '@/types/api';

import {
  AWAY_REASONS,
  awayDetail,
  awayFromHealth,
  awayLead,
  checkLabel,
  failureWords,
  type ShownAway,
} from '../computerHealth';
import { computerStatusUi, ownConnection, type OwnMachineWay } from '../computerStatus';

const en = i18n.getFixedT('en-US');
const zh = i18n.getFixedT('zh-CN');
const SINCE = '2026-12-08T14:02:00Z';

function health(reason: string, over: Partial<ComputerSshHealth> = {}): ComputerSshHealth {
  return { reason, since: SINCE, detail: {}, helper_version: '0.2.0', crashes_24h: 0, reported_at: null, ...over };
}

function machine(status: string, h: ComputerSshHealth | null, over: Partial<Computer> = {}): Computer {
  return {
    computer_id: 'c1', user_id: 'u1', kind: 'ssh', name: 'ml-server', status, resource_tier: 'standard',
    is_always_on: false, is_primary: false, root_dir: '/home/dev/langalpha', provider_ref: 'box',
    ssh: { host: 'ml', port: 22, username: 'dev', fingerprint: null, tunnel: true, tunnel_connected: false, helper: false, health: h },
    ...over,
  };
}

/** A reason as the line reads it, with what a test leaves out filled in. */
function away(over: Partial<ShownAway> & Pick<ShownAway, 'reason'>): ShownAway {
  return { since: null, check: null, lastError: null, ...over };
}

const helperAway = (computer: Computer) => ownConnection(computer)?.away ?? null;
const helperCrashes = (computer: Computer) => ownConnection(computer)?.crashes ?? null;

function line(shown: ShownAway, t = en, when = '2:02 PM', way: OwnMachineWay = 'tunnel'): string {
  return `${awayLead(t, shown, when)} ${awayDetail(t, shown, way)}`;
}

describe('why it is away', () => {
  it('reads the helper only while the machine is disconnected', () => {
    expect(helperAway(machine('stopped', health('asleep')))).toEqual(away({ reason: 'asleep', since: SINCE }));
    expect(helperAway(machine('running', health('asleep')))).toBeNull();
    expect(helperAway(machine('starting', health('asleep')))).toBeNull();
    expect(helperAway(machine('stopping', health('asleep')))).toBeNull();
  });

  it('says nothing without health, or for a word that adds nothing', () => {
    expect(helperAway(machine('stopped', null))).toBeNull();
    expect(helperAway(machine('stopped', health('connected')))).toBeNull();
    expect(helperAway(machine('stopped', health('moved_to_mars')))).toBeNull();
  });

  it('leaves a machine held stopped to its failure, and one paired elsewhere to its own words', () => {
    const held = machine('stopped', health('asleep'), { start_failure: { code: 'root_dir', message: 'x', remedy: 'reinstall', at: SINCE } });
    expect(helperAway(held)).toBeNull();
    const explained = machine('stopped', health('asleep'), { start_failure: { code: 'not_connected', message: 'x', remedy: 'retry', at: SINCE } });
    expect(helperAway(explained)?.reason).toBe('asleep');
    const elsewhere = machine('stopped', health('silent'));
    elsewhere.ssh!.paired_elsewhere = true;
    expect(helperAway(elsewhere)).toBeNull();
  });

  it('never reads a hosted machine', () => {
    expect(helperAway(machine('stopped', health('asleep'), { kind: 'daytona' }))).toBeNull();
  });

  it('names the first failed check of a failing report, else its last error', () => {
    const checks = [
      { name: 'dns_gateway', ok: true, failure: null },
      { name: 'clock', ok: false, failure: 'skew' },
      { name: 'sftp', ok: false, failure: 'missing' },
    ];
    expect(awayFromHealth(health('failing', { detail: { checks, last_error: 'x' } }))).toEqual(
      away({ reason: 'failing', since: SINCE, check: checks[1], lastError: 'x' }),
    );
    expect(awayFromHealth(health('failing', { detail: { last_error: 'connect timed out' } }))).toEqual(
      away({ reason: 'failing', since: SINCE, lastError: 'connect timed out' }),
    );
  });
});

describe('the badge', () => {
  it('names why a disconnected machine is away in place of Disconnected', () => {
    expect(computerStatusUi(machine('stopped', health('asleep'))).fallback).toBe('Asleep');
    expect(computerStatusUi(machine('stopped', health('silent'))).fallback).toBe('Offline');
    expect(computerStatusUi(machine('stopped', health('stopped'))).fallback).toBe('Helper stopped');
    expect(computerStatusUi(machine('stopped', health('blocked'))).shape).toBe('icon');
    expect(en(computerStatusUi(machine('stopped', health('shut_down'))).labelKey)).toBe('Shut down');
    expect(zh(computerStatusUi(machine('stopped', health('failing'))).labelKey)).toBe('无法连接');
  });

  it('keeps the status everywhere else', () => {
    expect(computerStatusUi(machine('running', health('asleep'))).fallback).toBe('Connected');
    expect(computerStatusUi(machine('running', health('connected', { crashes_24h: 9 }))).fallback).toBe('Connected');
    expect(computerStatusUi(machine('stopped', null)).fallback).toBe('Disconnected');
    expect(computerStatusUi(machine('stopped', health('moved_to_mars'))).fallback).toBe('Disconnected');
    expect(computerStatusUi(machine('starting', health('asleep'))).fallback).toBe('Connecting');
    const held = machine('stopped', health('asleep'), { start_failure: { code: 'root_dir', message: 'x', remedy: 'reinstall', at: SINCE } });
    expect(computerStatusUi(held).fallback).toBe('Disconnected');
  });
});

describe('the connection line', () => {
  it('words every reason', () => {
    expect(line(away({ reason: 'asleep', since: SINCE }))).toBe('Asleep since 2:02 PM. It reconnects when it wakes.');
    expect(line(away({ reason: 'shut_down', since: SINCE }))).toBe("Shut down at 2:02 PM. It reconnects once it's turned on.");
    expect(line(away({ reason: 'stopped', since: SINCE }))).toBe(
      'Went offline at 2:02 PM. Its helper stopped. It reconnects once the helper runs again.',
    );
    expect(line(away({ reason: 'silent', since: SINCE }))).toBe(
      "No word since 2:02 PM. It may be off or offline. If it's on, run langalpha-helper status there.",
    );
    expect(line(away({ reason: 'updating' }))).toBe('Updating its helper. It reconnects once the update finishes.');
    expect(line(away({ reason: 'removed' }))).toBe("Helper removed. Its helper was removed, so it can't connect.");
    expect(line(away({ reason: 'blocked' }))).toBe(
      "Blocked. It can't reach the connection server, which the network may block. Run langalpha-helper doctor there.",
    );
    expect(line(away({ reason: 'failing', check: { name: 'clock', ok: false, failure: 'skew' } }))).toBe(
      "Can't connect. Its helper says its clock is off. Run langalpha-helper doctor there.",
    );
  });

  it('leaves the time out when there is none', () => {
    expect(line(away({ reason: 'asleep', since: null }), en, '')).toBe('Asleep. It reconnects when it wakes.');
    expect(line(away({ reason: 'silent', since: null }), en, '')).toMatch(/^No word from it\. /);
  });

  it('falls back to the last error, then to no reason, for a failing report', () => {
    expect(line(away({ reason: 'failing', check: null, lastError: 'connect timed out' }))).toBe(
      "Can't connect. Its last try failed (connect timed out). Run langalpha-helper doctor there.",
    );
    expect(line(away({ reason: 'failing', check: null, lastError: null }))).toBe(
      "Can't connect. Run langalpha-helper doctor there to see why.",
    );
  });

  // The desktop app's helper is not on the person's PATH, so no command is named.
  it("tells a remote-control Mac what to check rather than a command it can't run", () => {
    const tcp = { name: 'tcp_gateway', ok: false, failure: 'timed_out' };
    const shown = [
      away({ reason: 'silent' }),
      away({ reason: 'blocked' }),
      away({ reason: 'failing', check: tcp }),
      away({ reason: 'failing', lastError: 'connect timed out' }),
      away({ reason: 'failing' }),
    ];
    for (const each of shown) {
      for (const t of [en, zh]) expect(awayDetail(t, each, 'remoteControl')).not.toMatch(/langalpha-helper/);
    }
    expect(awayDetail(en, away({ reason: 'failing', check: tcp }), 'remoteControl')).toBe(
      "Its helper says the connection server can't be reached. See its checks in the computer's details.",
    );
  });

  it('words an unknown failed check by its name and failure kind', () => {
    const failing = away({ reason: 'failing', check: { name: 'disk_space', ok: false, failure: 'too_full' } });
    expect(awayDetail(en, failing, 'tunnel')).toBe('Its helper says the disk space check failed (too full). Run langalpha-helper doctor there.');
  });

  it('has Chinese words for every reason, with and without a time', () => {
    const shown: ShownAway[] = AWAY_REASONS.map((reason) => awayFromHealth(health(reason))!);
    for (const each of shown) {
      for (const t of [en, zh]) {
        for (const when of ['2:02 PM', '']) {
          for (const way of ['tunnel', 'remoteControl'] as const) {
            expect(line(each, t, when, way)).not.toMatch(/computer\.health|\{\{/);
          }
        }
      }
    }
    expect(line(away({ reason: 'asleep', since: SINCE }), zh, '14:02')).toBe('自 14:02 起进入睡眠。 唤醒后会自动重新连接。');
  });
});

describe('crashes', () => {
  it('speaks for a connected helper only once it crashes more than three times a day', () => {
    expect(helperCrashes(machine('running', health('connected', { crashes_24h: 3 })))).toBeNull();
    expect(helperCrashes(machine('running', health('connected', { crashes_24h: 4 })))).toBe(4);
    expect(helperCrashes(machine('stopped', health('connected', { crashes_24h: 9 })))).toBeNull();
    expect(helperCrashes(machine('running', null))).toBeNull();
  });

  it('says how many times, in both languages', () => {
    expect(en('computer.health.crashed', { count: 5 })).toBe('Its helper stopped unexpectedly 5 times in the last day and restarted.');
    expect(zh('computer.health.crashed', { count: 5 })).toBe('过去 24 小时内，它的辅助程序意外停止了 5 次，已自动重启。');
    expect(zh('computer.health.crashedAtLeast', { max: 10 })).toBe('过去 24 小时内，它的辅助程序意外停止了至少 10 次，已自动重启。');
  });
});

describe('check words', () => {
  it('has a label for every known check and words for every known failure, in both languages', () => {
    const checks = ['dns_gateway', 'tcp_gateway', 'https_api', 'gateway_host_key', 'clock', 'service', 'sftp', 'xvfb'];
    const failures = ['timed_out', 'refused', 'reset', 'dns', 'tls', 'http_403', 'mismatch', 'missing', 'skew', 'error'];
    for (const t of [en, zh]) {
      for (const name of checks) {
        expect(checkLabel(t, name)).not.toMatch(/computer\.health/);
        expect(awayDetail(t, away({ reason: 'failing', check: { name, ok: false, failure: null } }), 'tunnel')).not.toMatch(
          /computer\.health/,
        );
      }
      for (const kind of failures) expect(failureWords(t, kind)).not.toMatch(/computer\.health/);
    }
    expect(failureWords(en, 'timed_out')).toBe('Timed out');
    expect(failureWords(en, 'http_403')).toBe('Answered with HTTP 403');
    expect(failureWords(zh, 'http_502')).toBe('返回 HTTP 502');
    expect(failureWords(en, 'http_abc')).toBe('http abc');
    expect(failureWords(en, null)).toBe('Failed');
  });
});
