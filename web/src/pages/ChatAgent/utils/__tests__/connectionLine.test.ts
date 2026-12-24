/**
 * The connection line in words: why a disconnected machine is away and what
 * brings it back, by how it is reached, in both languages; the line's other
 * wordings, which size it; a helper's crashes; and its checks.
 */
import { describe, expect, it } from 'vitest';

import i18n from '@/i18n';
import type { Computer, ComputerSshHealth, HelperCheck } from '@/types/api';

import { AWAY_REASONS, ownConnection, type AwayReason, type OwnMachineWay, type ShownAway } from '../computerStatus';
import { awayDetail, awayLead, checkLabel, failureWords, lineSizers, lineWords } from '../connectionLine';

const en = i18n.getFixedT('en-US');
const zh = i18n.getFixedT('zh-CN');
const SINCE = '2026-12-08T14:02:00Z';

/** A reason as the line reads it; a failing one says why through `why`. */
function away(reason: Exclude<AwayReason, 'failing'>, since: string | null = null): ShownAway {
  return { reason, since };
}

function failing(why: { checks: HelperCheck[] } | { error: string } | null = null): ShownAway {
  return { reason: 'failing', since: null, why };
}

/** Every reason, as the bare reason a helper could send. */
const EVERY: ShownAway[] = AWAY_REASONS.map((reason) => (reason === 'failing' ? failing() : away(reason)));

function line(shown: ShownAway, t = en, when = '2:02 PM', way: OwnMachineWay = 'helper'): string {
  return `${awayLead(t, shown, when)} ${awayDetail(t, shown, way)}`;
}

function health(reason: string, over: Partial<ComputerSshHealth> = {}): ComputerSshHealth {
  return { reason, since: SINCE, detail: {}, helper_version: '0.2.0', crashes_24h: 0, reported_at: null, ...over };
}

function machine(status: string, h: ComputerSshHealth | null, over: Partial<Computer['ssh'] & object> = {}): Computer {
  return {
    computer_id: 'c1', user_id: 'u1', kind: 'ssh', name: 'alex-mac', status, resource_tier: 'standard',
    is_always_on: false, is_primary: false, root_dir: '/Users/alex/langalpha', provider_ref: 'box',
    ssh: {
      host: 'mac', port: 22, username: 'alex', fingerprint: null, tunnel: true, tunnel_connected: false,
      helper: true, os: 'Darwin', keep_awake: null, health: h, ...over,
    },
  };
}

describe('the connection line', () => {
  it('words every reason', () => {
    expect(line(away('asleep', SINCE))).toBe('Asleep since 2:02 PM. It reconnects when it wakes.');
    expect(line(away('shut_down', SINCE))).toBe("Shut down at 2:02 PM. It reconnects once it's turned on.");
    expect(line(away('stopped', SINCE))).toBe(
      'Went offline at 2:02 PM. Its helper stopped. It reconnects once the helper runs again.',
    );
    expect(line(away('silent', SINCE))).toBe(
      "No word since 2:02 PM. It may be off or offline. If it's on, run langalpha-helper status --dir <folder> there.",
    );
    expect(line(away('updating'))).toBe('Updating its helper. It reconnects once the update finishes.');
    expect(line(away('removed'))).toBe("Helper removed. Its helper was removed, so it can't connect.");
    expect(line(away('blocked'))).toBe(
      "Blocked. It can't reach the connection server, which the network may block. Run langalpha-helper doctor --dir <folder> there.",
    );
    expect(line(failing({ checks: [{ name: 'clock', ok: false, failure: 'skew' }] }))).toBe(
      "Can't connect. Its helper says its clock is off. Run langalpha-helper doctor --dir <folder> there.",
    );
  });

  it('leaves the time out when there is none', () => {
    expect(line(away('asleep'), en, '')).toBe('Asleep. It reconnects when it wakes.');
    expect(line(away('silent'), en, '')).toMatch(/^No word from it\. /);
  });

  it('falls back to the last error, then to no reason, for a failing report', () => {
    expect(line(failing({ error: 'connect timed out' }))).toBe(
      "Can't connect. Its last try failed (connect timed out). Run langalpha-helper doctor --dir <folder> there.",
    );
    expect(line(failing())).toBe(
      "Can't connect. Run langalpha-helper doctor --dir <folder> there to see why.",
    );
  });

  // Both commands need the helper's folder, which only the person knows.
  it("names the folder as a placeholder in the reader's language", () => {
    expect(awayDetail(zh, away('blocked'), 'helper')).toBe(
      '它连不上连接服务器，可能被网络拦截了。请在那台机器上运行 langalpha-helper doctor --dir <目录>。',
    );
  });

  // The desktop app's helper is not on the person's PATH, so no command is named.
  it("tells a remote-control Mac what to check rather than a command it can't run", () => {
    const tcp = { name: 'tcp_gateway', ok: false, failure: 'timed_out' };
    const shown = [
      away('silent'),
      away('blocked'),
      failing({ checks: [tcp] }),
      failing({ error: 'connect timed out' }),
      failing(),
    ];
    for (const each of shown) {
      for (const t of [en, zh]) expect(awayDetail(t, each, 'remoteControl')).not.toMatch(/langalpha-helper/);
    }
    expect(awayDetail(en, failing({ checks: [tcp] }), 'remoteControl')).toBe(
      "Its helper says the connection server can't be reached. See its checks in the computer's details.",
    );
  });

  it('says what both ways to the connection server failed with', () => {
    const checks = [
      { name: 'tcp_gateway', ok: false, failure: 'timed_out' },
      { name: 'wss_gateway', ok: false, failure: 'http_403' },
    ];
    expect(awayDetail(en, failing({ checks }), 'remoteControl')).toBe(
      "Its helper says the connection server can't be reached and the connection over port 443 failed (Answered with HTTP 403). See its checks in the computer's details.",
    );
    expect(awayDetail(zh, failing({ checks }), 'remoteControl')).toBe(
      '辅助程序报告：无法访问连接服务器，通过 443 端口连接失败（返回 HTTP 403）。可在这台计算机的详情中查看检查结果。',
    );
  });

  it('identifies a WebSocket reset after reaching the proxy', () => {
    const check = { name: 'wss_gateway', ok: false, failure: 'reset' };
    for (const t of [en, zh]) {
      const message = awayDetail(t, failing({ checks: [check] }), 'helper');
      expect(message).toContain('443');
      expect(message).toContain(failureWords(t, 'reset'));
    }
  });

  // A pairing script's tunnel has no helper to run, and only ever goes silent.
  it("points a silent script tunnel at its service and log, not a helper's command", () => {
    expect(awayDetail(en, away('silent'), 'script')).toBe(
      "It may be off or offline. If it's on, check that its tunnel's service is running, and see ~/.langalpha/tunnel-<id>/tunnel.log there for why it can't connect.",
    );
    expect(awayDetail(zh, away('silent'), 'script')).toBe(
      '它可能已关机或离线。如果它开着，请确认隧道服务正在运行，并在那台机器上查看 ~/.langalpha/tunnel-<id>/tunnel.log，了解它连不上的原因。',
    );
    expect(awayDetail(en, away('silent'), 'helper')).toBe(
      "It may be off or offline. If it's on, run langalpha-helper status --dir <folder> there.",
    );
  });

  it("says the connection server's key doesn't match only when the helper saw a mismatch", () => {
    const key = (failure: string) => failing({ checks: [{ name: 'gateway_host_key', ok: false, failure }] });
    expect(awayDetail(en, key('mismatch'), 'helper')).toMatch(/key doesn't match the pairing/);
    const timedOut = awayDetail(en, key('timed_out'), 'helper');
    expect(timedOut).toBe("Its helper says the connection server's key check failed (Timed out). Run langalpha-helper doctor --dir <folder> there.");
  });

  it('words an unknown failed check by its name and failure kind', () => {
    const unknown = failing({ checks: [{ name: 'disk_space', ok: false, failure: 'too_full' }] });
    expect(awayDetail(en, unknown, 'helper')).toBe('Its helper says the disk space check failed (too full). Run langalpha-helper doctor --dir <folder> there.');
  });

  it('has Chinese words for every reason, with and without a time', () => {
    for (const each of EVERY) {
      for (const t of [en, zh]) {
        for (const when of ['2:02 PM', '']) {
          for (const way of ['helper', 'script', 'remoteControl'] as const) {
            expect(line(each, t, when, way)).not.toMatch(/computer\.health|\{\{/);
          }
        }
      }
    }
    expect(line(away('asleep', SINCE), zh, '14:02')).toBe('自 14:02 起进入睡眠。 唤醒后会自动重新连接。');
  });
});

describe('the line as a whole', () => {
  it('reads the phase while the helper said nothing more', () => {
    const words = lineWords(en, ownConnection(machine('running', health('connected')))!, '', false);
    expect(words).toEqual({
      lead: 'Connected.',
      detail: 'It stays connected while your Mac is awake and online, even with the app closed.',
      action: null,
    });
    expect(lineWords(en, ownConnection(machine('error', null))!, '', false)).toBeNull();
  });

  it('says a machine paired elsewhere is connected to another account', () => {
    const words = lineWords(en, ownConnection(machine('stopped', null, { paired_elsewhere: true }))!, '', false);
    expect(words?.detail).toBe('It is connected to another account now. Reconnect it to use it here.');
  });

  it('offers to keep an asleep Mac awake until it is, where the surface has somewhere to go', () => {
    const asleep = (keepAwake: boolean | null) => ownConnection(machine('stopped', health('asleep'), { keep_awake: keepAwake }))!;
    expect(lineWords(en, asleep(null), '', true)?.action).toBe('Keep it awake');
    expect(lineWords(en, asleep(false), '', true)?.action).toBe('Keep it awake');
    expect(lineWords(en, asleep(true), '', true)?.action).toBeNull();
    expect(lineWords(en, asleep(null), '', false)?.action).toBeNull();
  });

  it('sizes by every other wording, and a machine paired elsewhere by the phases alone', () => {
    const up = lineSizers(en, ownConnection(machine('running', health('connected')))!, '', '9:00 AM', false);
    expect(up.map((w) => w.lead)).toEqual(expect.arrayContaining(['Disconnected since 9:00 AM.', 'Blocked.', "Can't connect."]));
    expect(up.map((w) => w.lead)).not.toContain('Connected.');
    const asleep = lineSizers(en, ownConnection(machine('stopped', health('asleep')))!, '2:02 PM', '9:00 AM', false);
    expect(asleep.map((w) => w.lead)).not.toContain('Asleep since 2:02 PM.');
    expect(asleep.map((w) => w.lead)).toContain('Disconnected since 9:00 AM.');
    const elsewhere = lineSizers(en, ownConnection(machine('stopped', null, { paired_elsewhere: true }))!, '', '9:00 AM', false);
    expect(elsewhere.map((w) => w.lead)).not.toContain('Blocked.');
  });
});

describe('crashes', () => {
  it('says how many times, in both languages', () => {
    expect(en('computer.health.crashed', { count: 5 })).toBe('Its helper stopped unexpectedly 5 times in the last day and restarted.');
    expect(zh('computer.health.crashed', { count: 5 })).toBe('过去 24 小时内，它的辅助程序意外停止了 5 次，已自动重启。');
    expect(zh('computer.health.crashedAtLeast', { max: 10 })).toBe('过去 24 小时内，它的辅助程序意外停止了至少 10 次，已自动重启。');
  });
});

describe('check words', () => {
  it('has a label for every known check and words for every known failure, in both languages', () => {
    const checks = ['dns_gateway', 'tcp_gateway', 'wss_gateway', 'https_api', 'gateway_host_key', 'clock', 'service', 'sftp', 'xvfb'];
    const failures = ['timed_out', 'refused', 'reset', 'stalled', 'dns', 'tls', 'http_403', 'mismatch', 'missing', 'skew', 'error'];
    for (const t of [en, zh]) {
      for (const name of checks) {
        expect(checkLabel(t, name)).not.toMatch(/computer\.health/);
        expect(awayDetail(t, failing({ checks: [{ name, ok: false, failure: null }] }), 'helper')).not.toMatch(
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
