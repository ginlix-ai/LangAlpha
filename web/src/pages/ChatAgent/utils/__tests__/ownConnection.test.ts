/**
 * One reading of a machine whose status is its connection: why it is away,
 * only while disconnected; its badge; how it is reached; its helper's word;
 * whether keep awake is offered and answered; and which of its notes show.
 */
import { describe, expect, it } from 'vitest';

import i18n from '@/i18n';
import type { Computer, ComputerSsh, ComputerSshHealth } from '@/types/api';

import { computerStatusUi, connectionNotices, ownConnection } from '../computerStatus';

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

/** A Mac under remote control, with what a test changes of its `ssh`. */
function mac(ssh: Partial<ComputerSsh> | null, kind = 'ssh'): Computer {
  return {
    computer_id: 'c1', user_id: 'u1', kind, name: 'alex-mac', status: 'running', resource_tier: 'standard',
    is_always_on: false, is_primary: false, root_dir: '/Users/alex/langalpha', provider_ref: 'box',
    ssh: ssh && {
      host: 'mac', port: 22, username: 'alex', fingerprint: null, tunnel: true, tunnel_connected: true,
      helper: true, os: 'Darwin', keep_awake: null, ...ssh,
    },
  };
}

const helperAway = (computer: Computer) => ownConnection(computer)?.away ?? null;
const helperCrashes = (computer: Computer) => ownConnection(computer)?.helper?.crashes ?? null;
const keepAwake = (computer: Computer) => ownConnection(computer)?.keepAwake ?? 'unoffered';

describe('why it is away', () => {
  it('reads the helper only while the machine is disconnected', () => {
    expect(helperAway(machine('stopped', health('asleep')))).toEqual({ reason: 'asleep', since: SINCE });
    expect(helperAway(machine('running', health('asleep')))).toBeNull();
    expect(helperAway(machine('starting', health('asleep')))).toBeNull();
    expect(helperAway(machine('stopping', health('asleep')))).toBeNull();
  });

  it('says nothing without health, or for a word that adds nothing', () => {
    expect(helperAway(machine('stopped', null))).toBeNull();
    expect(helperAway(machine('stopped', health('connected')))).toBeNull();
    expect(helperAway(machine('stopped', health('moved_to_mars')))).toBeNull();
  });

  it('leaves a machine held stopped to its failure', () => {
    const held = machine('stopped', health('asleep'), { start_failure: { code: 'root_dir', message: 'x', remedy: 'reinstall', at: SINCE } });
    expect(helperAway(held)).toBeNull();
    const explained = machine('stopped', health('asleep'), { start_failure: { code: 'not_connected', message: 'x', remedy: 'retry', at: SINCE } });
    expect(helperAway(explained)?.reason).toBe('asleep');
  });

  it('never reads a hosted machine', () => {
    expect(ownConnection(machine('stopped', health('asleep'), { kind: 'daytona' }))).toBeNull();
  });

  it('names every way to the connection server that failed, and no other check beside them', () => {
    const checks = [
      { name: 'dns_gateway', ok: true, failure: null },
      { name: 'tcp_gateway', ok: false, failure: 'timed_out' },
      { name: 'wss_gateway', ok: false, failure: 'http_403' },
      { name: 'clock', ok: false, failure: 'skew' },
    ];
    expect(helperAway(machine('stopped', health('failing', { detail: { checks } })))).toEqual(
      { reason: 'failing', since: SINCE, why: { checks: [checks[1], checks[2]] } },
    );
  });

  it('names the first failed check of a failing report, else its last error', () => {
    const checks = [
      { name: 'dns_gateway', ok: true, failure: null },
      { name: 'clock', ok: false, failure: 'skew' },
      { name: 'sftp', ok: false, failure: 'missing' },
    ];
    expect(helperAway(machine('stopped', health('failing', { detail: { checks, last_error: 'x' } })))).toEqual(
      { reason: 'failing', since: SINCE, why: { checks: [checks[1]] } },
    );
    expect(helperAway(machine('stopped', health('failing', { detail: { last_error: 'connect timed out' } })))).toEqual(
      { reason: 'failing', since: SINCE, why: { error: 'connect timed out' } },
    );
    expect(helperAway(machine('stopped', health('failing')))).toEqual({ reason: 'failing', since: SINCE, why: null });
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

describe('how it is reached', () => {
  // As the server reads it: only a Mac's helper runs inside the app.
  it('is remote control only for a Mac the helper answers for', () => {
    expect(ownConnection(mac({}))?.way).toBe('remoteControl');
    expect(ownConnection(mac({ os: 'Linux' }))?.way).toBe('helper');
    expect(ownConnection(mac({ helper: false, tunnel: false }))?.way).toBe('direct');
  });

  // As the server tells them apart: a helper's tunnel is one whose helper
  // named its version, whatever its pairing recorded.
  it("tells a helper's tunnel from the pairing script's", () => {
    expect(ownConnection(mac({ helper: false }))?.way).toBe('script');
    expect(ownConnection(mac({ helper: false, os: 'Linux', health: health('silent', { helper_version: '0.1.0' }) }))?.way)
      .toBe('helper');
  });
});

describe('its helper', () => {
  it('is read only through a tunnel', () => {
    expect(ownConnection(mac({ tunnel: false, helper: false }))?.helper).toBeNull();
    expect(ownConnection(mac({}))?.helper).toMatchObject({ version: null, transport: null, outdated: false });
  });

  it('holds what a hello said while the hello holds', () => {
    const hello = mac({ health: health('connected', { detail: { transport: '443' } }) });
    expect(ownConnection(hello)).toMatchObject({ hello: true, helper: { version: '0.2.0', transport: '443' } });
    const away = mac({ health: health('asleep', { detail: { transport: '443' } }) });
    expect(ownConnection({ ...away, status: 'stopped' })).toMatchObject({ hello: false, helper: { transport: null } });
  });

  it("keeps a failure report's checks, and no other reason's", () => {
    const checks = [{ name: 'tcp_gateway', ok: false, failure: 'timed_out' }];
    const blocked = machine('stopped', health('blocked', { detail: { checks }, reported_at: SINCE }));
    expect(ownConnection(blocked)?.helper).toMatchObject({ reportedChecks: checks, reportedAt: SINCE });
    expect(ownConnection(machine('stopped', health('silent', { detail: { checks } })))?.helper?.reportedChecks).toBeNull();
  });
});

describe('crashes', () => {
  it('speaks for a connected helper only once it crashes more than three times a day', () => {
    expect(helperCrashes(machine('running', health('connected', { crashes_24h: 3 })))).toBeNull();
    expect(helperCrashes(machine('running', health('connected', { crashes_24h: 4 })))).toEqual({ count: 4, capped: false });
    expect(helperCrashes(machine('stopped', health('connected', { crashes_24h: 9 })))).toBeNull();
    expect(helperCrashes(machine('running', null))).toBeNull();
  });

  // The server counts no further than ten, so ten may be more.
  it('says where the count stops', () => {
    expect(helperCrashes(machine('running', health('connected', { crashes_24h: 10 })))).toEqual({ count: 10, capped: true });
  });
});

describe('keep awake', () => {
  // Every helper that keeps a Mac awake names its version in its hello.
  const said = { health: health('connected') };

  it('is offered on a Mac whose helper is reached through its tunnel', () => {
    expect(keepAwake(mac(said))).toBe('unasked');
    expect(keepAwake(mac({ ...said, os: 'Linux' }))).toBe('unoffered');
    expect(keepAwake(mac({ ...said, tunnel: false }))).toBe('unoffered');
    expect(keepAwake(mac(null, 'daytona'))).toBe('unoffered');
  });

  it('is offered on a Mac running the helper itself once it has said hello', () => {
    expect(keepAwake(mac({ ...said, helper: false }))).toBe('unasked');
    expect(keepAwake(mac({ ...said, helper: false, os: 'Linux' }))).toBe('unoffered');
  });

  // Until then nothing on the machine would hear the answer.
  it('is not offered before the helper has said hello on this pairing', () => {
    expect(keepAwake(mac({ health: health('silent', { helper_version: null }) }))).toBe('unoffered');
    expect(keepAwake(mac({ helper: false }))).toBe('unoffered');
  });

  // A tunnel lookup that failed for a moment reads no health, as a create's
  // answer can, and the question that create asks is asked only once.
  it('is still offered on a remote-control Mac whose health is not known', () => {
    expect(keepAwake(mac({ health: null }))).toBe('unasked');
    expect(keepAwake(mac({}))).toBe('unasked');
    expect(keepAwake(mac({ health: null, helper_outdated: true }))).toBe('unoffered');
  });

  it('is not offered while the helper is stopped or removed, and still is while the Mac sleeps', () => {
    expect(keepAwake(mac({ health: health('stopped') }))).toBe('unoffered');
    expect(keepAwake(mac({ health: health('removed') }))).toBe('unoffered');
    expect(keepAwake(mac({ health: health('asleep') }))).toBe('unasked');
  });

  // A helper from before the control channel never hears the choice.
  it('is not offered to a helper too old to speak to the server', () => {
    expect(keepAwake(mac({ ...said, helper_outdated: true }))).toBe('unoffered');
  });

  // An older server leaves the key out and refuses every answer.
  it('is not offered by a server that does not send the choice', () => {
    expect(keepAwake(mac({ ...said, keep_awake: undefined }))).toBe('unoffered');
  });

  it('reads the answer', () => {
    expect(keepAwake(mac({ ...said, keep_awake: null }))).toBe('unasked');
    expect(keepAwake(mac({ ...said, keep_awake: false }))).toBe('off');
    expect(keepAwake(mac({ ...said, keep_awake: true }))).toBe('on');
  });
});

describe('its notes', () => {
  it('lists the line, then an outdated helper, then one that keeps restarting', () => {
    expect(connectionNotices(ownConnection(mac({ health: health('connected') })))).toEqual(['line']);
    expect(connectionNotices(ownConnection(mac({ helper_outdated: true })))).toEqual(['line', 'outdated']);
    expect(connectionNotices(ownConnection(mac({ health: health('connected', { crashes_24h: 5 }) })))).toEqual(['line', 'crashes']);
    expect(connectionNotices(ownConnection({ ...mac({}), status: 'error' }))).toEqual([]);
    expect(connectionNotices(null)).toEqual([]);
  });
});
