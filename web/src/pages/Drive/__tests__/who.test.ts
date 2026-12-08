import i18n from 'i18next';
import { describe, expect, it } from 'vitest';
import type { DriveModifiedBy } from '@/types/drive';
import { isViewer, whoLabel } from '../who';

const by = (over: Partial<DriveModifiedBy>): DriveModifiedBy => ({
  kind: 'person', user_id: 'u-me', user_name: 'Me', yours: true, agent: null, via: 'app', thread_id: null, thread_title: null, ...over,
});
const theirs = { user_id: 'u-dana', user_name: 'Dana', yours: false };
const who = (b: DriveModifiedBy | null) => whoLabel(i18n.t, b);

describe('whoLabel', () => {
  it('says You for the signed-in person', () => {
    expect(who(by({}))).toBe('You');
    expect(isViewer(by({}))).toBe(true);
  });

  it('names a colleague', () => {
    expect(who(by(theirs))).toBe('Dana');
    expect(isViewer(by(theirs))).toBe(false);
  });

  it('says Someone for a colleague the server has no name for', () => {
    expect(who(by({ yours: false, user_name: null }))).toBe('Someone');
    expect(who(by({ yours: false, user_name: undefined }))).toBe('Someone');
  });

  it('calls the signed-in person\'s agent Agent, and a subagent by its name', () => {
    expect(who(by({ kind: 'agent', agent: 'main' }))).toBe('Agent');
    expect(who(by({ kind: 'agent', agent: 'research' }))).toBe('research subagent');
    // An agent's change is never the person's own hand.
    expect(isViewer(by({ kind: 'agent', agent: 'main' }))).toBe(false);
  });

  it('calls a colleague\'s agent theirs', () => {
    expect(who(by({ ...theirs, kind: 'agent', agent: 'main' }))).toBe("Dana's agent");
    expect(who(by({ ...theirs, kind: 'agent', agent: 'research' }))).toBe("Dana's research subagent");
    expect(who(by({ kind: 'agent', agent: null, yours: false, user_name: null }))).toBe("Someone's agent");
  });

  it('reads an actor with no yours field as the caller\'s own', () => {
    const { yours: _yours, ...bare } = by({});
    expect(who(bare)).toBe('You');
    expect(isViewer(bare)).toBe(true);
    expect(who({ ...bare, kind: 'agent', agent: 'main' })).toBe('Agent');
  });

  it('names the system and nobody', () => {
    expect(who(by({ kind: 'system' }))).toBe('System');
    expect(who(null)).toBe('');
  });
});
