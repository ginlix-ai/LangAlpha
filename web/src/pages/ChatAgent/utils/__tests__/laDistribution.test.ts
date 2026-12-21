// @vitest-environment node
import { expect, it, vi } from 'vitest';
import { parseAppCommand, parseLaCommand } from '../laCommand';

vi.mock('../laGrammar.generated', async (original) => ({
  ...await original<typeof import('../laGrammar.generated')>(),
  LA_PROGRAMS: ['quillbox', 'qbx'],
}));

it('recognizes only this distribution in both Bash renderers', () => {
  for (const program of ['quillbox', 'qbx', '/usr/bin/qbx']) {
    expect(parseLaCommand(`${program} threads list`)?.kind).toBe('listThreads');
    expect(parseAppCommand(`${program} slack channel open`)?.app).toBe('slack');
  }
  for (const other of ['la', 'langalpha', 'qbx-extra', '/usr/bin/notqbx', 'QBX', 'quillbox/']) {
    expect(parseLaCommand(`${other} threads list`)).toBeNull();
    expect(parseAppCommand(`${other} slack channel open`)).toBeNull();
  }
});
