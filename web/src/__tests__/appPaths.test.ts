// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { APP_PATH_SEGMENTS } from '../appPaths';
import { WELCOME_PATH } from '../pages/Onboarding/welcome/paths';

/**
 * Every first segment `App.tsx` routes ahead of the shell is in the list a
 * pack's route section is checked against, so a page added there cannot be
 * shadowed by a pack's section of the same name, or shadow it.
 */

const APP = readFileSync(path.resolve(__dirname, '../App.tsx'), 'utf8');

describe('the segments App.tsx routes', () => {
  it('are all in APP_PATH_SEGMENTS', () => {
    const literal = [...APP.matchAll(/<Route\s+path="\/([^/"*:]+)/g)].map(([, segment]) => segment);
    expect(literal.length).toBeGreaterThan(5);
    // A path named by a constant: each one App.tsx uses is known here.
    const named = [...APP.matchAll(/<Route\s+path=\{(\w+)\}/g)].map(([, name]) => name);
    expect(named).toEqual(['APP_ENTRY_PATH']);
    expect(APP_PATH_SEGMENTS).toEqual(expect.arrayContaining([...new Set(literal), 'app', WELCOME_PATH.split('/')[1]]));
  });
});
