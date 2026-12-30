import { describe, expect, it } from 'vitest';
import * as z from 'zod/mini';
import { readSavedJson } from '../savedJson';

const schema = z.object({ size: z.number() });

describe('readSavedJson', () => {
  it('reads what fits the schema', () => {
    expect(readSavedJson(() => '{"size": 3}', schema)).toEqual({ size: 3 });
    expect(readSavedJson(() => 'null', z.nullable(schema))).toBeNull();
  });

  it.each([null, '', '{bad', 'null', '5', '[]', '{}', '{"size": "3"}'])('reads %j as nothing saved', (raw) => {
    expect(readSavedJson(() => raw, schema)).toBeUndefined();
  });

  it('reads a store the browser blocks as nothing saved', () => {
    expect(readSavedJson(() => { throw new DOMException('blocked', 'SecurityError'); }, schema)).toBeUndefined();
  });
});
