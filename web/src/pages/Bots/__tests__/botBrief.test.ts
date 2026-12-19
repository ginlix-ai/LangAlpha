// @vitest-environment node
import { describe, expect, it } from 'vitest';
import type { BotOptions } from '@/types/bots';
import { effectiveProfile, nextTools, profileValue, titleCased, toolSwitches } from '../botBrief';

const OPTIONS: BotOptions = {
  profiles: [
    { name: 'general', tool_words: ['web', 'code', 'shell'], switches: ['connectors'] },
    { name: 'area', tool_words: ['web', 'code', 'shell', 'area_data'], switches: ['connectors', 'brokerages'] },
  ],
  default_profile: 'area',
  photo_upload: false,
  photo_max_bytes: 5 * 1024 * 1024,
  photo_types: ['image/png'],
};
const [GENERAL, AREA] = OPTIONS.profiles;

describe('the profile a bot runs under', () => {
  it("is the saved one, else the server's default, and none until the options are read", () => {
    expect(effectiveProfile(OPTIONS, 'general')).toBe(GENERAL);
    expect(effectiveProfile(OPTIONS, null)).toBe(AREA);
    expect(effectiveProfile(OPTIONS, 'gone')).toBe(AREA);
    expect(effectiveProfile({ ...OPTIONS, default_profile: 'general' }, null)).toBe(GENERAL);
    expect(effectiveProfile(undefined, 'general')).toBeNull();
  });

  it('saves the default as none', () => {
    expect(profileValue(OPTIONS, 'area')).toBeNull();
    expect(profileValue(OPTIONS, 'general')).toBe('general');
  });
});

describe('tool switches', () => {
  it("are all on with nothing saved, and are the profile's own", () => {
    expect(toolSwitches(GENERAL, null)).toEqual({
      words: [{ word: 'web', on: true }, { word: 'code', on: true }, { word: 'shell', on: true }],
      switches: [{ name: 'connectors', on: true }],
    });
    expect(toolSwitches(AREA, { switches_off: ['brokerages'] }).switches).toEqual([
      { name: 'connectors', on: true }, { name: 'brokerages', on: false },
    ]);
  });

  it('write only what is off, and nothing once every one is back on', () => {
    const off = nextTools(null, { word: 'area_data', on: false });
    expect(off).toEqual({ words_off: ['area_data'] });
    const noBroker = nextTools(off, { switch: 'brokerages', on: false });
    expect(noBroker).toEqual({ words_off: ['area_data'], switches_off: ['brokerages'] });
    const back = nextTools(nextTools(noBroker, { switch: 'brokerages', on: true }), { word: 'area_data', on: true });
    expect(back).toBeNull();
  });

  it("keep what is off that the bot's profile does not have", () => {
    // Off under the area profile; the bot is general now and turns web off.
    const tools = nextTools({ words_off: ['area_data'], switches_off: ['brokerages'] }, { word: 'web', on: false });
    expect(tools).toEqual({ words_off: ['area_data', 'web'], switches_off: ['brokerages'] });
    expect(toolSwitches(GENERAL, tools).words.find((w) => w.word === 'web')?.on).toBe(false);
  });
});

it('titles a name copy has no words for', () => {
  expect(titleCased('area_data')).toBe('Area data');
});
