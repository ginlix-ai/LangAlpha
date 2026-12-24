import { describe, expect, it } from 'vitest';
import { sendTargetName } from '../messageDelivery';

describe('sendTargetName', () => {
  it('names a group chat by its handle', () => {
    expect(sendTargetName('group:tsmc-capex-4248')).toBe('tsmc-capex-4248');
  });
  it('names the app for any other address', () => {
    expect(sendTargetName('slack:T1/C2')).toBe('Slack');
  });
});
