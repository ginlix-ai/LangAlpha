// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { terminalText } from '../terminalText';

describe('terminalText', () => {
  it('drops colors, titles and links', () => {
    expect(terminalText('\u001b[32mok\u001b[0m \u001b]8;;https://a.b\u001b\\link\u001b]8;;\u0007')).toBe('ok link');
  });
  it('keeps the last drawing of a redrawn line, and Windows line ends', () => {
    expect(terminalText('10%\r50%\r100%\ndone\r\nend')).toBe('100%\ndone\nend');
  });
  it('keeps a line whose next drawing has not come yet', () => {
    expect(terminalText('10%\r50%\r')).toBe('50%');
  });
});
