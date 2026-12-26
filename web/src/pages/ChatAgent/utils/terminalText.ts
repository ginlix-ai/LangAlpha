// Color and cursor sequences (CSI), and window titles and links (OSC).
// eslint-disable-next-line no-control-regex
const ESCAPES = /\u001b\[[0-?]*[ -/]*[@-~]|\u001b\][^\u0007\u001b]*(?:\u0007|\u001b\\)/g;

/**
 * A command's output as a terminal leaves it: no escape sequences, and a line
 * redrawn with carriage returns (a progress bar) as its last drawing.
 */
export function terminalText(raw: string): string {
  const text = raw.includes('\u001b') ? raw.replace(ESCAPES, '') : raw;
  if (!text.includes('\r')) return text;
  return text
    .split('\n')
    .map((line) => {
      const drawn = line.replace(/\r+$/, '');
      return drawn.slice(drawn.lastIndexOf('\r') + 1);
    })
    .join('\n');
}
