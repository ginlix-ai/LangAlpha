import { render } from '@testing-library/react';
import { expect, it } from 'vitest';
import { DiffText } from '../FileDiff';

it('marks every changed line, whatever its text starts with, and neither file header', () => {
  const diff = ['--- a/x', '+++ b/x', '@@ -1,3 +1,2 @@', '----', '--- note', '+++i', ' kept', '@@ -9 +8 @@', '-++', '+--'];
  const { container } = render(<DiffText text={diff.join('\n')} />);
  const marks = [...container.querySelectorAll('.file-diff-line')].map((line) => /is-\w+/.exec(line.className)?.[0]);
  expect(marks).toEqual([undefined, undefined, 'is-hunk', 'is-del', 'is-del', 'is-add', undefined, 'is-hunk', 'is-del', 'is-add']);
});
