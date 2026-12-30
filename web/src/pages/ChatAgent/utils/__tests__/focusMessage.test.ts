import { afterEach, expect, it } from 'vitest';
import { focusLandedMessage } from '../focusMessage';

afterEach(() => document.body.replaceChildren());

it('takes focus as a jump lands, but not from words being written, except in a dialog that is closing', () => {
  document.body.innerHTML = '<div role="dialog" data-state="open"><input value="margin"></div><div data-message-id="a"></div>';
  const [dialog, message] = document.body.children as unknown as [HTMLElement, HTMLElement];
  dialog.querySelector('input')!.focus();
  focusLandedMessage(message);
  expect(document.activeElement).not.toBe(message);
  dialog.dataset.state = 'closed';
  focusLandedMessage(message);
  expect(document.activeElement).toBe(message);
});
