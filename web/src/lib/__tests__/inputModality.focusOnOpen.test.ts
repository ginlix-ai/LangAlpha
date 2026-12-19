import { afterEach, describe, expect, it } from 'vitest';
import { focusOnOpen } from '../inputModality';

// The ring is held off while the document carries this; the keyboard clears it.
const quiet = () => document.documentElement.hasAttribute('data-pointer-focus');

function mount(html: string) {
  document.body.innerHTML = html;
}

// A key is the last input, as after the Enter that opens a view.
function pressKey() {
  window.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter' }));
}

afterEach(() => {
  document.body.innerHTML = '';
  document.documentElement.removeAttribute('data-pointer-focus');
});

describe('focusOnOpen', () => {
  it('carries on a command typed in another field without a ring', () => {
    mount('<textarea id="composer"></textarea><textarea id="field"></textarea>');
    document.getElementById('composer')!.focus();
    pressKey();
    focusOnOpen(document.getElementById('field'));
    expect(document.activeElement?.id).toBe('field');
    expect(quiet()).toBe(true);
  });

  it('draws no ring when focus had fallen to nowhere', () => {
    mount('<textarea id="field"></textarea>');
    pressKey();
    expect(document.activeElement).toBe(document.body);
    focusOnOpen(document.getElementById('field'));
    expect(document.activeElement?.id).toBe('field');
    expect(quiet()).toBe(true);
  });

  it('leaves the ring to the keyboard when a control opened the view', () => {
    mount('<button id="tab">Side chat</button><textarea id="field"></textarea>');
    document.getElementById('tab')!.focus();
    pressKey();
    focusOnOpen(document.getElementById('field'));
    expect(document.activeElement?.id).toBe('field');
    expect(quiet()).toBe(false);
  });
});
