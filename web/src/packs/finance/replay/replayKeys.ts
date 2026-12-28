import type { MouseEvent } from 'react';

/** What answers a key itself when it has focus: Space presses it, the arrows move it or its group. */
const CONTROL = [
  'button', 'input', 'select', 'textarea', 'summary', 'a[href]', '[contenteditable]:not([contenteditable="false"])',
  ...['button', 'checkbox', 'radio', 'switch', 'slider', 'spinbutton', 'tab', 'menuitem', 'menuitemcheckbox', 'menuitemradio',
    'option', 'combobox', 'textbox', 'listbox', 'gridcell', 'treeitem'].map((role) => `[role="${role}"]`),
].join(',');

/** Marks the replay's own timeline (`ReplayTimeline`), whose arrows are the replay's. */
const REPLAY_TIMELINE = '[data-replay-timeline]';

/** Where typing goes, so none of the replay's keys reach it. */
export function isTypingTarget(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false;
  if (target.isContentEditable) return true;
  if (target instanceof HTMLTextAreaElement || target instanceof HTMLSelectElement) return true;
  if (target instanceof HTMLInputElement) return !['checkbox', 'radio', 'button', 'submit', 'reset', 'range'].includes(target.type);
  return false;
}

/** Whether the focus is in a dialog open over `replay`, which has the keys while it is up; the phone's sheet holds the replay itself. */
export function isInOtherDialog(target: EventTarget | null, replay: Element | null): boolean {
  const dialog = target instanceof Element ? target.closest('[role="dialog"], [role="alertdialog"]') : null;
  return dialog != null && !dialog.contains(replay);
}

/**
 * Whether the reader is on the chart `replay`'s controls belong to: by the
 * focus where anything has it, else by the pointer, so of two charts one
 * answers.
 */
export function isOnChart(replay: Element | null): boolean {
  const chart = replay?.closest('.market-chart-container');
  if (!chart) return false;
  const focused = document.activeElement;
  return focused && focused !== document.body ? chart.contains(focused) : chart.matches(':hover');
}

/**
 * A focused control that Space or the arrows already mean something to (a
 * button, a checkbox, a slider, a tab, a menu item, a field), so the
 * replay leaves those keys to it. The replay's own timeline is not one.
 */
export function isKeyedControl(target: EventTarget | null): boolean {
  if (!(target instanceof Element)) return false;
  if (target.closest(REPLAY_TIMELINE)) return false;
  return target.closest(CONTROL) != null;
}

/**
 * After a click with a pointer inside `e.currentTarget`, lets go of the button
 * or checkbox it focused, so the next Space plays rather than presses it
 * again. A press from the keyboard (no `detail`) keeps its focus.
 */
export function releaseClicked(e: MouseEvent<HTMLElement>): void {
  const focused = document.activeElement;
  if (e.detail > 0 && focused instanceof HTMLElement && e.currentTarget.contains(focused) && focused.matches('button, input')) focused.blur();
}
