/**
 * Asks the composer in view to open its model picker, for a refusal that says
 * "Choose a model" from outside the composer (the banner above it, a failed
 * turn's card). An event rather than a prop chain: the row and the picker sit
 * in different subtrees, and only a composer that is on screen answers.
 *
 * `then` runs once the picker it opened closes on a pick, the pick saved as
 * the composer saves any: a stopped turn's "Continue with another model"
 * reruns it there. A picker shut with no pick drops it. A pick keeps the
 * picker open while its model has levels to choose, so the follow-up waits
 * for the close and runs with the level chosen too.
 */
const EVENT = 'la:open-model-picker';

export function requestModelPicker(then?: () => void): void {
  window.dispatchEvent(new CustomEvent<(() => void) | undefined>(EVENT, { detail: then }));
}

export function onModelPickerRequest(handler: (then?: () => void) => void): () => void {
  const listener = (event: Event) => handler((event as CustomEvent<(() => void) | undefined>).detail);
  window.addEventListener(EVENT, listener);
  return () => window.removeEventListener(EVENT, listener);
}
