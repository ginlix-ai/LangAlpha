import { useCallback, useRef, type RefObject } from 'react';
import { requestModelPicker } from '@/lib/modelPickerRequest';

/** Whether a save, and then any pick made while it was out, saved: the
 *  retry reads the composer's model when it runs, so it waits for that
 *  model's save too. */
function savedThrough(save: Promise<boolean>, inFlight: RefObject<Promise<boolean> | null>): Promise<boolean> {
  return save.then((ok) => {
    const next = inFlight.current;
    return ok && next && next !== save ? savedThrough(next, inFlight) : ok;
  });
}

/**
 * "Continue with another model" for a turn a plan's limit stopped: opens the
 * composer's model picker, and once it closes on a pick, retries the turn
 * with what the composer then holds. The retry waits for the pick's save,
 * since the save is what moves the thread onto the model (and writes the
 * brief or summary a new model reads first), as the fallback notice's switch
 * waits for it. `pickModel` is the thread's pick, which the composer is
 * handed back wrapped, so the save it starts is the one the retry waits on.
 * `newestReply` names the transcript's newest reply: a retry reruns it, so
 * one that changed while the save was out (a send went and came back) is no
 * longer the stop the button stood for, and nothing reruns.
 */
export function usePickThenRetry(
  pickModel: (model: string) => Promise<boolean>,
  newestReply: () => string | undefined,
): {
  onPickModel: (model: string) => void;
  pickThenRetry: (retry: () => void) => void;
} {
  // The save still in flight, if any, and the save the open request waits
  // on: the one in flight when it was made, or its own pick's. The request
  // keeps its save's result past settling, since a model with levels keeps
  // the picker open after the pick, and a save can fail before the close.
  // A pick of the model the composer already shows starts no save.
  const inFlight = useRef<Promise<boolean> | null>(null);
  const asked = useRef<{ save: Promise<boolean> | null } | null>(null);
  const onPickModel = useCallback((model: string) => {
    const save = pickModel(model);
    inFlight.current = save;
    const settle = () => { if (inFlight.current === save) inFlight.current = null; };
    void save.then(settle, settle);
    if (asked.current) asked.current.save = save;
  }, [pickModel]);
  const pickThenRetry = useCallback((retry: () => void) => {
    const stopped = newestReply();
    const request = { save: inFlight.current };
    asked.current = request;
    requestModelPicker(() => {
      if (asked.current === request) asked.current = null;
      void savedThrough(request.save ?? Promise.resolve(true), inFlight).then((ok) => {
        if (ok && newestReply() === stopped) retry();
      });
    });
  }, [newestReply]);
  return { onPickModel, pickThenRetry };
}
