import { useCallback, useLayoutEffect, useRef, type RefObject } from 'react';
import { postToWidget, type WidgetStorageWrite } from './widgetProtocol';
import { subscribeWidgetStorage, writeWidgetStorage, type WidgetStorageListener } from './widgetStorage';

/**
 * Keeps one frame's storage in step with every other open frame of the same
 * `storageId`: `keep` stores a write this frame made and passes it to them, and
 * theirs reach this one, those from before its document loaded at `onLoad`.
 */
export function useStorageSync(
  iframeRef: RefObject<HTMLIFrameElement | null>,
  storageId: string | null | undefined,
): { keep: (write: WidgetStorageWrite) => void; onLoad: () => void } {
  const sync = useRef<{ loaded: boolean; queue: WidgetStorageWrite[]; listener: WidgetStorageListener | null }>({
    loaded: false,
    queue: [],
    listener: null,
  });

  // A layout effect, so the frame is listed before any message can arrive
  // after the render that read its seed.
  useLayoutEffect(() => {
    if (!storageId) return;
    const state = sync.current;
    const listener: WidgetStorageListener = (write) => {
      if (!state.loaded) state.queue.push(write);
      else postToWidget(iframeRef.current?.contentWindow, { type: 'widget:storageSync', write });
    };
    state.listener = listener;
    const off = subscribeWidgetStorage(storageId, listener);
    return () => {
      off();
      state.listener = null;
      state.queue = [];
    };
  }, [storageId, iframeRef]);

  const keep = useCallback((write: WidgetStorageWrite) => {
    if (storageId) writeWidgetStorage(storageId, write, sync.current.listener ?? undefined);
  }, [storageId]);

  const onLoad = useCallback(() => {
    // The blank document a frame holds before its srcdoc is set loads too.
    const frame = iframeRef.current;
    if (!frame?.getAttribute('srcdoc')) return;
    const state = sync.current;
    state.loaded = true;
    const queued = state.queue;
    state.queue = [];
    for (const write of queued) postToWidget(frame.contentWindow, { type: 'widget:storageSync', write });
  }, [iframeRef]);

  return { keep, onLoad };
}
