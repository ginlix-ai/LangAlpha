import { useCallback, useEffect, useEffectEvent, useLayoutEffect, useRef, useState, type RefObject } from 'react';
import { apiErrorDetail } from '@/api/errors';
import { BRAND_NAME } from '@/config/brand';
import { authSessionCheck } from '@/lib/authResets';
import { callMcpAppTool, readMcpAppResource, type McpAppSource } from '../../utils/api/mcpApps';
import { userActedInFrame, watchFrameActivation } from '../viewers/html/frameActivation';
import { outlive } from '../viewers/html/moveFrame';
import { useStorageSync } from '../viewers/html/useStorageSync';
import { readWidgetMessage } from '../viewers/html/widgetProtocol';
import { APPS_PROTOCOL, CALL_FAILED, METHOD_NOT_FOUND, appMessageText, readAppMessage, type AppMessage, type DisplayMode, type ShownCall } from './appProtocol';

interface AppBridgeOptions {
  iframeRef: RefObject<HTMLIFrameElement | null>;
  source: McpAppSource;
  call: ShownCall;
  /** The server's tools the page may call. */
  tools: string[];
  storageId: string;
  /** What the page is told of where it is shown; a change is sent as it happens. */
  hostContext: Record<string, unknown>;
  mode: DisplayMode;
  onMode: (mode: DisplayMode) => void;
  onHeight: (height: number) => void;
  /** A link the page asked for with no click behind it for the browser to allow. */
  onHeldLink: (url: string) => void;
  /** Takes what the page tells the agent of it; absent where no message can carry it. */
  onContext?: (params: Record<string, unknown>) => void;
  /** Says a page's text in the chat, asked only while the person is in the
   *  page: sent when they had just `acted` there, and otherwise left in the
   *  message box, since a message starts a turn. False where the chat takes none. */
  onMessage: (text: string, acted: boolean) => boolean;
  /** Something other than the page is in the frame now. */
  onLeft: () => void;
}

/**
 * How long a page gets after it says it is ready before the call is sent. A
 * page built on the SDK's React hook attaches its handlers in an effect after
 * that, and a notification with no handler is dropped: Excalidraw in Safari
 * then stays blank for good.
 */
const HANDLERS_MS = 100;

/** How long a page gets to save once its card is gone. */
const FINISH_MS = 2000;
const TEARDOWN_ID = 'teardown';

/** The person is in the page: a click there gives its frame the focus, and
 *  focus a page takes by itself is given back (`frameActivation`). */
const isIn = (frame: HTMLIFrameElement | null): frame is HTMLIFrameElement => !!frame && document.activeElement === frame;

/** They acted there a moment ago. A click elsewhere in the app activates this document too. */
const justActed = (frame: HTMLIFrameElement | null) => isIn(frame) && (navigator.userActivation?.isActive ?? true);

/** Only a web address opens: any other scheme would act in the app's own name. */
function webAddress(value: unknown): string | null {
  if (typeof value !== 'string') return null;
  try {
    const url = new URL(value);
    return url.protocol === 'https:' || url.protocol === 'http:' ? url.href : null;
  } catch {
    return null;
  }
}

/** Pages whose card is gone and that may still be saving, by the storage they save to. */
const saving = new Map<string, Promise<void>>();

/**
 * Whether what the last frame of this showing saved is in. The same card can
 * be back within its last page's two seconds, and a page started on the state
 * before that save would later write over it.
 */
export function useLastSaved(storageId: string): boolean {
  const [saved, setSaved] = useState(false);
  // An effect, since a card swapped in one commit renders before the old one leaves.
  useEffect(() => {
    let here = true;
    void Promise.resolve(saving.get(storageId)).then(() => here && setSaved(true));
    return () => { here = false; };
  }, [storageId]);
  return saved;
}

/** The page's answer to being told it is going, a failed one included. */
const isTeardownReply = (data: unknown) =>
  typeof data === 'object' && data !== null && 'id' in data && data.id === TEARDOWN_ID && !('method' in data);

const isLeftNotice = (data: unknown) =>
  typeof data === 'object' && data !== null && 'type' in data && data.type === 'mcp-app:left';

/**
 * The host's side of the MCP Apps protocol for one frame: the handshake, the
 * call's arguments and result, the tools the page calls on its own server,
 * its size, full screen and links. What the frame's storage stand-in reports
 * comes over the same channel. Returns whether the page has said it is ready,
 * and what the frame's `load` calls.
 */
export function useAppBridge(options: AppBridgeOptions): { ready: boolean; onLoad: () => void } {
  const { iframeRef, hostContext, mode } = options;
  const [ready, setReady] = useState(false);
  /** The page after its card is gone, while it finishes, and what ends it. */
  const leaving = useRef<{ page: Window; end: () => void } | null>(null);
  const delivery = useRef<ReturnType<typeof setTimeout>>(undefined);
  const loads = useRef(0);
  /** The context the page has, first from the handshake. */
  const told = useRef<string | null>(null);
  /** The frame keeps its window when it goes to another document, which is answered nothing. */
  const left = useRef(false);
  const [sameAccount] = useState(() => authSessionCheck());
  const storage = useStorageSync(iframeRef, options.storageId);

  const hasLeft = () => {
    if (left.current) return;
    left.current = true;
    clearTimeout(delivery.current);
    if (leaving.current) leaving.current.end();
    else options.onLeft();
  };

  const pageWindow = useCallback(() => leaving.current?.page ?? iframeRef.current?.contentWindow, [iframeRef]);
  const post = useCallback((message: Record<string, unknown>) => {
    // A call can settle after the page that made it is gone.
    if (left.current) return;
    // To '*': the frame's opaque origin is one no targetOrigin can name.
    pageWindow()?.postMessage({ jsonrpc: '2.0', ...message }, '*');
  }, [pageWindow]);

  const answer = async ({ method, params }: AppMessage): Promise<Record<string, unknown> | null> => {
    switch (method) {
      case 'ui/initialize': {
        const context = { ...options.hostContext, displayMode: options.mode };
        told.current = JSON.stringify(context);
        return {
          protocolVersion: APPS_PROTOCOL,
          hostInfo: { name: BRAND_NAME, version: '1.0.0' },
          hostCapabilities: {
            openLinks: {},
            serverTools: {},
            serverResources: {},
            logging: {},
            ...(options.onContext ? { message: { text: {} }, updateModelContext: { text: {}, structuredContent: {} } } : {}),
          },
          hostContext: context,
        };
      }
      case 'ping':
        return {};
      case 'tools/call': {
        const name = String(params.name ?? '');
        if (!options.tools.includes(name)) throw new Error(`${name} is not open to this page`);
        const args = params.arguments;
        return callMcpAppTool(options.source, name, args && typeof args === 'object' ? (args as Record<string, unknown>) : {});
      }
      case 'resources/read':
        return readMcpAppResource(options.source, String(params.uri ?? ''));
      case 'ui/message': {
        const text = appMessageText(params);
        if (!text) throw new Error('Invalid message format');
        const frame = iframeRef.current;
        if (!isIn(frame) || !options.onMessage(text, userActedInFrame(frame))) throw new Error('Message sending denied');
        return {};
      }
      case 'ui/open-link': {
        const url = webAddress(params.url);
        if (!url) throw new Error('Only a web address can be opened');
        if (justActed(iframeRef.current)) window.open(url, '_blank', 'noopener,noreferrer');
        else options.onHeldLink(url);
        return {};
      }
      case 'ui/request-display-mode': {
        const wanted = params.mode;
        const next = wanted === 'inline' || (wanted === 'fullscreen' && justActed(iframeRef.current)) ? wanted : options.mode;
        if (next !== options.mode) options.onMode(next);
        return { mode: next };
      }
      case 'ui/update-model-context':
        if (!options.onContext) return null;
        options.onContext(params);
        return {};
      default:
        return null;
    }
  };

  const receive = useEffectEvent(async (event: MessageEvent) => {
    const page = pageWindow();
    if (left.current || !page || event.source !== page) return;
    if (isLeftNotice(event.data)) {
      hasLeft();
      return;
    }
    if (leaving.current && isTeardownReply(event.data)) {
      leaving.current.end();
      return;
    }
    const kept = readWidgetMessage(event.data);
    if (kept?.type === 'widget:storage') {
      // An account switch in place leaves this frame up for a moment.
      if (sameAccount()) storage.keep(kept.write);
      return;
    }
    const message = readAppMessage(event.data);
    if (!message) return;
    const { id, method, params } = message;
    if (id === undefined) {
      if (method === 'ui/notifications/initialized') {
        const { call } = options;
        delivery.current = setTimeout(() => {
          post({ method: 'ui/notifications/tool-input', params: { arguments: call.arguments } });
          post({ method: 'ui/notifications/tool-result', params: call.result });
        }, HANDLERS_MS);
        setReady(true);
      } else if (method === 'ui/notifications/size-changed') {
        const { height } = params;
        if (typeof height === 'number' && Number.isFinite(height) && height > 0) options.onHeight(Math.ceil(height));
      }
      return;
    }
    try {
      const result = await answer(message);
      if (result) post({ id, result });
      else post({ id, error: { code: METHOD_NOT_FOUND, message: `${method} is not supported` } });
    } catch (e) {
      const detail = apiErrorDetail(e);
      post({ id, error: { code: CALL_FAILED, message: typeof detail === 'string' ? detail : (e as Error).message } });
    }
  });

  // A layout effect, whose cleanup runs while the frame is still in the
  // document. The page may save as it leaves, so its messages are answered
  // until it says it is done.
  const leave = useEffectEvent((stop: () => void) => {
    clearTimeout(delivery.current);
    const frame = iframeRef.current;
    const page = frame?.contentWindow;
    const remove = ready && !left.current && frame ? outlive(frame) : null;
    if (!page || !remove) {
      stop();
      return;
    }
    const { storageId } = options;
    let settle: () => void;
    const own = new Promise<void>((resolve) => { settle = resolve; });
    // Two copies of a card can go one after the other: both are waited for.
    const done = Promise.all([saving.get(storageId), own]).then(() => {
      if (saving.get(storageId) === done) saving.delete(storageId);
    });
    const end = () => {
      clearTimeout(timer);
      stop();
      remove();
      settle();
    };
    saving.set(storageId, done);
    const timer = setTimeout(end, FINISH_MS);
    leaving.current = { page, end };
    post({ id: TEARDOWN_ID, method: 'ui/resource-teardown', params: { reason: 'The view is no longer shown' } });
  });
  useLayoutEffect(() => {
    watchFrameActivation();
    const onMessage = (event: MessageEvent) => void receive(event);
    window.addEventListener('message', onMessage);
    return () => leave(() => window.removeEventListener('message', onMessage));
  }, []);

  useEffect(() => {
    const context = { ...hostContext, displayMode: mode };
    const next = JSON.stringify(context);
    if (!ready || told.current === null || told.current === next) return;
    told.current = next;
    post({ method: 'ui/notifications/host-context-changed', params: context });
  }, [ready, hostContext, mode, post]);

  // The first load is the page's own document. The page says it is going
  // before that (`page.js`); this is for one that kept its script from it.
  const onLoad = () => {
    loads.current += 1;
    if (loads.current > 1) hasLeft();
    else storage.onLoad();
  };
  return { ready, onLoad };
}
