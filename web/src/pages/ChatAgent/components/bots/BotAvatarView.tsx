import { useEffect, useRef, useState, type RefObject } from 'react';
import { BotCharacter } from '@/components/botCharacter/BotCharacter';
import { lookHash, readLook, seededLook, type BotCharacterState } from '@/components/botCharacter/look';
import type { StoredBotLook } from '@/types/bots';
import { LiveBotCharacter, type LiveBotLabels } from './LiveBotCharacter';
import { BOT_WAKE_ATTR } from './botAvatarLoad';

/** How long a tap keeps a character awake on a touch screen. */
export const TOUCH_WAKE_MS = 3000;

const INTERACTIVE = [
  'button', 'a[href]', 'label', '[role="button"]', '[role="link"]', '[role="option"]',
  '[role="menuitem"]', '[role="menuitemradio"]', '[role="menuitemcheckbox"]', '[tabindex]:not([tabindex="-1"])',
].join(', ');

/** Where pointing at an avatar, or focusing it, wakes it. */
function wakeScope(el: HTMLElement): HTMLElement {
  return el.closest<HTMLElement>(`[${BOT_WAKE_ATTR}]`) ?? el.closest<HTMLElement>(INTERACTIVE) ?? el.parentElement ?? el;
}

function focusVisible(target: EventTarget | null): boolean {
  if (!(target instanceof Element)) return false;
  try {
    return target.matches(':focus-visible');
  } catch {
    return false;
  }
}

type Wake = 'still' | 'hello' | 'awake';

/**
 * Still until the pointer is over the avatar's row or card, or the row has
 * keyboard focus; then a hello hop, then awake while that lasts. The hello
 * ends with its body's animation (`bc-st-hello`, botCharacter.css, which
 * keeps one running where the body may not hop), so its length is the
 * stylesheet's alone. A tap on a touch screen wakes it for `TOUCH_WAKE_MS`,
 * since a finger leaves no hover.
 */
function useHoverWake(ref: RefObject<HTMLElement | null>, enabled: boolean): Wake {
  const [wake, setWake] = useState<Wake>('still');
  useEffect(() => {
    const el = ref.current;
    if (!enabled || !el) return;
    const scope = wakeScope(el);
    let hovered = false;
    let focused = false;
    let touched = false;
    let awake = false;
    let touchTimer: ReturnType<typeof setTimeout> | undefined;
    const sync = () => {
      const on = hovered || focused || touched;
      if (on === awake) return;
      awake = on;
      setWake(on ? 'hello' : 'still');
    };
    const onHelloEnd = (event: AnimationEvent) => {
      if (event.target instanceof Element && event.target.classList.contains('bc-bd')) {
        setWake((now) => (now === 'hello' ? 'awake' : now));
      }
    };
    const onEnter = (event: PointerEvent) => {
      if (event.pointerType === 'touch') {
        touched = true;
        clearTimeout(touchTimer);
        touchTimer = setTimeout(() => {
          touched = false;
          sync();
        }, TOUCH_WAKE_MS);
      } else {
        hovered = true;
      }
      sync();
    };
    const onLeave = (event: PointerEvent) => {
      if (event.pointerType === 'touch') return;
      hovered = false;
      sync();
    };
    const onFocusIn = (event: FocusEvent) => {
      focused = focusVisible(event.target);
      sync();
    };
    const onFocusOut = (event: FocusEvent) => {
      if (event.relatedTarget instanceof Node && scope.contains(event.relatedTarget)) return;
      focused = false;
      sync();
    };
    scope.addEventListener('pointerenter', onEnter);
    scope.addEventListener('pointerdown', onEnter);
    scope.addEventListener('pointerleave', onLeave);
    scope.addEventListener('focusin', onFocusIn);
    scope.addEventListener('focusout', onFocusOut);
    el.addEventListener('animationend', onHelloEnd);
    el.addEventListener('animationcancel', onHelloEnd);
    return () => {
      clearTimeout(touchTimer);
      el.removeEventListener('animationend', onHelloEnd);
      el.removeEventListener('animationcancel', onHelloEnd);
      scope.removeEventListener('pointerenter', onEnter);
      scope.removeEventListener('pointerdown', onEnter);
      scope.removeEventListener('pointerleave', onLeave);
      scope.removeEventListener('focusin', onFocusIn);
      scope.removeEventListener('focusout', onFocusOut);
      setWake('still');
    };
  }, [ref, enabled]);
  return wake;
}

export interface BotAvatarProps {
  name: string;
  size?: number;
  /** The look as the server sends it (`bot.settings.avatar`, a payload's
   *  `avatar`), read here with `readLook`. Absent or null draws the look
   *  seeded from the name; a part this build does not know falls back to
   *  the name's. */
  look?: StoredBotLook;
  /** Only the chat header supplies controls. Other avatars wake on hover,
   *  focus or tap without loading the chat's translations. */
  liveLabels?: LiveBotLabels;
  /** What it is doing: shown live, or once woken. Idle when absent. */
  state?: BotCharacterState;
  /** A header character can be pulled into the chat above the composer. */
  playArea?: RefObject<HTMLDivElement | null>;
}

/**
 * A bot's avatar as drawn: its character, or its own photo, round. Loaded
 * apart from the entry through `BotAvatar`; import that, not this.
 */
export function BotAvatar({ name, size = 22, look, liveLabels, state = 'idle', playArea }: BotAvatarProps) {
  const ref = useRef<HTMLSpanElement>(null);
  const wake = useHoverWake(ref, !liveLabels);
  const stored = readLook(look, name);
  const [brokenUrl, setBrokenUrl] = useState<string | null>(null);
  const photo = stored?.kind === 'photo' && stored.url !== brokenUrl ? stored.url : null;
  const character = stored?.kind === 'character' ? stored : seededLook(name);
  const shown = wake === 'awake' ? state : wake;
  if (!photo && liveLabels) {
    return <LiveBotCharacter key={name} labels={liveLabels} name={name} look={character} size={size} state={state} playArea={playArea} />;
  }
  return (
    <span
      ref={ref}
      aria-hidden="true"
      data-testid="bot-avatar"
      data-look={photo ? 'photo' : 'character'}
      className="inline-grid shrink-0 place-items-center select-none"
      style={{ width: size, height: size }}
    >
      {photo ? (
        <img
          src={photo}
          alt=""
          width={size}
          height={size}
          draggable={false}
          className="h-full w-full rounded-full object-cover"
          onError={() => setBrokenUrl(photo)}
        />
      ) : (
        <BotCharacter look={character} size={size} state={shown} phase={(lookHash(name) % 97) / 10} />
      )}
    </span>
  );
}
