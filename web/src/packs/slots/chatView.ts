import type { ComponentType, ReactNode, RefObject } from 'react';
import type { ChatInputHandle } from '@/components/ui/chat-input';
import type { ChipProps } from '@/pages/ChatAgent/components/chatView/trayChips';
import type { FaceOf } from '@/pages/ChatAgent/components/chatView/trayFaces';
import type { PackChipId, TrayContents } from '@/pages/ChatAgent/components/chatView/useTrayContents';
import type { PackRequestContext, PackThreadReadings } from '../wire';

/** Where a pack says what each send from the chat carries for it. */
export interface SendContextSink {
  /** `read` is asked at every send; the returned function stops that. */
  register(read: () => PackRequestContext): () => void;
}

export interface ChatViewProviderProps {
  /** This thread's composer, which the pack's surfaces hand context to. */
  composer: RefObject<ChatInputHandle | null>;
  sendContext: SendContextSink;
  children?: ReactNode;
}

export interface ThreadReadingsProps {
  value: PackThreadReadings;
  children?: ReactNode;
}

export interface ThreadProviderProps {
  /** What the thread's tray holds, null while it holds nothing. */
  contents: TrayContents | null;
  /** The chat is the one in front: the page keeps others mounted out of sight. */
  active: boolean;
  /**
   * The server is known to run the pack. The provider is mounted either way,
   * so the thread below it keeps its state; while this is false it asks the
   * server for nothing and hands `Readings` no readings.
   */
  offered: boolean;
  /** Where the provider hands its readings, around everything that reads them; only the keys of `readings`. */
  Readings: ComponentType<ThreadReadingsProps>;
  children?: ReactNode;
}

/** A tray chip whose entry base holds and leaves to a pack to draw. */
export interface PackTrayChip<K extends PackChipId> {
  face: FaceOf<K>;
  /** The control around a face that is not a status line; with none it is drawn as one. */
  Chip?: ComponentType<ChipProps<K>>;
}

/**
 * What a pack wraps the owner's chat view in, from
 * `src/packs/<name>/slots/chatView.ts(x)`. `Provider` goes around the whole
 * view, the file panel included, so what the pack draws there reaches this
 * thread's composer and no other. `ThreadProvider` goes inside the thread's
 * status, around everything that reads it (the tray, the Status panel), and
 * hands the thread's readings to base (`threadReadings`), which merges every
 * pack's into the one value the surfaces read. `chips` draws the tray's
 * entries base leaves to a pack. Read by the chat view alone, not a share.
 */
export interface ChatViewPart {
  Provider?: ComponentType<ChatViewProviderProps>;
  ThreadProvider?: ComponentType<ThreadProviderProps>;
  /** The readings `ThreadProvider` supplies, each held by one pack, which load refuses otherwise. */
  readings?: readonly (keyof PackThreadReadings & string)[];
  chips?: { readonly [K in PackChipId]?: PackTrayChip<K> };
}
